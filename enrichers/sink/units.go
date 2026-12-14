package sink

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"slices"
	"sort"
	"time"
)

// Units (design 3.3, consult sink-handoff-design A-D). A cell is (Kafka partition, day, shard). Every
// claim INSERT of a cell carries an index n in its token (UnitToken) and sanzu_unit = n+1 in its rows.
// A writer takes n = the number of distinct units of the cell whose part is committed, read in the same
// snapshot as the offset bitmap that removes the stored rows from the claim. An index is used once an
// INSERT under it commits, so the used indices are 0..N-1: a view that misses a committed unit counts
// fewer than N and lands on a used index (Keeper drops the INSERT, the next lookup shows the winner);
// two exact views share N and Keeper keeps one of them. No ordering of first offsets is needed, so
// holes in a writer's stream, bisects along other boundaries and identical retries are all fenced.

type cellKey struct {
	p     int32
	day   int
	shard int
}

// cellState: what this process proved about a cell. committed is pruned to the parts of the latest count
// (merged-away names drop out); ghosts only grow while the cell is written.
type cellState struct {
	// committed: parts (by name) known to be committed: on >= 2 replicas, listed in Keeper, older than
	// ConfirmAge, or proven by confirm() with the same test. Every unit such a part holds counts. A part's
	// name is unique per shard and day partition (block numbers come from Keeper), and a part's units are
	// the same on every replica holding it.
	committed map[string]bool
	// ghosts: indices proven used without rows (an OK at that index deduplicated, and after a settle
	// neither rows nor that unit showed up). index() skips them.
	ghosts map[int]bool
}

// maxCells bounds the cache: beyond it the cells of days older than the newest two are dropped.
const maxCells = 4096

func (s *Sink) cell(k cellKey) *cellState {
	s.cmu.Lock()
	defer s.cmu.Unlock()
	c := s.cells[k]
	if c == nil {
		if len(s.cells) >= maxCells {
			newest := 0
			for k2 := range s.cells {
				newest = max(newest, k2.day)
			}
			for k2 := range s.cells {
				if k2.day < newest-1 || len(s.cells) >= maxCells {
					delete(s.cells, k2)
				}
			}
		}
		c = &cellState{committed: map[string]bool{}, ghosts: map[int]bool{}}
		s.cells[k] = c
	}
	return c
}

// unitRange: units Lo..Hi.
type unitRange struct{ lo, hi uint32 }

// unitView is a lookup's count of a cell: the units whose part is committed, as sorted disjoint ranges
// (adjacent runs merged). Size: the number of runs, not of units.
type unitView struct {
	runs []unitRange
	gap  bool // a unit's commit evidence could not be read: count unknown (hold, never undercount)
}

// has: unit u is committed in this view.
func (v unitView) has(u uint32) bool {
	i := sort.Search(len(v.runs), func(i int) bool { return v.runs[i].hi >= u })
	return i < len(v.runs) && v.runs[i].lo <= u
}

func mergeRuns(rs []unitRange) []unitRange {
	if len(rs) == 0 {
		return nil
	}
	slices.SortFunc(rs, func(a, b unitRange) int { return cmp.Compare(a.lo, b.lo) })
	out := rs[:1]
	for _, r := range rs[1:] {
		last := &out[len(out)-1]
		if uint64(r.lo) <= uint64(last.hi)+1 {
			last.hi = max(last.hi, r.hi)
		} else {
			out = append(out, r)
		}
	}
	return out
}

// countUnits keeps the claim's shard's (replica, part, unit range) entries of one lookup and counts the
// units of parts with commit evidence: the part on >= 2 replicas, listed in Keeper, or older than
// ConfirmAge (the test confirm() applies to hits). One unit value on two replicas in two different parts
// is not evidence (two uncommitted 319 parts of the same INSERT), and neither is an OK. Work: O(parts and
// runs) of the cell, plus one PartStates query only for parts on one replica the cache does not know.
func (s *Sink) countUnits(ctx context.Context, ci claimInfo, ups []UnitPart) (unitView, error) {
	var v unitView
	hosts := myHostsOf(s.topology(), ci.shard)
	type partInfo struct {
		reps []string
		runs []unitRange
	}
	parts := map[string]*partInfo{}
	for _, u := range ups {
		if u.Hi == 0 || len(hosts) > 0 && !contains(hosts, u.Replica) {
			continue
		}
		lo := max(u.Lo, 1)
		pi := parts[u.Part]
		if pi == nil {
			pi = &partInfo{}
			parts[u.Part] = pi
		}
		if !contains(pi.reps, u.Replica) {
			pi.reps = append(pi.reps, u.Replica)
		}
		pi.runs = append(pi.runs, unitRange{lo, u.Hi})
	}
	cs := s.cell(cellKey{ci.partition, ci.day, ci.shard})
	var runs []unitRange
	s.cmu.Lock()
	// prune what the cell no longer has (merged or dropped parts): the cache only saves queries
	for p := range cs.committed {
		if parts[p] == nil {
			delete(cs.committed, p)
		}
	}
	var need []string
	for name, pi := range parts {
		switch {
		case cs.committed[name], len(pi.reps) >= 2:
			cs.committed[name] = true
			runs = append(runs, pi.runs...)
		default:
			need = append(need, name)
		}
	}
	s.cmu.Unlock()
	if len(need) > 0 {
		sort.Strings(need)
		var states []PartState
		err := s.withRetry(ctx, ci.partition, "part_states", func(ctx context.Context) error {
			var e error
			states, _, e = s.be.PartStates(ctx, ci.day, ci.shard, need)
			return e
		})
		if err != nil {
			return v, err
		}
		type pr struct{ part, rep string }
		st := map[pr]PartState{}
		for _, ps := range states {
			st[pr{ps.Part, ps.Replica}] = ps
		}
		s.cmu.Lock()
		for _, name := range need {
			ok, seen := false, false
			for _, r := range parts[name].reps {
				ps, found := st[pr{name, r}]
				if !found {
					continue
				}
				seen = true
				if ps.InKeeper || ps.Age >= s.cfg.ConfirmAge {
					ok = true
				}
			}
			switch {
			case ok:
				cs.committed[name] = true
				runs = append(runs, parts[name].runs...)
			case !seen:
				// the part is gone from its replica since the lookup (merged: committed; or an uncommitted
				// part dropped), or the replica did not answer: no evidence either way
				v.gap = true
			}
			// seen and young, on one replica, not in Keeper: an uncommitted part, not counted
		}
		s.cmu.Unlock()
	}
	v.runs = mergeRuns(runs)
	return v, nil
}

// index is the claim's index in its cell: the smallest index not known to be used, a used index being
// one of a committed unit seen in this snapshot (unit n+1 at index n) or a proven ghost. Without ghosts
// the units of a cell are 1..N (an index is taken only after the N below it were seen committed), so
// this is the count N; a view that misses a committed unit lands on that unit's (used) index. With
// ghosts (deduplication records without rows) it skips the ones this process proved and probes the
// others one settle each: a writer that never saw a ghost below a visible unit still finds it.
// Work: O(runs + ghosts skipped).
func (s *Sink) index(ci claimInfo, v unitView) int {
	cs := s.cell(cellKey{ci.partition, ci.day, ci.shard})
	s.cmu.Lock()
	defer s.cmu.Unlock()
	n := 0
	ri := 0
	for {
		for ri < len(v.runs) && v.runs[ri].hi < uint32(n+1) {
			ri++
		}
		if ri < len(v.runs) && v.runs[ri].lo <= uint32(n+1) {
			n = int(v.runs[ri].hi) // units up to hi are used: next candidate index hi (unit hi+1)
			continue
		}
		if cs.ghosts[n] {
			n++
			continue
		}
		return n
	}
}

// skipsGhost: index i passes over a ghost this process cached (an index below i that the view does not
// show committed). Such a send needs Keeper's word that nothing committed is unread (cache hazard: a
// belief from an earlier lookup applied to this one).
func (s *Sink) skipsGhost(ci claimInfo, v unitView, i int) bool {
	cs := s.cell(cellKey{ci.partition, ci.day, ci.shard})
	s.cmu.Lock()
	defer s.cmu.Unlock()
	for g := range cs.ghosts {
		if g < i && !v.has(uint32(g+1)) {
			return true
		}
	}
	return false
}

// addProven records parts of the claim's cell whose commit evidence confirm() established.
func (s *Sink) addProven(ci claimInfo, parts []string) {
	if len(parts) == 0 {
		return
	}
	cs := s.cell(cellKey{ci.partition, ci.day, ci.shard})
	s.cmu.Lock()
	for _, p := range parts {
		cs.committed[p] = true
	}
	s.cmu.Unlock()
}

// addGhost records index i of the claim's cell as used without rows.
func (s *Sink) addGhost(ci claimInfo, i int) {
	cs := s.cell(cellKey{ci.partition, ci.day, ci.shard})
	s.cmu.Lock()
	cs.ghosts[i] = true
	s.cmu.Unlock()
}

// newQueryID names one INSERT attempt (InsertCreated finds it in system.part_log).
func (s *Sink) newQueryID() string {
	return fmt.Sprintf("sanzu-sink-%s-%d", s.qidPrefix, s.qidSeq.Add(1))
}

func randomHex(n int) string {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		return fmt.Sprintf("%x", time.Now().UnixNano())
	}
	return hex.EncodeToString(b)
}

type createdVerdict int

const (
	createdUnknown createdVerdict = iota // no log entry (logs disabled, not readable, not flushed)
	createdYes                           // an attempt created a raw part
	createdNo                            // every logged attempt was deduplicated (or did not commit)
)

func (v createdVerdict) String() string {
	return [...]string{"unknown", "created", "deduplicated"}[v]
}

// insertCreated asks the server logs whether one of the INSERT attempts created a raw part: once, and
// again after HealLogWait if the logs have no entry yet.
func (s *Sink) insertCreated(ctx context.Context, ci claimInfo, qids []string) (createdVerdict, error) {
	if len(qids) == 0 {
		return createdUnknown, nil
	}
	for attempt := 0; ; attempt++ {
		var created, known bool
		denied, _, err := s.healQuery(ctx, ci, "insert_outcome", func(ctx context.Context) error {
			var e error
			created, known, e = s.be.InsertCreated(ctx, ci.day, ci.shard, qids)
			return e
		})
		if err != nil {
			return createdUnknown, err
		}
		switch {
		case denied:
			return createdUnknown, nil
		case created:
			return createdYes, nil
		case known:
			return createdNo, nil
		case attempt >= 1:
			return createdUnknown, nil
		}
		if err := s.sleep(ctx, s.cfg.HealLogWait); err != nil {
			return createdUnknown, err
		}
	}
}
