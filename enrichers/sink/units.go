package sink

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"
)

// Units. A cell is (Kafka partition, day, shard). Every claim INSERT of a cell carries an index n in its
// token (UnitToken) and gen<<32 | n+1 in its rows as sanzu_unit. An index is used at most once for ever:
//
//   - The committed units of the current generation must be exactly 1..N, read in the same snapshot as the
//     offset bitmap that removes the stored rows from the claim; the claim sends at index N. Two writers with
//     exact views share N and Keeper keeps one of them; a view that misses the newest unit lands on its index
//     and is dropped. Both happen within minutes of the first INSERT, while its deduplication record is fresh.
//   - Anything that shows a used index whose unit is not visible (a hole in 1..N, an INSERT of this process
//     that returned OK, one in the INSERT history) is a reason to hold, never to choose another index: units
//     that were deleted come back to no one, and their deduplication records expire per table.
//   - An operator who deleted rows raises the generation (sanzu.sink_generation): every cell starts again at
//     index 0 under tokens never used before. Units of older generations are ignored, their rows count as stored.

type cellKey struct {
	p     int32
	day   int
	shard int
}

// cellState: what this process proved about a cell.
type cellState struct {
	// committed: parts (by name) known to be committed: on >= 2 replicas, listed in Keeper, or
	// proven by confirm() with the same test. Every unit such a part holds counts. A part's
	// name is unique per shard and day partition (block numbers come from Keeper), and a part's units are
	// the same on every replica holding it. Pruned to the parts of the latest count.
	committed map[string]bool
	// okNext: 1 + the highest index under which an INSERT of this process returned OK, in generation okGen
	okGen  uint32
	okNext int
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
		c = &cellState{committed: map[string]bool{}}
		s.cells[k] = c
	}
	return c
}

// unitRange: units Lo..Hi.
type unitRange struct{ lo, hi uint32 }

// unitView is a lookup's count of a cell in one generation: the units whose part is committed, as sorted
// disjoint ranges (adjacent runs merged). Size: the number of runs, not of units.
type unitView struct {
	runs []unitRange
	// counted: the parts that count
	counted map[string]bool
	gap     bool // a unit's commit evidence could not be read: count unknown (hold, never undercount)
	newer   bool // a unit of a newer generation than the one the lookup returned (hold: look up again)
}

// next is the first index no unit of the view has used. hole: units after it exist, so it was used (the units
// are not exactly 1..N).
func (v unitView) next() (n int, hole bool) {
	if len(v.runs) > 0 && v.runs[0].lo == 1 {
		n = int(v.runs[0].hi)
	}
	return n, len(v.runs) > 1 || len(v.runs) == 1 && n == 0
}

// String: "1..7, 9..12" (at most 5 runs), for the operator.
func (v unitView) String() string {
	var out []string
	for i, r := range v.runs {
		if i == 5 {
			out = append(out, fmt.Sprintf("and %d more runs", len(v.runs)-i))
			break
		}
		out = append(out, fmt.Sprintf("%d..%d", r.lo, r.hi))
	}
	if len(out) == 0 {
		return "none"
	}
	return strings.Join(out, ", ")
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

// cellUnits: the units the claim's shard shows per generation, committed or not. A merge does not change them.
func (s *Sink) cellUnits(ci claimInfo, ups []UnitPart) map[uint32][]unitRange {
	hosts := myHostsOf(s.topology(), ci.shard)
	out := map[uint32][]unitRange{}
	for _, u := range ups {
		if u.Hi > 0 && (len(hosts) == 0 || contains(hosts, u.Replica)) {
			out[u.Gen] = append(out[u.Gen], unitRange{max(u.Lo, 1), u.Hi})
		}
	}
	for g := range out {
		out[g] = mergeRuns(out[g])
	}
	return out
}

// countUnits keeps the claim's shard's (replica, part, unit range) entries of one lookup in generation gen and
// counts the units of parts with commit evidence: the part on >= 2 replicas or listed in Keeper
// (the test confirm() applies to hits; age is no evidence). One unit value on two replicas in two different parts
// is not evidence (two uncommitted 319 parts of the same INSERT), and neither is an OK. Work: O(parts and
// runs) of the cell, plus one PartStates query only for parts on one replica the cache does not know.
func (s *Sink) countUnits(ctx context.Context, ci claimInfo, ups []UnitPart, gen uint32) (unitView, error) {
	v := unitView{counted: map[string]bool{}}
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
		if u.Gen != gen {
			v.newer = v.newer || u.Gen > gen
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
			cs.committed[name], v.counted[name] = true, true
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
			ok, seen, stale := false, false, false
			for _, r := range parts[name].reps {
				ps, found := st[pr{name, r}]
				if !found {
					continue
				}
				seen = true
				ok = ok || ps.InKeeper || s.cfg.Variant.AgeIsEvidence && ps.Age >= s.cfg.ConfirmAge
				stale = stale || ps.Age >= s.cfg.ConfirmAge
			}
			switch {
			case ok:
				cs.committed[name], v.counted[name] = true, true
				runs = append(runs, parts[name].runs...)
			case !seen || stale:
				// stale: on one replica and not listed in Keeper for so long that its token may no longer fence the
				// index: wait until it is listed or detached. Not seen: the part is gone from its replica since the lookup (merged: committed; or an uncommitted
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

// unitOK records that an INSERT of this process at index i of generation gen returned OK: the index is used.
// It never goes back: a late OK of an older generation (a heal that overlaps a raise) says nothing about the newer one.
func (s *Sink) unitOK(ci claimInfo, gen uint32, i int) {
	cs := s.cell(cellKey{ci.partition, ci.day, ci.shard})
	s.cmu.Lock()
	defer s.cmu.Unlock()
	if gen < cs.okGen {
		return
	}
	if gen > cs.okGen {
		cs.okGen, cs.okNext = gen, 0
	}
	cs.okNext = max(cs.okNext, i+1)
}

// unitOKNext: 1 + the highest index this process used in generation gen (0: none).
func (s *Sink) unitOKNext(ci claimInfo, gen uint32) int {
	cs := s.cell(cellKey{ci.partition, ci.day, ci.shard})
	s.cmu.Lock()
	defer s.cmu.Unlock()
	if cs.okGen != gen {
		return 0
	}
	return cs.okNext
}

// newQueryID names one INSERT attempt with these rows (queryid.go; InsertCreated finds it in system.part_log).
func (s *Sink) newQueryID(rows RowSet) string {
	return QueryID{Process: s.qidPrefix, Seq: s.qidSeq.Add(1), Weights: LayoutWeights(s.topology()), Rows: rows}.String()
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
// again after HealLogWait if the logs have no entry yet. One case is left in which "not created" is wrong: the attempt
// that created the part left no part_log row (a time limit after the commit) and another one is logged with 389.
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
