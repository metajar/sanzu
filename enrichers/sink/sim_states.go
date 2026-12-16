package sink

import (
	"fmt"
	"math/rand"
	"slices"
	"sync/atomic"
	"time"
)

// The fake's cluster states beyond single INSERT faults (TestPropertyStates, states_prop_test.go). Off
// unless fakeCH.states is set: the fixed seeds of the older sweep and the hand-written scenarios keep the
// behaviour they were written against.
//
//   - Records expire per table and shard, only when that table's cleanup thread runs (every 30-300 s, each
//     table on its own), by age relative to the table's own newest record and by count.
//   - Records are lost from some tables or from all (loseRecords).
//   - DROP / DETACH / TRUNCATE PARTITION on raw (dropRawDay, sim_ops.go): raw's parts and records of that day are
//     gone, its records of other days and all records of the rollups stay.
//   - Any set of replicas is down, a whole shard included (setDown). Parts only they hold are fetched by
//     the others once they are back. With no replica of a shard up, what HTTPBackend reads through that
//     shard's replicas has no answer (DedupEdges, DedupStats: an error; KeeperParts: no evidence); with no
//     replica of the cluster up every query fails.
//   - A lookup or detail query loses one replica part way: its first rows are in the answer, the replica is
//     not among those that answered.

type pushKey struct {
	table int
	k     bkey
}

type simStates struct {
	rng      *rand.Rand
	next     map[[2]int]time.Time // (table, shard) -> the next run of its cleanup thread
	pushed   map[pushKey]bool     // rollup pushes done for the INSERT that created the token's raw part (part_log)
	pPartial float64              // a lookup or detail query loses a replica part way
	days     []int                // the days other INSERTs on the shard belong to (nil: day 0)
	// reach counters: a sweep that never enters a state proves nothing about it
	evicted, partial int
	clears           []clearAt // records of a table whose part was lost with its only copy, cleared when the empty part is gone
}

// useStates switches the states on (window: the count window; age: the time window).
func (f *fakeCH) useStates(seed int64, window int, age time.Duration, pPartial float64) {
	f.states = &simStates{rng: rand.New(rand.NewSource(seed)), next: map[[2]int]time.Time{}, pushed: map[pushKey]bool{}, pPartial: pPartial}
	f.winSec, f.cfg.window = age, window
	for j := range f.keeper {
		for s := 0; s < f.S; s++ {
			f.states.next[[2]int{j, s}] = f.clock.Now().Add(f.states.cleanupDelay())
		}
	}
}

// otherDay: the day (partition) another writer's INSERT falls into.
func (st *simStates) otherDay() int {
	if len(st.days) == 0 {
		return 0
	}
	return st.days[st.rng.Intn(len(st.days))]
}

// ctime: raw and each rollup commit the records of one INSERT one after the other, in separate Keeper
// requests. Never before the table's newest record.
func (st *simStates) ctime(t *keeperTable, now time.Time, table int) time.Time {
	at := now
	if table > 0 {
		at = now.Add(time.Duration(table) * time.Duration(5+st.rng.Intn(100)) * time.Millisecond)
	}
	if n := len(t.order); n > 0 {
		if last := t.at[t.order[n-1]]; last.After(at) {
			at = last
		}
	}
	return at
}

// cleanupDelay: cleanup_delay_period (30 s) up to max_cleanup_delay_period (300 s).
func (st *simStates) cleanupDelay() time.Duration {
	return 30*time.Second + time.Duration(st.rng.Int63n(int64(270*time.Second)))
}

// cleanups runs every cleanup that was due by now. Every change of the records calls it first, so a run
// evaluated late sees the records as they were when it was due. Caller holds f.mu.
func (f *fakeCH) cleanups() {
	now := f.clock.Now()
	for j, t := range f.keeper {
		for s := 0; s < f.S; s++ {
			key := [2]int{j, s}
			if f.states.next[key].After(now) {
				continue
			}
			for !f.states.next[key].After(now) {
				f.states.next[key] = f.states.next[key].Add(f.states.cleanupDelay())
			}
			n := 0
			var newest time.Time
			for _, k := range t.order {
				if k.shard == s {
					n++
					newest = t.at[k]
				}
			}
			cut := newest.Add(-f.winSec)
			f.states.evicted += t.drop(s, func(i int, at time.Time) bool { return at.Before(cut) || n-i > f.cfg.window })
		}
	}
}

// drop removes the records of shard s (the i-th oldest, created at) that gone selects.
func (t *keeperTable) drop(s int, gone func(i int, at time.Time) bool) int {
	kept := make([]bkey, 0, len(t.order))
	i, n := 0, 0
	for _, k := range t.order {
		if k.shard == s {
			g := gone(i, t.at[k])
			i++
			if g {
				delete(t.has, k)
				delete(t.at, k)
				n++
				continue
			}
		}
		kept = append(kept, k)
	}
	t.order = kept
	return n
}

// loseRecords drops the records of the given tables on a shard created in [from, to) (zero: open). newPath:
// the table came back under a new Keeper path, its creation counter starts again.
func (f *fakeCH) loseRecords(tables []int, shard int, from, to time.Time, newPath bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.evict()
	for _, j := range tables {
		t := f.keeper[j]
		before := slices.Clone(t.order)
		n := t.drop(shard, func(_ int, at time.Time) bool { return !at.Before(from) && (to.IsZero() || at.Before(to)) })
		if j == 0 {
			f.noteLostRaw(before, shard)
		}
		if newPath {
			t.created[shard] = 0
		}
		f.note("LOSE table%d shard%d: %d records in [%s, %s)", j, shard, n, from.Format("15:04:05"), to.Format("15:04:05"))
	}
}

// newLife: an INSERT is about to create a raw part under a token with no raw record: what the fake kept
// about an earlier INSERT under it (another life of the token) is not this one's. Caller holds f.mu.
func (f *fakeCH) newLife(k bkey) {
	committed := false // an uncommitted 319 part of this life is no earlier life
	for _, p := range f.parts {
		committed = committed || p.inKeeper && p.shard == k.shard && p.day == k.day && p.token == k.token
	}
	if !committed {
		return
	}
	f.recordGoneResends++
	SimRecordGoneResend.Add(1)
	for j := 1; j <= f.cfg.rollups; j++ {
		delete(f.states.pushed, pushKey{j, k})
	}
	delete(f.mvFail, k)
}

// setDown takes the replicas down until the given time. A part that would reach a replica in the meantime
// arrives after it is back, and one held only by replicas that are down after its first holder is back. The
// replica that committed a part shows it as soon as it is back up.
func (f *fakeCH) setDown(reps []string, until time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	now := f.clock.Now()
	for _, r := range reps {
		if !f.isDown(r) {
			f.crash(r)
		}
		if !f.down[r].After(until) {
			f.down[r] = until
		}
		for i := range f.logs.gens {
			if g := &f.logs.gens[i]; g.replica == r && g.at.After(now) && g.at.Before(until) {
				g.at = until.Add(time.Second)
			}
		}
	}
	for _, p := range f.parts {
		if !p.inKeeper {
			continue
		}
		var source time.Time // the first moment a holder is up
		held := false
		for r, at := range p.visibleAt {
			if at.After(now) {
				continue
			}
			up := now
			if f.down[r].After(now) {
				up = f.down[r]
			}
			if !held || up.Before(source) {
				source = up
			}
			held = true
		}
		for r, at := range p.visibleAt {
			if !at.After(now) {
				continue
			}
			if r == p.local {
				// The replica that committed the part has it on disk: measured on a 26.8.55.16 server, 30 SIGKILLs in
				// the middle of an INSERT, the first answer after every restart showed all 3,611 committed rows (0 late,
				// 100 of them committed without an ack). Being down hides it (isDown); nothing else is added.
				continue
			}
			// the others fetch it once a holder and they themselves are up: at the latest of the time already
			// planned and that moment (an outage that overlaps an earlier one does not add its length again)
			target := f.down[r]
			if held && source.After(target) {
				target = source
			}
			if target.After(at) {
				p.visibleAt[r] = target
			}
		}
	}
	f.note("DOWN %v until %s", reps, until.Format("15:04:05"))
}

// unreachable: no replica of the shard (-1: of the cluster) is up. Only with states on. Caller holds f.mu.
func (f *fakeCH) unreachable(shard int) bool {
	if f.states == nil {
		return false
	}
	for s, reps := range f.reps {
		if shard >= 0 && s != shard {
			continue
		}
		for _, r := range reps {
			if !f.isDown(r) {
				return false
			}
		}
	}
	return true
}

// loseReplica draws the replica this query loses part way ("": none) and after how many of its parts.
// Caller holds f.mu.
func (f *fakeCH) loseReplica() (string, int) {
	if f.states == nil || f.states.rng.Float64() >= f.states.pPartial {
		return "", 0
	}
	all := f.allReplicas()
	r := all[f.states.rng.Intn(len(all))]
	if f.isDown(r) {
		return "", 0
	}
	f.states.partial++
	return r, f.states.rng.Intn(4)
}

// note adds a line to the event log. Caller holds f.mu.
func (f *fakeCH) note(format string, args ...any) {
	if f.logOn {
		f.evlog = append(f.evlog, f.clock.Now().Format("15:04:05.000")+" "+fmt.Sprintf(format, args...))
	}
}

// noteLostRaw: raw's records that were just dropped (before: the table's order before the drop). A token whose raw
// part is committed but not yet Active anywhere (silentUntil) is the case of a restore from a snapshot without a raise
// that the next owner's identical INSERT cannot be fenced against: the same token, stored twice. It is recorded with
// the cell, so that check() can excuse a raw DUP of exactly that token if no raise followed. Caller holds f.mu.
func (f *fakeCH) noteLostRaw(before []bkey, shard int) {
	now := f.clock.Now()
	for _, k := range before {
		if k.shard != shard || f.keeper[0].has[k] {
			continue
		}
		f.noteRecordLost(k, now)
		silent := false
		for _, p := range f.parts {
			if p.inKeeper && p.shard == k.shard && p.day == k.day && p.token == k.token && now.Before(p.silentUntil) {
				silent = true
			}
		}
		if !silent {
			continue
		}
		ct, ok := parseClaimToken(k.token)
		if !ok {
			continue
		}
		if f.truth.silentLost == nil {
			f.truth.silentLost = map[bkey]cellGen{}
			f.truth.silentLostAt = map[cellGen]time.Time{}
		}
		c := cellGen{ct.partition, k.day, k.shard, ct.gen}
		f.truth.silentLost[k] = c
		f.truth.silentLostAt[c] = now
	}
}

// SimRecordGoneResend counts the INSERTs that arrive under a token whose raw record is gone while a committed part holds
// it: a re-send that a deduplication record no longer covers (the count window, a lost record). A sweep must reach it.
var SimRecordGoneResend atomic.Int64
