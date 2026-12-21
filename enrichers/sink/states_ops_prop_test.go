package sink

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

// The operator of the states sweep: deletes, partition drops, lost replicas, lost logs, raises.

// raiseGen raises the generation and waits until every replica that is up shows it.
func (s *statesSim) raiseGen(wait, lag time.Duration) {
	// raise_generation.sh refuses unless every replica of every shard answers: the operator waits
	for s.fake.someReplicaDown() {
		time.Sleep(time.Second)
	}
	// some raises use a number in the future (a clock that ran ahead). Drawn from a source of its own, derived from
	// the seed, so the other draws of every seed stay as they are.
	s.mu.Lock()
	s.raiseN++
	nth := s.raiseN
	s.mu.Unlock()
	if r := rand.New(rand.NewSource(s.st.seed*104729 + int64(nth))); r.Intn(4) == 0 && !statesMixOld {
		s.fake.mu.Lock()
		s.fake.raiseAhead = time.Duration(1+r.Intn(8)) * time.Hour
		s.fake.mu.Unlock()
		s.reach.add("raise_future_generation", 1)
	}
	s.fake.raise(wait, lag)
	s.mu.Lock()
	s.raisedAt = time.Now()
	s.mu.Unlock()
	time.Sleep(lag + time.Second)
}

func (s *statesSim) pick(n int) (i int) {
	s.draw(func(r *rand.Rand) { i = r.Intn(n) })
	return i
}

// rewind moves the committed offsets back to the first of the rows, or marks the rows as not coming back.
func (s *statesSim) replay(gone map[identity]bool, replay bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for id := range gone {
		kp := s.kparts[id.p]
		if id.o >= kp.committed {
			continue // still to be read
		}
		if replay {
			kp.committed = id.o
			s.rewinds++
		}
	}
	if replay {
		return
	}
	if s.gone == nil {
		s.gone = map[identity]bool{}
	}
	for id := range gone {
		if id.o < s.kparts[id.p].committed {
			s.gone[id] = true
			if s.goneAt == nil {
				s.goneAt = map[identity]time.Time{}
			}
			s.goneAt[id] = time.Now()
			if s.goneOrd == nil {
				s.goneOrd = map[identity]int64{}
			}
			s.goneOrd[id] = s.ord.Add(1)
			s.note("GONE p%d row %d: deleted by the operator, not to be read again", id.p, id.o)
		}
	}
}

// deleteRows deletes a whole cell, its top units, one of its middle units, part of a unit, or any range of
// offsets, with or without the rollups' rows. It returns "" if there was nothing to delete.
func (s *statesSim) deleteRows() (kind string, gone map[identity]bool) {
	f := s.fake
	f.mu.Lock()
	defer f.mu.Unlock()
	g := f.maxGen()
	cells := map[cellGen]uint32{} // the highest unit
	var order []cellGen
	for _, p := range f.parts {
		if p.inKeeper && p.unit > 0 && len(p.rows) > 0 {
			c := cellGen{p.rows[0].p, p.day, p.shard, p.gen}
			if cells[c] == 0 {
				order = append(order, c)
			}
			cells[c] = max(cells[c], p.unit)
		}
	}
	if len(order) == 0 {
		return "", nil
	}
	var cur []cellGen
	for _, c := range order {
		if c.gen == g {
			cur = append(cur, c)
		}
	}
	if len(cur) == 0 {
		cur = order
	}
	c := cur[s.pick(len(cur))]
	top := cells[c]
	in := func(p *fpart) bool {
		return p.inKeeper && len(p.rows) > 0 && cellGen{p.rows[0].p, p.day, p.shard, p.gen} == c
	}
	rollups := s.chance(0.65)
	var match func(p *fpart, r frow) bool
	switch k := s.pick(5); {
	case k == 0:
		kind = "cell"
		match = func(p *fpart, _ frow) bool { return in(p) }
	case k == 1 || k == 2 && top < 3:
		kind = "top"
		from := top - uint32(s.pick(min(int(top), 3)))
		match = func(p *fpart, _ frow) bool { return in(p) && p.unit >= from }
	case k == 2:
		kind = "middle"
		u := 1 + uint32(s.pick(int(top)-1))
		match = func(p *fpart, _ frow) bool { return in(p) && p.unit == u }
	case k == 3:
		kind = "part"
		var big []*fpart
		for _, p := range f.parts {
			if in(p) && len(p.rows) > 1 {
				big = append(big, p)
			}
		}
		if len(big) == 0 {
			return "", nil
		}
		x := big[s.pick(len(big))]
		cut := x.rows[1+s.pick(len(x.rows)-1)].o
		match = func(p *fpart, r frow) bool { return p == x && r.o >= cut }
	default:
		kind = "range"
		lo := int64(s.pick(s.st.rows))
		hi := lo + int64(s.pick(s.st.rows))
		match = func(_ *fpart, r frow) bool { return r.p == c.p && r.o >= lo && r.o <= hi }
	}
	gone = f.deleteWhere(rollups, match)
	if len(gone) == 0 {
		return "", nil
	}
	f.note("DELETE %s of %+v: %d rows, rollups too: %v", kind, c, len(gone), rollups)
	if !rollups {
		kind += "_raw_only"
	}
	return kind, gone
}

// dropDay drops a day's partition on raw, on every shard or on one.
func (s *statesSim) dropDay() (kind string, gone map[identity]bool) {
	rows := s.kparts[s.pick(len(s.kparts))].rows
	day, only := Day(rows[s.pick(len(rows))].Time, time.UTC), -1
	if s.pick(3) == 0 {
		only = s.pick(s.st.shards)
	}
	kind = "drop_partition"
	rollups := s.chance(0.7)
	if !rollups {
		kind += "_raw_only"
	}
	gone = map[identity]bool{}
	s.fake.mu.Lock()
	defer s.fake.mu.Unlock()
	for shard := 0; shard < s.st.shards; shard++ {
		if only < 0 || shard == only {
			for id := range s.fake.dropRawDay(shard, day, rollups) {
				gone[id] = true
			}
		}
	}
	return kind, gone
}

// loseReplica: a replica that alone holds a committed part fails for good and is dropped. It waits for such a
// part while the writers run; "" if none came.
func (s *statesSim) loseReplica() string {
	if s.st.reps < 2 || len(s.fake.dropped) > 0 {
		return ""
	}
	for end := time.Now().Add(20 * time.Minute); time.Now().Before(end); time.Sleep(200 * time.Millisecond) {
		s.fake.mu.Lock()
		r := s.fake.onlyCopy()
		s.fake.mu.Unlock()
		if r != "" {
			s.fake.setDown([]string{r}, time.Now().Add(365*24*time.Hour))
			time.Sleep(s.dur(time.Second, 30*time.Minute))
			return r
		}
	}
	return ""
}

// loseQueryLog: query_log rows are gone, on every replica or on one, all or the newest or oldest.
func (s *statesSim) loseQueryLog() {
	from, to := time.Time{}, time.Now().Add(time.Hour)
	at := time.Now().Add(-s.dur(time.Minute, 2*time.Hour))
	switch s.pick(4) {
	case 0:
		from = at
	case 1:
		to = at
	}
	reps := s.fake.allReplicas()
	if s.chance(0.4) {
		i := s.pick(len(reps))
		reps = reps[i : i+1]
	}
	s.reach.add("query_log_lost", 1)
	for _, r := range reps {
		s.fake.loseLogs(r, from, to)
	}
}

// onCall is the operator who answers SanzuSinkPartitionBlocked{reason="unit_missing"}: it raises the generation some
// time after the sink reports it. A report without a missing unit is a violation.
func (s *statesSim) onCall() {
	defer s.loops.Done()
	for s.nap(s.dur(2*time.Minute, 20*time.Minute)) {
		s.mu.Lock()
		var ps []*proc
		for i, on := range s.live {
			if on {
				ps = append(ps, s.slots[i])
			}
		}
		recent := time.Since(s.raisedAt) < 20*time.Minute
		s.mu.Unlock()
		missing := false
		for _, p := range ps {
			sk := p.w.sink.(*Sink)
			sk.bmu.Lock()
			held := map[int32]blockedState{}
			for part, b := range sk.blocked {
				if b.reason == ReasonUnitMissing {
					held[part] = b
				}
			}
			sk.bmu.Unlock()
			for part := range held {
				s.fake.mu.Lock()
				real := s.fake.unitMissing(part)
				s.fake.mu.Unlock()
				if !real && !recent {
					s.mu.Lock()
					s.wrong = append(s.wrong, fmt.Sprintf("HOLD: W%d reports unit_missing for partition %d, and no unit is missing", p.w.id, part))
					s.mu.Unlock()
				}
				missing = true
			}
		}
		if !missing || recent {
			continue
		}
		s.ops <- struct{}{} // not while Connect is being stopped or started
		s.reach.add("hold_unit_missing_then_raise", 1)
		s.raiseGen(15*time.Minute, 30*time.Second)
		<-s.ops
	}
}

// disk_loss_confirmed excuses a lost row only if a process confirmed it before the crash and acknowledged its block
// after it, with no new read of the row from Kafka. Anything else is a LOSS.
func TestDiskLossConfirmedBothSides(t *testing.T) {
	id := identity{1, 7, 100}
	for _, tc := range []struct {
		name                       string
		confirm, loss, ack, reread int // seconds; 0: never
		sameProc                   bool
		want                       bool
	}{
		{"confirmed, crash, acknowledged", 10, 20, 30, 0, true, true},
		{"never confirmed", 0, 20, 30, 0, true, false},
		{"confirmed after the crash", 25, 20, 30, 0, true, false},
		{"never acknowledged", 10, 20, 0, 0, true, false},
		{"acknowledged before the crash", 10, 20, 15, 0, true, false},
		{"read again after the crash", 10, 20, 30, 25, true, false},
		{"confirmed by one process, acknowledged by another", 10, 20, 30, 0, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFakeR(newVClock(), 1, 1, 1, faultCfg{rollups: 1})
			base := f.clock.Now()
			at := func(s int) time.Time { return base.Add(time.Duration(s) * time.Second) }
			f.truth.diskRaws[id] = at(tc.loss)
			if tc.confirm > 0 {
				f.truth.confirmed[id] = map[int]time.Time{1: at(tc.confirm)}
			}
			if tc.ack > 0 {
				proc := 1
				if !tc.sameProc {
					proc = 2
				}
				f.truth.acked[id] = map[int]time.Time{proc: at(tc.ack)}
			}
			if tc.reread > 0 {
				f.truth.delivered[id] = at(tc.reread)
			}
			if got := f.diskLossConfirmed(id); got != tc.want {
				t.Errorf("excused %v, want %v", got, tc.want)
			}
		})
	}
}

// someReplicaDown: some replica of any shard is down now.
func (f *fakeCH) someReplicaDown() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	now := f.clock.Now()
	for _, r := range f.allReplicas() {
		// a lost replica (down for a year, then rebuilt) is not waited for: the operator removes it first
		if f.isDown(r) && f.down[r].Sub(now) < 24*time.Hour {
			return true
		}
	}
	return false
}

// raise_generation.sh refuses unless every replica of every shard answers, so the operator waits; the replica
// that takes the INSERT shows the new generation at once, the others after the replication lag.
func TestRaiseWaitsForEveryReplica(t *testing.T) {
	synctest.Test(t, func(*testing.T) {
		clock := &vclock{wall: true}
		f := newFakeR(clock, 1, 1, 3, faultCfg{rollups: 1})
		f.useStates(1, 1000, time.Hour, 0)
		s := &statesSim{harness: &harness{fake: f}}
		start := clock.Now()
		f.setDown([]string{"ch-1-2"}, start.Add(5*time.Minute))
		done := make(chan struct{})
		go func() { s.raiseGen(15*time.Minute, 10*time.Second); close(done) }()
		time.Sleep(4 * time.Minute)
		f.mu.Lock()
		n := len(f.logs.gens)
		f.mu.Unlock()
		if n != 0 {
			t.Fatalf("raised while a replica was down: %d rows", n)
		}
		<-done
		f.mu.Lock()
		defer f.mu.Unlock()
		atOnce := 0
		for _, r := range f.logs.gens {
			if r.at.Before(start.Add(5 * time.Minute)) {
				t.Errorf("%s shows the generation at +%s, before every replica was up", r.replica, r.at.Sub(start))
			}
			if !r.at.After(r.usable.Add(-15 * time.Minute).Add(time.Second)) {
				atOnce++
			}
		}
		if atOnce != 1 {
			t.Errorf("no replica shows it at once: %v", f.logs.gens)
		}
	})
}

// The index is chosen at the claim's last lookup before the send that lands. An identical retry that lands after the
// log row became readable is excused by the cause of the first reuse; a send after a NEW lookup that could have
// seen the row is a failure.
func TestReuseEvidenceIsJudgedAtTheLastLookup(t *testing.T) {
	for _, tc := range []struct {
		name         string
		lookupAgo    time.Duration // the claim's last lookup, before the commit
		wantEvidence bool
	}{
		{"identical retry: the lookup came before the row was readable", 2 * time.Minute, false},
		{"a new lookup after the row was readable", 10 * time.Second, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clock := newVClock()
			f := newFakeR(clock, 1, 1, 2, faultCfg{rollups: 1})
			f.useStates(1, 1000, time.Hour, 0)
			k := bkey{0, 20260101, "tok"}
			f.truth.commit(k, 0, 5, 1) // unit 1 used, its rows are gone
			clock.Add(time.Hour)
			now := clock.Now()
			flushed := now.Add(-4 * time.Minute) // readable (older than historyTTL) since 1 min ago
			f.logs.queries = append(f.logs.queries, queryRow{ct: claimToken{units: true, day: 20260101, gen: 5, shard: 1, n: 0}, replica: "ch-1-1", at: flushed, flushed: flushed, finished: true})
			f.lookedAt, f.claimLook = map[lookKey]time.Time{{1, 0, 7}: now.Add(-tc.lookupAgo)}, map[string]time.Time{}
			f.sending(1, InsertRequest{Partition: 0, QueryID: "q", Rows: []*Row{{Partition: 0, Offset: 7}}})
			f.noteUse(k, 0, 5, 1, "q")
			if got := len(f.truth.shown) > 0; got != tc.wantEvidence {
				t.Errorf("shown=%v, want %v (rules %v)", got, tc.wantEvidence, f.truth.rules)
			}
		})
	}
}

// reuse_failed_row_present is an approved residual only if: (1) rows of that very cell were deleted, or its
// partition dropped, with no raise after; (2) the only log evidence is a failed INSERT; (3) raw is exact at the end.
// Each condition that is missing fails the check.
func TestFailedRowReuseIsExcusedOnlyStrictly(t *testing.T) {
	cell := cellGen{0, 20260101, 0, 5}
	for _, tc := range []struct {
		name      string
		del       bool // the operator deleted rows of the cell
		raise     bool // a raise after the delete
		finished  bool // a finished log row of the unit, readable at the lookup
		wantFail  bool
		notStored bool // the error row belongs to an attempt that stored nothing
		late      bool // the error row was written after the claim's last lookup
		wantRule  string
	}{
		{"deleted, no raise, only a failed row: excused", true, false, false, false, false, false, failedRowPresent},
		{"no delete of the cell: fails (condition 1)", false, false, false, true, false, false, ""},
		{"deleted, then a raise: fails (condition 1)", true, true, false, true, false, false, ""},
		{"a finished row was readable: fails (condition 2)", true, false, true, true, false, false, ""},
		{"an error row of an attempt that stored nothing selects no rule: fails", true, false, false, true, true, false, ""},
		{"an error row written after the last lookup does not select it: not read yet", true, false, false, false, false, true, "log_row_not_read_yet"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clock := newVClock()
			f := newFakeR(clock, 1, 1, 2, faultCfg{rollups: 1})
			f.useStates(1, 1000, time.Hour, 0)
			k := bkey{0, cell.day, "tok"}
			f.truth.commit(k, 0, cell.gen, 1)
			clock.Add(time.Hour)
			if tc.del {
				f.truth.opDeleted[cell] = clock.Now()
				clock.Add(time.Minute)
			}
			if tc.raise {
				f.raise(0, 0)
				clock.Add(time.Minute)
			}
			old := clock.Now().Add(-10 * time.Minute)
			ct := claimToken{units: true, day: cell.day, gen: cell.gen, shard: 1, n: 0}
			f.committedQ = map[string]bool{"q1": !tc.notStored}
			flushed := old
			f.lookedAt, f.claimLook = map[lookKey]time.Time{{1, 0, 7}: clock.Now().Add(-time.Minute)}, map[string]time.Time{}
			if tc.late {
				flushed = clock.Now() // after the claim's last lookup
			}
			f.logs.queries = append(f.logs.queries, queryRow{ct: ct, replica: "ch-1-1", at: old, flushed: flushed, finished: tc.finished, qid: "q1"})
			f.sending(1, InsertRequest{Partition: 0, QueryID: "q2", Rows: []*Row{{Partition: 0, Offset: 7}}})
			f.noteUse(k, 0, cell.gen, 1, "q2")
			failed := len(f.truth.unnamed)+len(f.truth.shown) > 0
			if failed != tc.wantFail {
				t.Errorf("failed=%v, want %v (unnamed %v, shown %v)", failed, tc.wantFail, f.truth.unnamed, f.truth.shown)
			}
			if tc.wantRule != "" && f.truth.rules[tc.wantRule] != 1 {
				t.Errorf("want the rule %s, got %v", tc.wantRule, f.truth.rules)
			}
		})
	}
	t.Run("raw not exact afterwards: fails (condition 3)", func(t *testing.T) {
		tr := &truth{failedRow: []failedRowCell{{0, "tok"}}}
		if got := tr.failedRowRawNotExact([]string{"DUP ch-1-1: row (0,7) stored 2 times"}); len(got) != 1 {
			t.Errorf("a duplicate in the partition must fail it: %v", got)
		}
		if got := tr.failedRowRawNotExact([]string{"LOSS ch-1-1: row (0,3) missing"}); len(got) != 1 {
			t.Errorf("a lost row in the partition must fail it: %v", got)
		}
		if got := tr.failedRowRawNotExact([]string{"DUP ch-1-1: row (1,7) stored 2 times", "ROLLUP0 row (0,7) SHORT"}); len(got) != 0 {
			t.Errorf("another partition's row and a rollup violation are not condition 3: %v", got)
		}
	})
}

// The replica that takes the raise (shows it at once) is a live one, never a dropped or a down replica.
func TestRaiseIsTakenByALiveReplica(t *testing.T) {
	clock := newVClock()
	f := newFakeR(clock, 1, 1, 3, faultCfg{rollups: 1})
	f.useStates(1, 1000, time.Hour, 0)
	f.dropped = map[string]bool{"ch-1-1": true}
	f.setDown([]string{"ch-1-1"}, clock.Now().Add(365*24*time.Hour))
	for range 60 {
		clock.Add(time.Minute)
		f.raise(time.Minute, 20*time.Second)
	}
	now := time.Time{}
	f.mu.Lock()
	defer f.mu.Unlock()
	atOnce := map[uint32]string{}
	for _, r := range f.logs.gens {
		if now = r.usable.Add(-time.Minute); !r.at.After(now.Add(time.Second)) {
			atOnce[r.gen] = r.replica
		}
	}
	for g, rep := range atOnce {
		if rep == "ch-1-1" {
			t.Errorf("generation %d: the dropped replica took the raise", g)
		}
	}
	if len(atOnce) == 0 {
		t.Error("no replica showed a raise at once")
	}
}

// reuse_failed_row_replica_lost: SYSTEM DROP REPLICA lost committed rows of that very cell with no raise after; only
// an error row of an attempt that stored (or was deduplicated); raw exact at the end. Each missing condition fails.
func TestFailedRowReuseAfterAReplicaWasLost(t *testing.T) {
	cell := cellGen{0, 20260101, 0, 5}
	for _, tc := range []struct {
		name        string
		lost, raise bool
		wantFail    bool
	}{
		{"a replica lost the cell's rows, no raise: excused by its own name", true, false, false},
		{"no replica was dropped: fails (condition 1)", false, false, true},
		{"a raise came after the drop: fails (condition 1)", true, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clock := newVClock()
			f := newFakeR(clock, 1, 1, 2, faultCfg{rollups: 1})
			f.useStates(1, 1000, time.Hour, 0)
			k := bkey{0, cell.day, "tok"}
			f.truth.commit(k, 0, cell.gen, 1)
			clock.Add(time.Hour)
			if tc.lost {
				f.dropped = map[string]bool{"ch-1-2": true}
				f.truth.replicaLost[cell] = clock.Now()
				clock.Add(time.Minute)
			}
			if tc.raise {
				f.raise(0, 0)
				clock.Add(time.Minute)
			}
			old := clock.Now().Add(-10 * time.Minute)
			f.committedQ = map[string]bool{"q1": true}
			f.logs.queries = append(f.logs.queries, queryRow{ct: claimToken{units: true, day: cell.day, gen: cell.gen, shard: 1, n: 0}, replica: "ch-1-1", at: old, flushed: old, qid: "q1"})
			f.noteUse(k, 0, cell.gen, 1, "")
			if failed := len(f.truth.unnamed) > 0; failed != tc.wantFail {
				t.Errorf("failed=%v, want %v (%v)", failed, tc.wantFail, f.truth.unnamed)
			}
			if !tc.wantFail && f.truth.rules["reuse_failed_row_replica_lost"] != 1 {
				t.Errorf("rules %v", f.truth.rules)
			}
		})
	}
}

// log_row_not_read_yet holds only if the reusing process had not read the INSERT history of that shard, on the row's
// server, after the row was flushed and before the claim's last lookup.
func TestNotReadYetNeedsNoReadAfterTheFlush(t *testing.T) {
	for _, tc := range []struct {
		name      string
		readAgo   time.Duration // the process's read of the history, before the lookup
		wantShown bool
	}{
		{"a new process read the whole history after the row was flushed: evidence", 30 * time.Second, true},
		{"a running process whose last read was before the flush: excused", 2 * time.Minute, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clock := newVClock()
			f := newFakeR(clock, 1, 1, 2, faultCfg{rollups: 1})
			f.useStates(1, 1000, time.Hour, 0)
			k := bkey{0, 20260101, "tok"}
			f.truth.commit(k, 0, 5, 1)
			clock.Add(time.Hour)
			now := clock.Now()
			flushed := now.Add(-time.Minute) // flushed 1 min before the lookup
			row := queryRow{ct: claimToken{units: true, day: 20260101, gen: 5, shard: 1, n: 0}, replica: "ch-1-1", at: flushed, flushed: flushed, finished: true, qid: "q1"}
			f.logs.queries = append(f.logs.queries, row)
			f.reads = []historyRead{{proc: 7, shard: 0, since: now.Add(-time.Hour), until: now.Add(-tc.readAgo + time.Second), at: now.Add(-tc.readAgo), asked: map[string]bool{"ch-1-1": true, "ch-1-2": true}}}
			f.lookedAt, f.claimLook, f.claimProc = map[lookKey]time.Time{{7, 0, 3}: now}, map[string]time.Time{}, map[string]int{}
			f.sending(7, InsertRequest{Partition: 0, QueryID: "q2", Rows: []*Row{{Partition: 0, Offset: 3}}})
			f.noteUse(k, 0, 5, 1, "q2")
			if got := len(f.truth.shown) > 0; got != tc.wantShown {
				t.Errorf("shown=%v, want %v (rules %v)", got, tc.wantShown, f.truth.rules)
			}
			if !tc.wantShown && f.truth.rules["log_row_not_read_yet"] != 1 {
				t.Errorf("rules %v", f.truth.rules)
			}
		})
	}
}

// rollup_over_disk_lost_record: the rollup's record of exactly that token was cleared by a disk loss, the later push
// has the same token and other rows than its raw part, and raw holds the row once. Anything else stays a failure.
func TestRollupOverDiskLostRecord(t *testing.T) {
	for _, tc := range []struct {
		name         string
		cleared      bool // the rollup's record of token B was cleared by diskLoss
		bHoldsTheRow bool // B's raw part holds the row (then it is not "other rows")
		wantClass    string
		wantBad      bool
	}{
		{"cleared record, other rows: its own excuse", true, false, "rollup_over_disk_lost_record", false},
		{"the record was not cleared: a DOUBLE", false, false, "", true},
		{"the push is of rows B's raw part holds: a DOUBLE", true, true, "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clock := newVClock()
			f := newFakeR(clock, 1, 1, 2, faultCfg{rollups: 1})
			f.useStates(1, 1000, time.Hour, 0)
			id := identity{0, 5, 100}
			a := &fpart{id: 1, shard: 0, day: 20260102, token: "A", inKeeper: true}
			f.truth.pushes[0][id] = []push{{token: "A"}, {token: "B"}}
			f.truth.raw[bkey{0, 20260102, "A"}] = []identity{id}
			if tc.bHoldsTheRow {
				f.truth.raw[bkey{0, 20260102, "B"}] = []identity{id}
			} else {
				f.truth.raw[bkey{0, 20260102, "B"}] = []identity{{0, 3, 99}}
			}
			if tc.cleared {
				f.truth.recordCleared[pushKey{1, bkey{0, 20260102, "B"}}] = true
			}
			class, bad := f.rollupVerdict(1, id, a, map[int]int{})
			if class != tc.wantClass || (bad != "") != tc.wantBad {
				t.Errorf("class %q bad %q, want class %q bad %v", class, bad, tc.wantClass, tc.wantBad)
			}
		})
	}
}

// A count of RollupsUnverified from the data-error path (loop.go, sendDataErr: the row was found stored under another
// process's unit) excuses a short rollup only for a process whose own INSERT with that row was rejected and that met
// the part, and at most as often as it counted.
func TestWasCountedAcceptsTheDataErrorPath(t *testing.T) {
	clock := newVClock()
	f := newFakeR(clock, 1, 1, 2, faultCfg{rollups: 1})
	f.useStates(1, 1000, time.Hour, 0)
	id := identity{0, 5, 100}
	p := &fpart{id: 9, shard: 0, day: 20260102, token: "T"}
	q := &fpart{id: 10, shard: 0, day: 20260102, token: "T2"}
	own, rejected, other := bkey{0, 20260102, "T"}, bkey{0, 20260102, "R"}, bkey{0, 20260102, "X"}
	if f.wasCounted(id, p, own, nil) {
		t.Error("a process that met the part and counted nothing must still fail")
	}
	f.truth.dataErr = map[int]map[identity]bkey{2: {id: rejected}}
	if f.wasCounted(id, p, own, nil) {
		t.Error("a process that did not meet the part must not excuse it")
	}
	f.truth.seen[seenKey{9, 2}] = clock.Now()
	if f.wasCounted(id, p, own, nil) {
		t.Error("a process that met the part and counted nothing must still fail")
	}
	f.truth.unverTok = map[int]map[bkey]int{2: {other: 1}}
	if f.wasCounted(id, p, own, nil) {
		t.Error("a count of another token must not excuse this unit")
	}
	f.truth.unverTok[2][rejected] = 1
	if !f.wasCounted(id, p, own, nil) {
		t.Error("the process whose own INSERT (token R) was rejected, that met the part and counted that token, counted it")
	}
	if !f.wasCounted(id, p, own, nil) {
		t.Error("asking again about the same part gives the same answer")
	}
	f.truth.seen[seenKey{10, 2}] = clock.Now()
	f.truth.dataErr[2][identity{0, 5, 100}] = rejected
	if f.wasCounted(id, q, bkey{0, 20260102, "T2"}, nil) {
		t.Error("at most as many parts as it counted: one count excuses one part")
	}
	// the identical retries that a process gave up: its count of exactly that token
	id3, p3, own3 := identity{0, 7, 100}, &fpart{id: 11, shard: 0, day: 20260102, token: "T3"}, bkey{0, 20260102, "T3"}
	f.truth.sent = map[bkey]map[int]bool{own3: {3: true}}
	f.truth.unverTok[3] = map[bkey]int{other: 1}
	if f.wasCounted(id3, p3, own3, map[int]int{3: 1}) {
		t.Error("a give-up count of another token (the number of counts matches) must not excuse this one")
	}
	f.truth.unverTok[3][own3] = 1
	if !f.wasCounted(id3, p3, own3, nil) {
		t.Error("the process that gave up its identical retries of the token and counted that token")
	}
}

// A ghost that shows in the detail answer is listed only when the real query would return it: its time_received
// (own time +- 1 s) must lie inside the claim's range (smallest to largest of q.Times).
func TestShownGhostIsListedOnlyInsideTheTimeRange(t *testing.T) {
	newF := func() *fakeCH {
		f := newFake(newVClock(), 1, 1, faultCfg{})
		f.ghost = map[identity]bool{{0, 5, 0}: true}
		f.ghostShow = map[identity]bool{{0, 5, 0}: true}
		return f
	}
	foreign := func(hits []PartHit) int {
		n := 0
		for _, h := range hits {
			if strings.HasPrefix(h.Part, "foreign-") {
				n++
			}
		}
		return n
	}
	day := Day(time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC).Unix(), time.UTC)
	for _, tc := range []struct {
		name  string
		offs  []int64
		times []int64
		want  bool
	}{
		{"range wide: own time + 1 s inside", []int64{4, 5, 6}, []int64{1000, 1010, 1020}, true},
		{"own time is the largest: own time - 1 s inside", []int64{4, 5}, []int64{1000, 1010}, true},
		{"all rows have the same time: nothing lies inside", []int64{4, 5}, []int64{1010, 1010}, false},
		{"one row", []int64{5}, []int64{1010}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newF()
			hits, _, err := f.Detail(context.Background(), LookupQuery{Partition: 0, Day: day, Offsets: tc.offs, Times: tc.times})
			if err != nil {
				t.Fatal(err)
			}
			if got := foreign(hits) > 0; got != tc.want {
				t.Errorf("foreign hit listed %v, want %v (hits %+v)", got, tc.want, hits)
			}
			for _, h := range hits {
				if strings.HasPrefix(h.Part, "foreign-") && (h.Gen != 0 || h.Unit != 0 || !h.InKeeper || h.Time == tc.times[slices.Index(tc.offs, h.Offset)]) {
					t.Errorf("a foreign hit must have Gen 0, Unit 0, be in Keeper and have another time: %+v", h)
				}
			}
		})
	}
}

// The fake's Keeper outage: the INSERT in its commit ends committed with its reply lost, or not committed with an
// unlisted part on one replica that stays until the table's part check after Keeper is back; while Keeper is away
// INSERTs fail with 242, everything that reads system.zookeeper fails, and row lookups work.
func TestFakeKeeperOutage(t *testing.T) {
	seen := map[string]bool{}
	for seed := int64(1); seed < 40 && len(seen) < 2; seed++ {
		clock := newVClock()
		f := newFake(clock, seed, 1, faultCfg{pOutage: 1})
		blk := testBlock(0, 1, 0, 4, t0)
		req := InsertRequest{Unit: 1, Day: Day(t0, time.UTC), Token: ceToken(0)}
		for i := range blk.Rows {
			req.Rows = append(req.Rows, &blk.Rows[i])
		}
		start := clock.Now()
		err := f.Insert(context.Background(), req)
		if err == nil {
			t.Fatal("the INSERT in the commit that loses Keeper must end with an error")
		}
		if !f.keeperOut() || f.outUntil.Sub(start) < time.Minute || f.outUntil.Sub(start) > 40*time.Minute {
			t.Fatalf("no outage of 1 to 40 minutes: until %v after %v", f.outUntil, start)
		}
		f.mu.Lock()
		kind := "committed"
		if !f.keeper[0].has[bkey{0, Day(t0, time.UTC), req.Token}] {
			kind = "unlisted"
			if d := f.parts[0].discardAt; d.Before(f.outUntil) {
				t.Errorf("the unlisted part is detached at %v, before Keeper is back at %v", d, f.outUntil)
			}
		}
		f.mu.Unlock()
		seen[kind] = true
		if e := f.Insert(context.Background(), req); e == nil || !strings.Contains(e.Error(), "242") {
			t.Errorf("an INSERT during the outage: %v, want 242", e)
		}
		if _, _, e := f.Detail(context.Background(), LookupQuery{Partition: 0, Day: Day(t0, time.UTC), Offsets: []int64{0}}); e == nil {
			t.Error("Detail must fail while Keeper is away")
		}
		if _, e := f.DedupStats(context.Background(), 0); e == nil {
			t.Error("DedupStats must fail while Keeper is away")
		}
		res, e := f.Lookup(context.Background(), LookupQuery{Partition: 0, Day: Day(t0, time.UTC), Offsets: []int64{0}})
		if e != nil || len(res.Hits) != 1 {
			t.Errorf("a row lookup works during the outage and sees the row: %v, %v", res.Hits, e)
		}
		clock.Add(f.outRestart.Sub(clock.Now()) + time.Second)
		f.cfg.pOutage = 0
		if e := f.Insert(context.Background(), req); e != nil && strings.Contains(e.Error(), "242") {
			t.Errorf("the table accepts INSERTs after the restart: %v", e)
		}
		if _, _, e := f.Detail(context.Background(), LookupQuery{Partition: 0, Day: Day(t0, time.UTC), Offsets: []int64{0}}); e != nil {
			t.Errorf("Detail works once Keeper is back: %v", e)
		}
	}
	if !seen["committed"] || !seen["unlisted"] {
		t.Errorf("both outcomes expected within 40 seeds, saw %v", seen)
	}
}

// Overtaking (panel A, A1): another INSERT with the same token and other rows runs between A's raw commit and A's
// push, deduplicates on raw and pushes its own rows first. The rollup then drops A's push: raw is exact, the rollup
// holds B's rows only.
func TestFakeOvertakeLetsAnotherInsertPushFirst(t *testing.T) {
	for _, overtaken := range []bool{true, false} {
		clock := newVClock()
		f := newFake(clock, 1, 1, faultCfg{rollups: 1, pOvertake: map[bool]float64{true: 1, false: 0}[overtaken]})
		if overtaken {
			f.ovRNG = rand.New(rand.NewSource(1))
		}
		mk := func(lo, hi int64) InsertRequest {
			blk := testBlock(0, 1, lo, hi, t0)
			r := InsertRequest{Unit: 1, Day: Day(t0, time.UTC), Token: ceToken(0), QueryID: map[int64]string{15: "b", 20: "a"}[hi]}
			for i := range blk.Rows {
				r.Rows = append(r.Rows, &blk.Rows[i])
			}
			return r
		}
		f.inGap = func() {
			f.inGap = nil
			if err := f.Insert(context.Background(), mk(0, 15)); err != nil {
				t.Errorf("B: %v", err)
			}
		}
		if !overtaken {
			if err := f.Insert(context.Background(), mk(0, 15)); err != nil { // B after A's push, as a control
				t.Fatal(err)
			}
			f.inGap = nil
		}
		if err := f.Insert(context.Background(), mk(0, 20)); err != nil {
			t.Fatalf("A: %v", err)
		}
		f.mu.Lock()
		raw := 0
		for _, p := range f.parts {
			raw += len(p.rows)
		}
		short := 0
		for o := int64(16); o <= 20; o++ {
			if f.rollup[0][identity{0, o, t0 + o}] == 0 && f.rollup[0][identity{0, o, testBlock(0, 1, o, o, t0).Rows[0].Time}] == 0 {
				short++
			}
		}
		n := f.overtakes
		var created, dedup string
		for _, m := range f.logs.mvParts {
			if m.created {
				created += m.qid
			}
			if m.dedup {
				dedup += m.qid
			}
		}
		okA, okB := f.mvFromLog("a"), f.mvFromLog("b")
		f.mu.Unlock()
		if overtaken && (created != "b" || dedup != "a" || okA || !okB) {
			t.Errorf("part_log of the rollup: created by %q (want b), dropped for %q (want a); complete for a: %v (want false), for b: %v (want true)", created, dedup, okA, okB)
		}
		if overtaken && (n != 1 || short != 5) {
			t.Errorf("overtaken: overtakes %d (want 1), rollup rows 16..20 missing %d (want 5)", n, short)
		}
		if !overtaken && n != 0 {
			t.Errorf("control: overtakes %d, want 0", n)
		}
		if raw != 21 && overtaken {
			t.Errorf("raw holds %d rows, want 21 once each", raw)
		}
	}
}

// A rollup row lost with the disk while no process had acknowledged it is silent only if a process acknowledged it
// after the loss; otherwise it fails (and a count excuses it).
func TestOpenClaimRollupLossIsStrict(t *testing.T) {
	for _, tc := range []struct {
		name      string
		ackAfter  bool
		ackBefore bool
		want      string
		bad       bool
	}{
		{"acknowledged before the loss", false, true, "rollup_short_disk_lost_rollup_part_neither", false},
		{"first acknowledged after the loss", true, false, "rollup_short_disk_lost_rollup_part_neither_open_claim", false},
		{"never acknowledged", false, false, "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clock := newVClock()
			f := newFakeR(clock, 1, 1, 2, faultCfg{rollups: 1})
			f.useStates(1, 1000, time.Hour, 0)
			id := identity{0, 5, 100}
			p := &fpart{id: 9, shard: 0, day: 20260102, token: "T"}
			own := bkey{0, 20260102, "T"}
			at := clock.Now()
			f.truth.rollupLost = map[pushKey]bool{pushKey{1, own}: true}
			f.truth.rollupLostAt = map[identity]time.Time{}
			f.truth.rollupLostAt[id] = at
			f.truth.acked = map[identity]map[int]time.Time{id: {}}
			if tc.ackBefore {
				f.truth.acked[id][1] = at.Add(-time.Second)
			}
			if tc.ackAfter {
				f.truth.acked[id][2] = at.Add(time.Second)
			}
			class, bad := f.rollupVerdict(1, id, p, map[int]int{})
			if class != tc.want || (bad != "") != tc.bad {
				t.Errorf("class %q bad %q, want class %q bad %v", class, bad, tc.want, tc.bad)
			}
		})
	}
}

type stubBlocked struct{ blocked bool }

func (s *stubBlocked) isBlocked(int32) bool { return s.blocked }

// A process that slept for more than 2 minutes without progress while none of its partitions is marked blocked has a
// hold that nobody can see: UNSEEN HOLD. Calls to the server (no sleep) and progress are no hold.
func TestWatchFindsAHoldNobodySees(t *testing.T) {
	for _, tc := range []struct {
		name     string
		blocked  bool
		progress bool
		sleeps   bool
		want     bool
	}{
		{"sleeping, not blocked", false, false, true, true},
		{"sleeping, blocked", true, false, true, false},
		{"sleeping with progress in between", false, true, true, false},
		{"no sleep: the server works (a slow INSERT)", false, false, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clock := newVClock()
			f := newFake(clock, 1, 1, faultCfg{})
			end := f.watchBegin(1, 0, &stubBlocked{tc.blocked})
			defer end()
			sleep := f.watchSleep(1, func(context.Context, time.Duration) error { return nil })
			for i := 0; i < 8; i++ {
				clock.Add(30 * time.Second)
				if tc.sleeps {
					_ = sleep(context.Background(), 30*time.Second)
				}
				if tc.progress && i == 4 {
					f.watchProc(1)
				}
				f.watchTick()
			}
			if got := len(f.watchViolations()) > 0; got != tc.want {
				t.Errorf("violation %v, want %v: %v", got, tc.want, f.watchViolations())
			}
		})
	}
}

// A marked hold of 14 minutes followed by 30 s without a mark passes (its sleep is seen); 2 min 10 s without a mark fails.
func TestWatchCountsOnlyUnmarkedSleep(t *testing.T) {
	for _, tc := range []struct {
		name     string
		unmarked time.Duration
		want     bool
	}{{"marked 14 min, then 30 s unmarked", 30 * time.Second, false}, {"marked 14 min, then 2 min 10 s unmarked", 130 * time.Second, true}} {
		t.Run(tc.name, func(t *testing.T) {
			clock := newVClock()
			f := newFake(clock, 1, 1, faultCfg{})
			sb := &stubBlocked{true}
			end := f.watchBegin(1, 0, sb)
			defer end()
			sleep := f.watchSleep(1, func(context.Context, time.Duration) error { return nil })
			for i := 0; i < 28; i++ { // 14 min marked
				clock.Add(30 * time.Second)
				_ = sleep(context.Background(), 30*time.Second)
				f.watchTick()
			}
			sb.blocked = false // the hold ends; the next wait is unmarked
			for d := time.Duration(0); d < tc.unmarked; d += 10 * time.Second {
				clock.Add(10 * time.Second)
				_ = sleep(context.Background(), 10*time.Second)
				f.watchTick()
			}
			if got := len(f.watchViolations()) > 0; got != tc.want {
				t.Errorf("violation %v, want %v: %v", got, tc.want, f.watchViolations())
			}
		})
	}
}

// noRebuild (SANZU_NO_REBUILD=1) switches the hour rebuild off.
var noRebuild = os.Getenv("SANZU_NO_REBUILD") != ""

// rebuildLoop is the operator step "rebuild an hour of the rollups from raw without a raise, Connect running". It is
// allowed when the hour has ended, every partition's committed offset is past the hour's last record, 60 minutes of
// virtual time have gone by since the hour ended (a late INSERT, an identical retry and a heal are over by then), and
// no replay of rows runs (an operator action holds s.ops; a rewound partition is not past the hour's last record).
// The broken variant (st.earlyRebuild) rebuilds right after the hour ends. Own random source.
func (s *statesSim) rebuildLoop() {
	defer s.loops.Done()
	r := rand.New(rand.NewSource(s.st.seed*73 + 7))
	// The documented rule: 60 minutes after the moment every partition was SEEN past the hour's last record, with no
	// break since (a rewind or a replay resets it). pastSince[h] is that moment as this loop first saw it (never earlier
	// than the truth, so the wait can only be longer); any rewind since the last look clears all of them.
	pastSince := map[int64]time.Time{}
	seenRewinds := 0
	rebuiltOne := false
	for s.nap(time.Duration(1 + r.Int63n(int64(10*time.Minute)))) {
		select {
		case s.ops <- struct{}{}:
		default:
			continue // an operator action runs
		}
		now := time.Now()
		var hours []int64
		s.mu.Lock()
		if s.rewinds != seenRewinds {
			seenRewinds = s.rewinds
			pastSince = map[int64]time.Time{}
		}
		seen := map[int64]bool{}
		for _, kp := range s.kparts {
			for _, row := range kp.rows {
				if h := row.Time / 3600; !seen[h] {
					seen[h] = true
					hours = append(hours, h)
				}
			}
		}
		slices.Sort(hours)
		var ok []int64
		for _, h := range hours {
			if now.Unix() < (h+1)*3600 {
				continue // the hour has not ended
			}
			past := true
			for _, kp := range s.kparts {
				for _, row := range kp.rows {
					if row.Time/3600 == h && kp.committed <= row.Offset {
						past = false // the hour still has records to commit (or to commit again after a rewind)
					}
				}
			}
			if !past {
				delete(pastSince, h)
				continue
			}
			if _, has := pastSince[h]; !has {
				pastSince[h] = now
			}
			quiet := max(time.Hour, s.fake.winSec) // a heal may re-send up to the window after the rows' INSERT
			if s.st.earlyRebuild {
				quiet = 0
			}
			if now.Sub(pastSince[h]) >= quiet && !s.fake.rebuiltHour(h) {
				ok = append(ok, h)
			}
		}
		s.mu.Unlock()
		if len(ok) > 0 && r.Intn(2) == 0 {
			h := ok[r.Intn(len(ok))]
			if s.fake.retriedWithin(h, time.Hour) {
				s.reach.add("rebuild_hour_retried_in_the_hour_before", 1)
			}
			s.fake.rebuildHour(h)
			s.reach.add("rollup_rebuild_hour", 1)
			if !rebuiltOne {
				rebuiltOne = true
				s.reach.add("seeds_with_rebuild", 1)
			}
		}
		<-s.ops
	}
}

// An hour whose rollup rows were rebuilt from raw (without a raise, Connect running) must equal raw afterwards: a
// later push of the same rows (an identical retry or a heal whose rollup record did not exist) is a failure, with no
// excuse of the push class; an hour that was not rebuilt keeps the excuse.
func TestRebuiltHourAcceptsNoExcuse(t *testing.T) {
	for _, rebuilt := range []bool{false, true} {
		clock := newVClock()
		f := newFakeR(clock, 1, 1, 2, faultCfg{rollups: 1})
		f.useStates(1, 1000, time.Hour, 0)
		tm := int64(1767312000 + 5) // inside one hour
		id := identity{0, 5, tm}
		p := &fpart{id: 1, shard: 0, day: 20260102, token: "A", inKeeper: true, rows: []frow{{0, 5, tm, ""}}, local: "ch-1-1"}
		f.parts = []*fpart{p}
		f.truth.raw[bkey{0, 20260102, "A"}] = []identity{id}
		f.truth.pushes[0][id] = []push{{token: "A"}}
		f.rollup[0][id] = 1
		if rebuilt {
			f.rebuildHour(tm / 3600)
		}
		// the same rows are pushed again under another token whose own push had failed (a race): normally an excuse
		f.truth.pushes[0][id] = append(f.truth.pushes[0][id], push{token: "B"})
		f.truth.raw[bkey{0, 20260102, "B"}] = nil
		f.truth.failed[pushKey{1, bkey{0, 20260102, "B"}}] = true
		class, bad := f.rollupVerdict(1, id, p, nil)
		if !rebuilt && (class != "rollup_over_race" || bad != "") {
			t.Errorf("not rebuilt: class %q bad %q, want the race excuse", class, bad)
		}
		if rebuilt && (bad == "" || !strings.Contains(bad, "REBUILD")) {
			t.Errorf("rebuilt: class %q bad %q, want a REBUILD failure", class, bad)
		}
		// a rebuilt hour with exactly one push per row is right
		if rebuilt {
			f.rebuildHour(tm / 3600)
			if class, bad := f.rollupVerdict(1, id, p, nil); class != "" || bad != "" {
				t.Errorf("rebuilt hour, one push: class %q bad %q, want none", class, bad)
			}
		}
	}
}

// A push that failed and that nobody counted: excused only if every claim that met the part young ended without
// finishing (its own name if nobody met it young); a claim that met it young and FINISHED must have healed or counted.
func TestShortFollowsTheClaimNotTheProcess(t *testing.T) {
	for _, tc := range []struct {
		name  string
		met   bool
		acked bool
		want  string
		bad   bool
	}{
		{"met young, the process lived on but its claim never finished", true, false, "rollup_short_stale", false},
		{"met young, the claim finished", true, true, "", true},
		{"nobody met it young", false, false, "rollup_short_late_claim", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clock := newVClock()
			f := newFakeR(clock, 1, 1, 2, faultCfg{rollups: 1})
			f.useStates(1, 1000, time.Hour, 0)
			id := identity{0, 5, 100}
			own := bkey{0, 20260102, "T"}
			p := &fpart{id: 9, shard: 0, day: 20260102, token: "T", created: clock.Now(), inKeeper: true}
			f.truth.raw[own] = []identity{id}
			f.truth.failed[pushKey{1, own}] = true
			at := clock.Now().Add(time.Minute)
			if tc.met {
				f.truth.seen[seenKey{9, 2}] = at
			}
			if tc.acked {
				f.truth.acked = map[identity]map[int]time.Time{id: {2: at.Add(time.Second)}}
			}
			class, bad := f.rollupVerdict(1, id, p, map[int]int{})
			if class != tc.want || (bad != "") != tc.bad {
				t.Errorf("class %q bad %q, want class %q bad %v", class, bad, tc.want, tc.bad)
			}
		})
	}
}

// Every rollup commit needs Keeper: an INSERT that starts an outage (or whose overtake gap falls into one) pushes some
// rollups, the rest fail with no part_log row and the query does not finish; the sweep counts such INSERTs.
func TestOutageCutsRollupPushes(t *testing.T) {
	cut, whole := 0, 0
	for seed := int64(1); seed <= 60; seed++ {
		clock := newVClock()
		f := newFake(clock, seed, 1, faultCfg{rollups: 3, pOutage: 1})
		blk := testBlock(0, 1, 0, 3, t0)
		r := InsertRequest{Unit: 1, Day: Day(t0, time.UTC), Token: ceToken(0), QueryID: "q"}
		for i := range blk.Rows {
			r.Rows = append(r.Rows, &blk.Rows[i])
		}
		before := f.outCutPushes
		err := f.Insert(context.Background(), r)
		f.mu.Lock()
		if f.outages != 1 {
			t.Fatalf("seed %d: %d outages, want 1", seed, f.outages)
		}
		logged := map[int]bool{}
		for _, m := range f.logs.mvParts {
			if m.qid == "q" {
				logged[m.table] = true
			}
		}
		pushed := 0
		for j := 1; j <= 3; j++ {
			if f.keeper[j].has[bkey{0, Day(t0, time.UTC), ceToken(0)}] {
				pushed++
			}
		}
		if len(logged) != pushed {
			t.Errorf("seed %d: %d rollups pushed but %d with a part_log row: a failed push must leave none", seed, pushed, len(logged))
		}
		committed := false
		for _, p := range f.parts {
			committed = committed || p.inKeeper
		}
		if f.outCutPushes > before {
			cut++
			if pushed == 3 {
				t.Errorf("seed %d: counted as cut, but all pushes committed", seed)
			}
			if err == nil {
				t.Errorf("seed %d: the cut INSERT returned no error", seed)
			}
		} else if committed {
			whole++
			if pushed != 3 {
				t.Errorf("seed %d: not counted as cut, but only %d of 3 pushes committed", seed, pushed)
			}
		}
		f.mu.Unlock()
	}
	if cut == 0 || whole == 0 {
		t.Errorf("over 60 seeds: %d cut, %d whole: both must occur", cut, whole)
	}
}

func TestLogMVWritesNothingForAFailedPush(t *testing.T) {
	f := newFake(newVClock(), 1, 1, faultCfg{rollups: 1})
	f.logMV("q", "r", 1, false, false)
	if len(f.logs.mvParts) != 0 {
		t.Fatalf("a failed push logged %d rows", len(f.logs.mvParts))
	}
	f.logMV("q", "r", 1, false, true)
	f.logMV("q", "r", 1, true, false)
	if len(f.logs.mvParts) != 2 {
		t.Fatalf("logged %d rows, want 2 (dropped push, created)", len(f.logs.mvParts))
	}
}

// The rebuild vouches for a row under the raw token it had then. A late push of THAT token after the rebuild fails the
// seed (also if other rows of the hour were deleted meanwhile); a row that raw got again under another token (delete,
// raise, replay) is judged as if there had been no rebuild.
func TestRebuildVouchesOnlyForTheTokenItSaw(t *testing.T) {
	for _, tc := range []struct {
		name     string
		rawToken string // the token raw holds the row under when judged
		wantBad  bool
	}{{"late push of the old token", "A", true}, {"the row came again under another token", "C", false}} {
		t.Run(tc.name, func(t *testing.T) {
			clock := newVClock()
			f := newFakeR(clock, 1, 1, 2, faultCfg{rollups: 1})
			f.useStates(1, 1000, time.Hour, 0)
			tm := int64(1767312000 + 5)
			id := identity{0, 5, tm}
			other := identity{0, 6, tm}
			p := &fpart{id: 1, shard: 0, day: 20260102, token: "A", inKeeper: true, rows: []frow{{0, 5, tm, ""}, {0, 6, tm, ""}}, local: "ch-1-1"}
			f.parts = []*fpart{p}
			f.truth.raw[bkey{0, 20260102, "A"}] = []identity{id, other}
			f.truth.pushes[0][id] = []push{{token: "A"}}
			f.rollup[0][id] = 1
			f.rebuildHour(tm / 3600)
			// other rows of the hour are deleted, then the old token is pushed again (or the row came back under token C)
			f.truth.deleted(other, true)
			if tc.rawToken != "A" {
				p = &fpart{id: 2, shard: 0, day: 20260102, token: tc.rawToken, inKeeper: true, rows: []frow{{0, 5, tm, ""}}, local: "ch-1-1"}
				f.truth.raw[bkey{0, 20260102, tc.rawToken}] = []identity{id}
			}
			f.truth.pushes[0][id] = append(f.truth.pushes[0][id], push{token: "B"})
			f.truth.raw[bkey{0, 20260102, "B"}] = nil
			f.truth.failed[pushKey{1, bkey{0, 20260102, "B"}}] = true
			class, bad := f.rollupVerdict(1, id, p, nil)
			if got := strings.Contains(bad, "REBUILD"); got != tc.wantBad {
				t.Errorf("class %q bad %q, REBUILD failure %v, want %v", class, bad, got, tc.wantBad)
			}
		})
	}
}

// WEDGED counts only real outage time: the credit is the union of the outage intervals (each with 6 min after it) cut
// off at the end of the run, so it can never exceed the run; a hang of more than 6 h outside outages is reported also in
// a seed with many outages.
func TestWedgedCreditsOnlyRealOutageTime(t *testing.T) {
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	var iv []interval
	at := t0
	for i := 0; i < 21; i++ { // 21 outages of 20 min, 4 min apart: they overlap through their 6-minute tails
		iv = append(iv, interval{at, at.Add(26 * time.Minute)})
		at = at.Add(24 * time.Minute)
	}
	run := 8 * time.Hour
	end := t0.Add(run)
	credit := outageCredit(iv, t0, end)
	if credit > run {
		t.Fatalf("credit %v exceeds the run %v", credit, run)
	}
	old := time.Duration(len(iv)) * 26 * time.Minute // what summing every outage and its tail credited
	if old <= run {
		t.Fatalf("test setup: the summed credit %v should exceed the run %v", old, run)
	}
	if w := wedged(true, run, credit); w != "" {
		t.Errorf("a run that is all outage reported %q", w)
	}
	// the same outages, then the claim hangs 7 h with no outage
	long := run + 7*time.Hour
	if w := wedged(true, long, outageCredit(iv, t0, t0.Add(long))); w == "" {
		t.Error("a hang of 7 h outside outages passed")
	}
	if w := wedged(true, long, old); w != "" {
		t.Errorf("setup: the old credit %v was meant to hide the hang, got %q", old, w)
	}
	if w := wedged(false, long, 0); w != "" {
		t.Errorf("without a foreign identity held nothing is wedged: %q", w)
	}
}

// A zombie reads a row after the crash and is killed without acknowledging it: the excuse stays. A block that was read
// after the loss and ACKNOWLEDGED takes it back (then raw must hold the row: LOSS). The read time counts, not the
// acknowledgement's: a block read before the crash and acknowledged after it is no re-read.
func TestOnlyAnAcknowledgedReadTakesBackTheLossExcuse(t *testing.T) {
	id := identity{1, 7, 100}
	row := []Row{{Partition: 1, Offset: 7, Time: 100}}
	for _, tc := range []struct {
		name   string
		readAt int // seconds; 0: no acknowledged read
		want   bool
	}{{"zombie reads, never acknowledges", 0, true}, {"read before the crash, acknowledged after", 15, true}, {"read after the crash, acknowledged", 25, false}} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFakeR(newVClock(), 1, 1, 1, faultCfg{rollups: 1})
			base := f.clock.Now()
			at := func(s int) time.Time { return base.Add(time.Duration(s) * time.Second) }
			f.truth.diskRaws[id] = at(20)
			f.truth.confirmed[id] = map[int]time.Time{1: at(10)}
			f.truth.acked[id] = map[int]time.Time{1: at(30)}
			if tc.readAt > 0 {
				f.delivered(row, at(tc.readAt))
			}
			if got := f.diskLossConfirmed(id); got != tc.want {
				t.Errorf("excused %v, want %v", got, tc.want)
			}
		})
	}
}

// A rollup push commits but its part_log row is lost (the INSERT's time limit struck in between): the INSERT ends with
// 159, the rollups hold the rows, the log has no created row for them, and the identical retry gets 389 only.
func TestRollupPartLogRowLost(t *testing.T) {
	clock := newVClock()
	f := newFake(clock, 1, 1, faultCfg{rollups: 2, pLogLost: 1})
	blk := testBlock(0, 1, 0, 3, t0)
	mk := func(qid string) InsertRequest {
		r := InsertRequest{Unit: 1, Day: Day(t0, time.UTC), Token: ceToken(0), QueryID: qid}
		for i := range blk.Rows {
			r.Rows = append(r.Rows, &blk.Rows[i])
		}
		return r
	}
	err := f.Insert(context.Background(), mk("q1"))
	var ce *CHError
	if !errors.As(err, &ce) || ce.Code != 159 {
		t.Fatalf("first INSERT: %v, want code 159", err)
	}
	k := bkey{0, Day(t0, time.UTC), ceToken(0)}
	f.mu.Lock()
	for j := 1; j <= 2; j++ {
		if !f.keeper[j].has[k] {
			t.Errorf("rollup %d holds no record: the push must have committed", j)
		}
	}
	created := 0
	for _, m := range f.logs.mvParts {
		if m.created {
			created++
		}
	}
	f.mu.Unlock()
	if created != 0 {
		t.Errorf("%d created rows in the part_log, want none for the lost ones", created)
	}
	f.logRNG = nil // the retry is not struck
	if err := f.Insert(context.Background(), mk("q2")); err != nil {
		t.Fatalf("retry: %v", err)
	}
	clock.Add(time.Minute)
	f.mu.Lock()
	defer f.mu.Unlock()
	dedup := 0
	for _, m := range f.logs.mvParts {
		if m.qid == "q2" && m.dedup {
			dedup++
		}
	}
	if dedup != 2 {
		t.Errorf("retry: %d 389 rows, want 2", dedup)
	}
	if f.mvFromLogSQL("q2", ceToken(0)) {
		t.Error("the log shows no created part under the token, yet mvFromLogSQL says the pushes are shown")
	}
}

// reuse_failed_row_disk_lost: every row of THIS unit was lost with the disk and no raise followed the loss. Another unit
// of the same cell lost with the disk, or a raise after the loss, do not excuse it; the unit may carry no other rows.
func TestReuseAfterADiskLossIsStrict(t *testing.T) {
	day := 20260102
	k := bkey{0, day, "flows-raw:0:d20260102:g5:u11:s1of1"}
	other := bkey{0, day, "flows-raw:0:d20260102:g5:u12:s1of1"}
	c := cellGen{0, day, 0, 5}
	for _, tc := range []struct {
		name      string
		lostUnit  bool // the rows of k are in diskRaws
		lostOther bool // only the rows of another unit of the cell are
		raise     bool // a raise (generation 6) after the loss
		want      bool
	}{
		{"this unit lost with the disk", true, false, false, true},
		{"another unit of the same cell lost", false, true, false, false},
		{"lost, then a raise", true, false, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFakeR(newVClock(), 1, 1, 1, faultCfg{rollups: 1})
			now := f.clock.Now()
			a, b := identity{0, 22, 100}, identity{0, 23, 101}
			f.truth.raw[k] = []identity{a}
			f.truth.raw[other] = []identity{b}
			if tc.lostUnit {
				f.truth.diskRaws[a] = now
			}
			if tc.lostOther {
				f.truth.diskRaws[b] = now
			}
			if tc.raise {
				f.logs.gens = append(f.logs.gens, genRow{replica: "ch-1-1", gen: 6, usable: now.Add(time.Minute), at: now.Add(time.Minute)})
			}
			f.mu.Lock()
			got := f.diskLostUnit(k, c)
			f.mu.Unlock()
			if got != tc.want {
				t.Errorf("excused %v, want %v", got, tc.want)
			}
		})
	}
	// the unit that carries another row than the lost one fails
	var tr truth
	a, b := identity{0, 22, 100}, identity{0, 23, 101}
	tr.raw = map[bkey][]identity{k: {a, b}}
	tr.diskLostReuse = []diskLostCell{{k, map[identity]bool{a: true}}}
	if got := tr.diskLostReuseOtherRows(); len(got) != 1 {
		t.Errorf("a unit with another row: %v, want one failure", got)
	}
}

// 14 claims one after the other, each waits 8 s for the log (healStored) and ends with its rows resolved as already
// stored: progress, no report. The same waits with nothing resolved: UNSEEN HOLD.
func TestWatchResolvedRowsAreProgress(t *testing.T) {
	for _, resolved := range []bool{true, false} {
		clock := newVClock()
		f := newFake(clock, 1, 1, faultCfg{})
		m := &countMetrics{}
		m.onStored = func() { f.watchProc(1) }
		end := f.watchBegin(1, 0, &stubBlocked{false})
		sleep := f.watchSleep(1, func(context.Context, time.Duration) error { return nil })
		for i := 0; i < 17; i++ {
			for j := 0; j < 1; j++ {
				clock.Add(8 * time.Second)
				_ = sleep(context.Background(), 8*time.Second)
				f.watchTick()
			}
			if resolved {
				m.Rows("already_stored", 1)
			}
		}
		end()
		if got := len(f.watchViolations()) > 0; got == resolved {
			t.Errorf("resolved %v: violation %v: %v", resolved, got, f.watchViolations())
		}
	}
}

// What a process confirmed is what the server answered (answeredAt), not the moment the process got the answer: a lookup
// answered before the disk was lost and processed after it still confirmed a row that was stored then (seed 994).
func TestConfirmCountsFromTheAnswerNotFromTheProcessing(t *testing.T) {
	f := newFakeR(newVClock(), 1, 1, 1, faultCfg{rollups: 1})
	base := f.clock.Now()
	id := identity{1, 7, 100}
	f.truth.diskRaws[id] = base.Add(20 * time.Second)                                                  // the only copy is lost at 20 s
	f.clock.Add(25 * time.Second)                                                                      // the process handles the answer at 25 s
	f.met(1, 20260102, 1, []PartHit{{Offset: 7, Time: 100, InKeeper: true}}, base.Add(10*time.Second)) // answered at 10 s
	f.truth.acked[id] = map[int]time.Time{1: base.Add(30 * time.Second)}
	if !f.diskLossConfirmed(id) {
		t.Error("a lookup answered before the loss and handled after it must still count as a confirmation before it")
	}
	f.truth.confirmed = map[identity]map[int]time.Time{}
	f.met(1, 20260102, 1, []PartHit{{Offset: 7, Time: 100, InKeeper: true}}, base.Add(22*time.Second)) // answered after the loss
	if f.diskLossConfirmed(id) {
		t.Error("a lookup answered after the loss confirms nothing before it")
	}
}

// power_loss_unit_reused_duplicate: all of (1) two tokens of one cell with different unit numbers hold the row, (2) one of
// them had its rows lost with the disk, (3) its reuse was excused by a lost or silent log (not by evidence), (4) the two
// numbers were sent by different processes. Each missing condition leaves the duplicate a failure.
func TestPowerLossUnitReusedDuplicateIsStrict(t *testing.T) {
	day := 20260101
	tok := func(u int) string { return fmt.Sprintf("flows-raw:0:d%d:g0:u%d:s1of1", day, u) }
	for _, tc := range []struct {
		name  string
		mod   func(f *fakeCH)
		want  bool
		unit2 int
	}{
		{"all conditions", func(f *fakeCH) {}, true, 3},
		{"the same processes sent both numbers", func(f *fakeCH) {
			f.truth.sent[bkey{0, day, tok(3)}][6] = false
			f.truth.sent[bkey{0, day, tok(2)}][5] = false
		}, false, 3},
		{"the older process sent both, a new one sent the reused number", func(f *fakeCH) { f.truth.sent[bkey{0, day, tok(2)}][5] = false }, true, 3},
		{"no row of the reused unit lost with the disk", func(f *fakeCH) { delete(f.truth.diskLostTok, bkey{0, day, tok(2)}) }, false, 3},
		{"the reuse was excused by evidence, not by a lost log", func(f *fakeCH) { f.truth.reuseRule[bkey{0, day, tok(2)}] = "" }, false, 3},
		{"the same unit number twice", func(f *fakeCH) {}, false, 2},
		{"the unit lost one of two rows, it still shows the other", func(f *fakeCH) {
			k := bkey{0, day, tok(2)}
			f.truth.diskLostTok = nil
			f.parts = append(f.parts, &fpart{id: 9, shard: 0, day: day, token: tok(2), inKeeper: true, rows: []frow{{0, 31, 102, ""}}})
			f.markDiskLostUnits([]bkey{k})
		}, false, 3},
		{"every part of the unit gone with the disk, marked", func(f *fakeCH) {
			f.truth.diskLostTok = nil
			f.parts = f.parts[1:]
			f.markDiskLostUnits([]bkey{{0, day, tok(2)}})
			f.parts = append([]*fpart{{id: 1, shard: 0, day: day, token: tok(2), inKeeper: true, rows: []frow{{0, 40, 101, ""}}}}, f.parts...)
		}, true, 3},
		{"the reuse was excused by failedRowGone: the log answered", func(f *fakeCH) { f.truth.reuseRule[bkey{0, day, tok(2)}] = failedRowGone }, false, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFakeR(newVClock(), 1, 1, 1, faultCfg{rollups: 1})
			row := frow{0, 40, 101, ""}
			f.parts = []*fpart{
				{id: 1, shard: 0, day: day, token: tok(2), inKeeper: true, rows: []frow{row}},
				{id: 2, shard: 0, day: day, token: tok(tc.unit2), inKeeper: true, rows: []frow{row}},
			}
			if tc.unit2 == 2 {
				f.parts[1].id = 2
			}
			f.truth.diskLostTok = map[bkey]bool{{0, day, tok(2)}: true}
			f.truth.reuseRule = map[bkey]string{{0, day, tok(2)}: "replica_silent_or_just_back"}
			f.truth.sent[bkey{0, day, tok(2)}] = map[int]bool{6: false}
			f.truth.sent[bkey{0, day, tok(tc.unit2)}] = map[int]bool{5: false}
			tc.mod(f)
			if got := f.dupPowerLossUnitReuse(identity{0, 40, 101}); got != tc.want {
				t.Errorf("excused %v, want %v", got, tc.want)
			}
		})
	}
}

// DROP REPLICA (seed 456): a row in an uncommitted part on the dropped replica and in a committed part of the other one is
// not lost: raw and the rollups are unchanged, nothing is listed as gone and no cell counts as having lost rows.
func TestDropReplicaKeepsRowsACommittedPartHolds(t *testing.T) {
	f := newFakeR(newVClock(), 1, 2, 1, faultCfg{rollups: 1})
	tm := int64(1767312000)
	id := identity{0, 5, tm}
	f.parts = []*fpart{
		{id: 1, shard: 0, day: 20260102, token: "A", inKeeper: false, rows: []frow{{0, 5, tm, ""}}, local: "ch-1-1", visibleAt: map[string]time.Time{"ch-1-1": {}}},
		{id: 2, shard: 0, day: 20260102, token: "A", inKeeper: true, rows: []frow{{0, 5, tm, ""}}, local: "ch-1-2", visibleAt: map[string]time.Time{"ch-1-2": {}}},
	}
	f.rollup[0][id] = 1
	f.mu.Lock()
	gone := f.dropReplica("ch-1-1")
	f.mu.Unlock()
	if len(gone) != 0 || f.rollup[0][id] != 1 || len(f.truth.replicaLost) != 0 {
		t.Errorf("gone %v, rollup %d, cells lost %v: want nothing lost", gone, f.rollup[0][id], f.truth.replicaLost)
	}
	if len(f.parts) != 1 || f.parts[0].id != 2 {
		t.Errorf("parts after the drop: %d", len(f.parts))
	}
}

// rollup_short_repair_cut_by_keeper_outage: with every condition it holds; with any one missing the verdict stays SHORT.
func TestRepairCutByKeeperOutageIsStrict(t *testing.T) {
	for _, tc := range []struct {
		name string
		mod  func(f *fakeCH, p *fpart, at func(int) time.Time)
		want bool
	}{
		{"all conditions", func(*fakeCH, *fpart, func(int) time.Time) {}, true},
		{"the row is stored twice", func(f *fakeCH, p *fpart, _ func(int) time.Time) {
			f.parts = append(f.parts, &fpart{id: 2, day: p.day, token: "B", inKeeper: true, rows: p.rows})
		}, false},
		{"the healing process did not end", func(f *fakeCH, _ *fpart, _ func(int) time.Time) { delete(f.truth.ended, 1) }, false},
		{"the re-send returned before the process ended", func(f *fakeCH, _ *fpart, at func(int) time.Time) {
			f.truth.sends[bkey{0, 20260102, "A"}][0].back = at(1)
		}, false},
		{"the token was re-sent afterwards", func(f *fakeCH, _ *fpart, at func(int) time.Time) {
			k := bkey{0, 20260102, "A"}
			f.truth.sends[k] = append(f.truth.sends[k], &sendRec{proc: 2, start: at(30), heal: true})
		}, false},
		{"a successor saw the part while it was young", func(f *fakeCH, p *fpart, at func(int) time.Time) {
			f.truth.meets[p.id] = append(f.truth.meets[p.id], meeting{2, at(5)})
		}, false},
		{"no later process looked at all", func(f *fakeCH, p *fpart, _ func(int) time.Time) { f.truth.meets = nil }, false},
		{"no Keeper outage", func(f *fakeCH, _ *fpart, _ func(int) time.Time) { f.outIv = nil }, false},
		{"the outage is shorter than identical_retry_timeout", func(f *fakeCH, _ *fpart, at func(int) time.Time) {
			f.outIv = []interval{{at(5), at(12 + 6)}}
		}, false},
		{"the outage ends before the part passes the limit", func(f *fakeCH, p *fpart, at func(int) time.Time) {
			p.created = at(19)
		}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFakeR(newVClock(), 1, 1, 1, faultCfg{rollups: 1})
			base := f.clock.Now()
			at := func(min int) time.Time { return base.Add(time.Duration(min) * time.Minute) }
			p := &fpart{id: 1, day: 20260102, token: "A", inKeeper: true, created: base, rows: []frow{{0, 5, 100, ""}}}
			f.parts = []*fpart{p}
			// process 1 sends its heal at minute 2 and ends at minute 4; Keeper is out from minute 3 to 20; process 2 looks at 25
			f.truth.sends = map[bkey][]*sendRec{{0, 20260102, "A"}: {{proc: 1, start: at(2), heal: true}}}
			f.truth.ended[1] = at(4)
			f.outIv = []interval{{at(3), at(20 + 6)}}
			f.truth.meets = map[int][]meeting{1: {{1, at(1)}, {2, at(25)}}}
			tc.mod(f, p, at)
			if got := f.repairCutByOutage(identity{0, 5, 100}, p, bkey{0, 20260102, "A"}); got != tc.want {
				t.Errorf("excused %v, want %v", got, tc.want)
			}
		})
	}
}

// rollup_follows_dup_unit_reused: the rollup of a duplicated row follows raw, nothing more.
func TestDupUnitRollupFollowsRaw(t *testing.T) {
	const tm = int64(1767312000)
	for _, tc := range []struct {
		name            string
		have            int // copies in the rollup; raw holds 2
		failed, rebuilt bool
		want            bool
	}{
		{"2 with raw 2", 2, false, false, true},
		{"0, not counted", 0, false, false, false},
		{"0 after a failed push, not counted", 0, true, false, false},
		{"3 with raw 2", 3, false, false, false},
		{"1 with raw 2, no push failed", 1, false, false, false},
		{"1 with raw 2, push failed, a claim finished and did not count", 1, true, false, false},
		{"rebuilt hour with 1 against raw 2", 1, true, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFakeR(newVClock(), 1, 1, 1, faultCfg{rollups: 1})
			id := identity{0, 5, tm}
			row := []frow{{0, 5, tm, ""}}
			f.parts = []*fpart{
				{id: 1, day: 20260102, token: "A", inKeeper: true, rows: row, created: f.clock.Now()},
				{id: 2, day: 20260102, token: "B", inKeeper: true, rows: row, created: f.clock.Now()},
			}
			f.truth.raw[bkey{0, 20260102, "B"}] = []identity{id}
			f.truth.dupUnitRows = map[identity]bool{id: true}
			f.rollup[0][id] = tc.have
			if tc.failed {
				// the push of B failed; process 1 met the part at once, acknowledged the row and counted nothing
				f.truth.failed[pushKey{1, bkey{0, 20260102, "B"}}] = true
				f.truth.seen[seenKey{2, 1}] = f.clock.Now().Add(time.Second)
				f.truth.acked[id] = map[int]time.Time{1: f.clock.Now().Add(time.Minute)}
			}
			if tc.rebuilt {
				f.truth.rebuiltCopies = map[identity]int{id: 2}
			}
			class, bad := f.rollupVerdict(1, id, f.parts[0], map[int]int{})
			if tc.want && (class != "rollup_follows_dup_unit_reused" || bad != "") {
				t.Errorf("class %q bad %q, want accepted", class, bad)
			}
			if !tc.want && bad == "" {
				t.Errorf("class %q, want a failure", class)
			}
		})
	}
}

// R3 as evidence: a unit that is used again although the claim's lookup showed a higher unit of its cell is a violation,
// whatever happened to the INSERT log; a higher unit that committed after the lookup, or that only a silent server holds,
// was not shown.
func TestReuseOfAHoleRawShowedIsAViolation(t *testing.T) {
	for _, tc := range []struct {
		name               string
		lateCommit, silent bool
		want               bool
	}{
		{"the hole was visible, the log is lost", false, false, true},
		{"the claim's first row is stored, the rest is sent under the hole", false, false, true},
		{"the higher unit committed only after the lookup", true, false, false},
		{"the higher unit is on a silent server only", false, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clock := newVClock()
			f := newFakeR(clock, 1, 2, 2, faultCfg{rollups: 1})
			f.useStates(1, 1000, time.Hour, 0)
			k := bkey{0, 20260101, "tok"}
			f.truth.commit(k, 0, 5, 1) // unit 1 used, its rows are gone; nothing in the INSERT log
			higher := &fpart{id: 9, shard: 0, day: 20260101, token: "u2", gen: 5, unit: 2, inKeeper: true, rows: []frow{{0, 20, 100, ""}}, local: "ch-1-1", visibleAt: map[string]time.Time{"ch-1-1": {}}}
			if !tc.lateCommit {
				f.parts = append(f.parts, higher)
			}
			if tc.silent {
				f.down["ch-1-1"] = clock.Now().Add(time.Hour)
			}
			offs, send := []int64{7}, int64(7)
			if strings.HasPrefix(tc.name, "the claim's first row is stored") {
				offs, send = []int64{7, 8, 9}, 8
			}
			q := LookupQuery{Day: 20260101, Partition: 0, Offsets: offs}
			f.looking(1, q)
			res, err := f.Lookup(context.Background(), q)
			if err != nil {
				t.Fatal(err)
			}
			f.sawUnits(1, q, res)
			if tc.lateCommit {
				f.parts = append(f.parts, higher)
			}
			f.sending(1, InsertRequest{Partition: 0, Day: 20260101, Token: "tok", QueryID: "q", Rows: []*Row{{Partition: 0, Offset: send}}})
			f.noteUse(k, 0, 5, 1, "q")
			if got := len(f.truth.shown) > 0; got != tc.want {
				t.Errorf("violation=%v, want %v (shown %v, rules %v)", got, tc.want, f.truth.shown, f.truth.rules)
			}
		})
	}
}

// The hour rebuild and a repair of the same rows, without luck: a rollup push fails after raw committed. A rebuild BEFORE
// the heal re-sends (the offsets are committed, the 60 minutes are not over) makes the re-send count the rows twice, and
// the check must report it. A rebuild AFTER the re-send, as the 60 minutes make it, leaves the rollup right.
func TestRebuildBeforeTheRepairIsReported(t *testing.T) {
	for _, early := range []bool{true, false} {
		clock := newVClock()
		f := newFake(clock, 1, 1, faultCfg{rollups: 1, pMVFail: 1})
		blk := testBlock(0, 1, 0, 3, t0)
		send := func(qid string) error {
			r := InsertRequest{Unit: 1, Day: Day(t0, time.UTC), Token: ceToken(0), QueryID: qid}
			for i := range blk.Rows {
				r.Rows = append(r.Rows, &blk.Rows[i])
			}
			return f.Insert(context.Background(), r)
		}
		if err := send("q1"); err == nil {
			t.Fatal("the rollup push did not fail")
		}
		f.cfg.pMVFail = 0
		for k := range f.mvFail {
			f.mvFail[k] = 0 // the pushes of the token fail no more
		}
		row := blk.Rows[0]
		hour := row.Time / 3600
		if early {
			f.rebuildHour(hour)
		}
		if err := send("q2"); err != nil { // the heal's identical re-send
			t.Fatal(err)
		}
		if !early {
			f.rebuildHour(hour)
		}
		f.mu.Lock()
		id := identity{row.Partition, row.Offset, row.Time}
		class, bad := f.rollupVerdict(1, id, f.parts[0], map[int]int{})
		landed := len(f.truth.pushAfterRebuild)
		f.mu.Unlock()
		if early && (bad == "" || landed != 1) {
			t.Errorf("rebuild before the repair: class %q bad %q, pushes after it in %d hours: want a failure", class, bad, landed)
		}
		if !early && (bad != "" || class != "" || landed != 0) {
			t.Errorf("rebuild after the repair: class %q bad %q, %d: want right", class, bad, landed)
		}
	}
}

// R5 as evidence: a process that takes a unit at or below one it got OK for is in violation, whatever the log says and
// whatever became of the rows; a new process, or one that never got the OK, is judged by the log.
func TestReuseBelowOwnOKIsAViolation(t *testing.T) {
	for _, tc := range []struct {
		name string
		proc int
		err  error
		unit uint32
		want bool
		late uint32 // a late OK of this older or newer generation after it (0: none)
	}{
		{"own OK for u2, u1 taken", 1, nil, 1, true, 0},
		{"own OK for u2, u2 taken again with other rows", 1, nil, 2, true, 0},
		{"a new process", 2, nil, 1, false, 0},
		{"the outcome was unknown", 1, context.DeadlineExceeded, 1, false, 0},
		{"a late OK of an older generation forgets nothing", 1, nil, 1, true, 4},
		{"an OK of a newer generation starts anew", 1, nil, 1, false, 6},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clock := newVClock()
			f := newFakeR(clock, 1, 1, 2, faultCfg{rollups: 1})
			f.useStates(1, 1000, time.Hour, 0)
			f.truth.commit(bkey{0, 20260101, "t1"}, 0, 5, 1)
			f.truth.commit(bkey{0, 20260101, "t2"}, 0, 5, 2) // both units used, rows and log lost
			f.outcome(1, InsertRequest{Partition: 0, Day: 20260101, Token: "t2", Gen: 5, Unit: 2, Rows: []*Row{{Partition: 0, Offset: 3}}}, tc.err)
			if tc.late > 0 {
				f.outcome(1, InsertRequest{Partition: 0, Day: 20260101, Token: "old", Gen: tc.late, Unit: 1, Rows: []*Row{{Partition: 0, Offset: 1}}}, nil)
			}
			clock.Add(time.Minute)
			q := LookupQuery{Day: 20260101, Partition: 0, Offsets: []int64{7}}
			f.looking(tc.proc, q)
			k := bkey{0, 20260101, fmt.Sprintf("t%d", tc.unit)}
			f.sending(tc.proc, InsertRequest{Partition: 0, Day: 20260101, Token: k.token, Gen: 5, Unit: tc.unit, QueryID: "q", Rows: []*Row{{Partition: 0, Offset: 7}}})
			f.noteUse(k, 0, 5, tc.unit, "q")
			if got := len(f.truth.shown) > 0; got != tc.want {
				t.Errorf("violation=%v, want %v (shown %v, rules %v)", got, tc.want, f.truth.shown, f.truth.rules)
			}
		})
	}
}

// holeLoop: the two situations of "a number is never used again", the same in the intact sink and every variant (own
// random source). The operator deletes one committed unit of a cell, rows of the rollups too, and the INSERT log is lost
// on every replica. Either the cell's newest top unit goes while Connect keeps running (the process that wrote it must
// still hold: R5), or a unit below the top goes and every process is restarted (only the hole in raw is left: R3).
func (s *statesSim) holeLoop() {
	defer s.loops.Done()
	r := rand.New(rand.NewSource(s.st.seed*9176 + 7))
	for s.nap(2*time.Minute + time.Duration(r.Int63n(int64(20*time.Minute)))) {
		if s.draining.Load() {
			return // the last event is over: an operator delete every half hour (each one restarts every process and waits out a raise) never lets the drain finish (seed 78)
		}
		top := r.Intn(2) == 0
		pick := r.Intn(1 << 20)
		select {
		case s.ops <- struct{}{}:
		default:
			continue // an operator action runs
		}
		s.deleteUnit(top, pick)
		<-s.ops
	}
}

func (s *statesSim) deleteUnit(top bool, pick int) {
	committed := map[int32]int64{}
	s.mu.Lock()
	for p, kp := range s.kparts {
		committed[int32(p)] = kp.committed
	}
	s.mu.Unlock()
	f := s.fake
	f.mu.Lock()
	g := f.maxGen()
	high := map[cellGen]uint32{}
	open := map[cellGen]map[uint32]bool{} // units with a row whose offset is not committed yet: left alone
	newest := map[cellGen]time.Time{}
	var order []cellGen
	for _, p := range f.parts {
		if !p.inKeeper || p.unit == 0 || len(p.rows) == 0 || p.gen != g {
			continue
		}
		c := cellGen{p.rows[0].p, p.day, p.shard, p.gen}
		if high[c] == 0 {
			order = append(order, c)
			open[c] = map[uint32]bool{}
		}
		if p.unit >= high[c] {
			high[c], newest[c] = p.unit, p.created
		}
		for _, x := range p.rows {
			if x.o >= committed[x.p] {
				open[c][p.unit] = true
			}
		}
	}
	var cell cellGen
	var unit uint32
	if top {
		var at time.Time
		for _, c := range order {
			if !open[c][high[c]] && newest[c].After(at) {
				cell, unit, at = c, high[c], newest[c]
			}
		}
	} else {
		var ok []cellGen
		for _, c := range order {
			if high[c] > 1 && !open[c][high[c]-1] {
				ok = append(ok, c)
			}
		}
		if len(ok) > 0 {
			cell = ok[pick%len(ok)]
			unit = high[cell] - 1
		}
	}
	if unit == 0 {
		f.mu.Unlock()
		return
	}
	gone := f.deleteWhere(true, func(p *fpart, _ frow) bool {
		return p.inKeeper && p.unit == unit && len(p.rows) > 0 && cellGen{p.rows[0].p, p.day, p.shard, p.gen} == cell
	})
	f.note("HOLE: unit %d of %+v deleted (top: %v), %d rows, and the INSERT log is lost", unit, cell, top, len(gone))
	f.mu.Unlock()
	if len(gone) == 0 {
		return
	}
	for _, rep := range f.allReplicas() {
		f.loseLogs(rep, time.Time{}, time.Now().Add(time.Hour))
	}
	s.replay(gone, false)
	if top {
		s.reach.add("hole_top_unit_deleted", 1)
		return
	}
	s.reach.add("hole_middle_unit_deleted", 1)
	for i := range s.slots {
		s.mu.Lock()
		on := s.live[i]
		s.mu.Unlock()
		if on {
			s.end(i, false)
		}
	}
	s.server.Wait()
	s.mu.Lock()
	for p := range s.kparts {
		s.kparts[p].owner = -1
	}
	s.mu.Unlock()
	for i := range s.slots {
		s.start(i)
	}
	for p := range s.kparts {
		s.handoff(int32(p), -1)
	}
}

// lateSender: a sender still at its identical re-send while its partition is already another process's, in the seeds
// with the hour rebuild, the same in the intact sink and every variant (own random source). This INSERT's raw part
// commits and its pushes die; its sender's further attempts are refused for a while, within identical_retry_timeout; the
// query_log rows of that moment are lost and its partition moves on. The other process usually heals the rows (the
// fake's part origins do not come from the logs): TestHourRebuildBeforeTheLateSender has the case where it cannot.
func (s *statesSim) lateSender(p *proc, req InsertRequest) bool {
	if !s.st.rebuild || req.Unit == 0 || p.killed.Load() {
		return false
	}
	slot := s.slotOf(p.w.id)
	s.mu.Lock()
	if s.lateRNG == nil {
		s.lateRNG = rand.New(rand.NewSource(s.st.seed*8647 + 13))
	}
	wait := 5*time.Minute + time.Duration(s.lateRNG.Int63n(int64(4*time.Minute+30*time.Second)))
	// a rebuild can only come in between for rows of an hour that ends before the sender's last attempt
	ends := time.Unix((req.Rows[0].Time/3600+1)*3600, 0)
	if s.lateTok == nil {
		s.lateTok = map[string]bool{}
	}
	hit := !s.lateTok[req.Token] && time.Until(ends) < wait-2*time.Minute && s.lateRNG.Float64() < 0.5
	if hit {
		s.lateTok[req.Token] = true // once: the sender's later attempts push as usual
	}
	s.mu.Unlock()
	if !hit || slot < 0 {
		return false
	}
	p.mu.Lock()
	p.refused = time.Now().Add(wait)
	p.mu.Unlock()
	s.reach.add("late_sender", 1)
	s.note("LATE SENDER W%d p%d tok=%s refused for %v", p.w.id, req.Partition, req.Token, wait.Round(time.Second))
	return true
}

// lateLanded: the dropped INSERT's raw part is there; its query_log rows are lost and its partition moves on.
func (s *statesSim) lateLanded(p *proc, part int32, sent time.Time) {
	for _, rep := range s.fake.allReplicas() {
		s.fake.loseLogs(rep, sent, time.Now().Add(time.Second))
	}
	if slot := s.slotOf(p.w.id); slot >= 0 {
		s.handoff(part, slot)
	}
}

// raiseBehindDrop: what "never heal an older generation" is about, the same in the intact sink and every variant (own
// random source). An INSERT's raw part commits and its pushes die; Connect is stopped before a retry gets through; the
// operator rebuilds the rollups from raw and raises the generation (runbook); Connect starts again at once and reads the
// rows again, while their part is young. Healing it would push rows the rebuild has counted.
func (s *statesSim) raiseBehindDrop() {
	defer s.loops.Done()
	r := rand.New(rand.NewSource(s.st.seed*5443 + 11))
	for s.nap(5*time.Minute + time.Duration(r.Int63n(int64(40*time.Minute)))) {
		slot := r.Intn(s.st.procs)
		select {
		case s.ops <- struct{}{}:
		default:
			continue // an operator action runs
		}
		s.raiseBehind(slot)
		<-s.ops
	}
}

func (s *statesSim) raiseBehind(slot int) {
	s.mu.Lock()
	p, on := s.slots[slot], s.live[slot]
	s.mu.Unlock()
	if !on {
		return
	}
	told := make(chan struct{})
	p.mu.Lock()
	p.dropNext = told
	p.mu.Unlock()
	select {
	case <-told:
	case <-time.After(time.Minute):
		p.mu.Lock()
		armed := p.dropNext != nil
		p.dropNext = nil
		p.mu.Unlock()
		if armed {
			return // it sent nothing
		}
		<-told
	}
	for i := range s.slots {
		s.mu.Lock()
		on := s.live[i]
		s.mu.Unlock()
		if on {
			s.end(i, true)
		}
	}
	s.server.Wait()
	s.mu.Lock()
	for part := range s.kparts {
		s.kparts[part].owner = -1
	}
	s.mu.Unlock()
	// The runbook's script makes the generation usable 15 minutes after the raise, which covers an INSERT still on its
	// way; 0 is for tests only. One minute after the old processes' last INSERT ended covers that here: the fake's part
	// shows on the other replicas within its activation (5 s) and fetch lag (about 30 s).
	time.Sleep(time.Minute)
	s.fake.rebuildRollups()
	s.raiseGen(0, time.Second)
	s.reach.add("raise_behind_dropped_pushes", 1)
	for i := range s.slots {
		s.start(i)
	}
	for part := range s.kparts {
		s.handoff(int32(part), -1)
	}
}

// ghostTwin: the state "counted as not stored at once" is about, from a real sequence: an INSERT's first attempt left its
// part on one replica only (cut off before the Keeper commit), the identical re-send committed on the other. The sender
// dies before it commits the offsets, and the replica with the committed part is silent for a moment, so that the next
// claim's first answer shows only the unlisted part. Own random source.
func (s *statesSim) ghostTwin(p *proc, req InsertRequest) bool {
	f := s.fake
	f.mu.Lock()
	var committed string
	ghost := false
	for _, q := range f.parts {
		if q.token != req.Token || q.visibleAt == nil {
			continue
		}
		if q.inKeeper {
			committed = q.local
		} else if q.discardAt.After(f.clock.Now()) {
			ghost = true
		}
	}
	f.mu.Unlock()
	slot := s.slotOf(p.w.id)
	if !ghost || committed == "" || slot < 0 || p.killed.Load() {
		return false
	}
	s.mu.Lock()
	if s.ghostRNG == nil {
		s.ghostRNG = rand.New(rand.NewSource(s.st.seed*6067 + 1))
	}
	silent := 3*time.Second + time.Duration(s.ghostRNG.Int63n(int64(30*time.Second)))
	s.mu.Unlock()
	select {
	case s.ops <- struct{}{}:
	default:
		return false // an operator action runs
	}
	f.mu.Lock()
	if f.down == nil {
		f.down = map[string]time.Time{}
	}
	f.down[committed] = f.clock.Now().Add(silent)
	f.mu.Unlock()
	s.reach.add("ghost_twin_sender_dies", 1)
	p.killed.Store(true)
	p.die()
	s.loops.Add(1)
	go func() {
		defer s.loops.Done()
		defer func() { <-s.ops }()
		s.mu.Lock()
		id := s.slots[slot].w.id
		var mine []int32
		for part, kp := range s.kparts {
			if kp.owner == id {
				mine = append(mine, int32(part))
			}
		}
		s.mu.Unlock()
		s.end(slot, true)
		for _, part := range mine {
			s.handoff(part, slot)
		}
		time.Sleep(time.Second)
		s.start(slot)
	}()
	return true
}

// ackedRows takes back the excuse of a row that is gone from raw (s.gone) when a block that was read after the delete is
// acknowledged. A block read before the operator's delete says nothing about the row after it. Caller holds s.mu.
func (s *statesSim) ackedRows(rows []Row, readAt time.Time, readOrd int64) {
	for _, r := range rows {
		id := identity{r.Partition, r.Offset, r.Time}
		if !s.gone[id] {
			continue
		}
		if provenBefore(readAt, int(readOrd), s.goneAt[id], int(s.goneOrd[id])) {
			s.note("ACK p%d row %d of a block read %s, before the delete at %s: the excuse stays", id.p, id.o,
				readAt.Format("15:04:05.000"), s.goneAt[id].Format("15:04:05.000"))
			continue
		}
		delete(s.gone, id)
	}
}

// The excuse of a deleted row stays when a block read before the delete is acknowledged after it, and ends when a block
// read after it is: the row is then missing from raw although it was delivered again, a LOSS.
func TestAckOfABlockReadBeforeTheDeleteKeepsTheExcuse(t *testing.T) {
	// read at, relative to the delete; with one instant the event numbers decide (the delete is number 2)
	for _, tc := range []struct {
		read  time.Duration
		ord   int64
		after bool // the read is not known to be older than the delete
	}{{-time.Second, 0, false}, {time.Second, 0, true}, {0, 1, false}, {0, 3, true}, {0, 0, true}} {
		clock := newVClock()
		row := Row{Partition: 0, Offset: 0, Time: 100}
		id := identity{0, 0, 100}
		h := &harness{sc: scenario{partitions: 1, rows: 1, shards: 1}, clock: clock, failed: map[identity]bool{}, badSet: map[identity]bool{},
			decSet: map[identity]bool{}, dead: map[int]bool{}, kparts: []*kpart{{rows: []Row{row}, end: 1, committed: 1}},
			fake: newFake(clock, 1, 1, faultCfg{}), gone: map[identity]bool{id: true}}
		s := &statesSim{harness: h, goneAt: map[identity]time.Time{id: clock.Now()}, goneOrd: map[identity]int64{id: 2}}
		s.ackedRows([]Row{row}, clock.Now().Add(tc.read), tc.ord)
		loss := slices.ContainsFunc(h.check(), func(v string) bool { return strings.HasPrefix(v, "LOSS ") })
		if loss != tc.after {
			t.Errorf("read %s from the delete (event %d): LOSS reported %v, want %v", tc.read, tc.ord, loss, tc.after)
		}
	}
}
