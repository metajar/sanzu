package sink

import (
	"context"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"
)

// asServer: the fake's logs and Keeper records as the server behind HTTPBackend shows them now.
func (f *fakeCH) asServer(day int, hosts []string, merged bool) *partLogCH {
	now := f.clock.Now()
	name := func(seq int) string { return fmt.Sprintf("20261210_%d_%d_0", seq, seq) }
	readable := func(r string, flushed time.Time) bool { return !flushed.After(now) && !f.isDown(r) }
	s := &partLogCH{zkPath: "/z", hosts: hosts, rollups: []string{"rollup1"}, youngAge: map[string]int64{}, eventAge: map[string]int64{}, noToken: map[string]bool{},
		tokenOf: map[string]string{}, tokenQ: map[string][]tokenQ{}}
	for _, l := range f.logs.parts {
		if !l.created || !readable(l.replica, l.flushed) { // of every shard: the query has to filter the hosts
			continue
		}
		e := ev(l.replica, name(l.part.seq), "NewPart", l.qid, l.rows)
		e["at"] = l.at.Unix()
		s.events = append(s.events, e)
		s.eventAge[name(l.part.seq)] = int64(now.Sub(l.at) / time.Second)
		s.noToken[l.qid] = true
		s.tokenOf[l.qid] = l.part.token
	}
	for _, q := range f.logs.queries {
		if readable(q.replica, q.flushed) {
			delete(s.noToken, q.qid)
			for _, p := range f.parts {
				if ct, _ := parseClaimToken(p.token); ct == q.ct {
					s.tokenQ[p.token] = append(s.tokenQ[p.token], tokenQ{q.qid, "QueryFinish"})
				}
			}
		}
	}
	for _, m := range f.logs.mvParts {
		if readable(m.replica, m.flushed) {
			s.pushes = append(s.pushes, viewPush{m.qid, fmt.Sprintf("rollup%d", m.table), map[bool]int{true: 0, false: 389}[m.created]})
		}
	}
	for _, k := range f.keeper[0].order {
		if k.shard != f.shardOf(hosts) {
			continue // another Keeper path
		}
		age := int64(now.Sub(f.keeper[0].at[k]) / time.Second)
		s.n++
		s.oldest = max(s.oldest, age)
		s.youngAge[name(f.recPart[k])] = age
	}
	if merged { // one merge over all the parts
		var from []string
		for _, p := range f.parts {
			from = append(from, name(p.seq))
		}
		e := ev(hosts[0], "20261210_1_99_1", "MergeParts", "", 99, from...)
		e["at"] = now.Unix()
		s.events = append(s.events, e)
	}
	return s
}

// The fake's PartOrigins and the real one say the same about the same log rows. The parts: p1 is 25 min old, p2..p4 are
// young.
func TestFakeOriginsAreTheRealOnes(t *testing.T) {
	const a, b = "ch-1-1", "ch-1-2"
	qid := func(n int) string { return qidOf("aa", n, fmt.Sprint(n)) }
	dropEvent := func(f *fakeCH, n int) {
		f.logs.parts = slices.DeleteFunc(f.logs.parts, func(l partRow) bool { return l.qid == qid(n) })
	}
	dropQuery := func(f *fakeCH, n int) {
		f.logs.queries = slices.DeleteFunc(f.logs.queries, func(q queryRow) bool { return q.qid == qid(n) })
	}
	partName := regexp.MustCompile(`20261210_(\d+)_\d+_0`)
	for _, c := range []struct {
		name            string
		setup           func(f *fakeCH, now time.Time)
		seen            time.Duration // since the sink first saw the parts
		merged          bool
		twoShards       bool // a second shard has parts of the same names, of other INSERTs
		out, unlogged   int
		why, unloggedBy string
	}{
		{name: "whole logs", out: 3}, // the old one is skipped: provably old
		{name: "whole logs, seen long ago", seen: 20 * time.Minute, out: 4},
		{name: "part event lost", setup: func(f *fakeCH, _ time.Time) { dropEvent(f, 2) }, out: 2, unlogged: 1, unloggedBy: "young-overlap"},
		{name: "part event of the old part lost", setup: func(f *fakeCH, _ time.Time) { dropEvent(f, 1) }, out: 3},
		{name: "part event lost, Keeper's records too", setup: func(f *fakeCH, _ time.Time) {
			dropEvent(f, 2)
			f.keeper[0].drop(0, func(i int, _ time.Time) bool { return i == 0 })
		}, out: 2, unlogged: 2, unloggedBy: "keeper not covering: Keeper's oldest"},
		{name: "part event lost, no record left", setup: func(f *fakeCH, _ time.Time) {
			dropEvent(f, 2)
			f.keeper[0].drop(0, func(int, time.Time) bool { return true })
		}, out: 2, unlogged: 2, unloggedBy: "holds no deduplication records"},
		{name: "query row lost, its rollup part logged", setup: func(f *fakeCH, _ time.Time) { dropQuery(f, 3) }, out: 3},
		{name: "query row and rollup part lost", setup: func(f *fakeCH, _ time.Time) {
			dropQuery(f, 3)
			f.logs.mvParts = slices.DeleteFunc(f.logs.mvParts, func(m mvRow) bool { return m.qid == qid(3) })
		}, out: 2, why: "leaf without token: INSERT " + qid(3)},
		{name: "rollup part lost", setup: func(f *fakeCH, _ time.Time) {
			f.logs.mvParts = slices.DeleteFunc(f.logs.mvParts, func(m mvRow) bool { return m.qid == qid(3) })
		}, out: 3},
		{name: "the replica of the events is silent", setup: func(f *fakeCH, now time.Time) { f.down[a] = now.Add(time.Hour) }, unlogged: 3, unloggedBy: "young-overlap"},
		{name: "not flushed yet", setup: func(f *fakeCH, now time.Time) {
			for i := range f.logs.parts {
				if f.logs.parts[i].qid == qid(4) {
					f.logs.parts[i].flushed = now.Add(time.Second)
				}
			}
		}, out: 2, unlogged: 1, unloggedBy: "young-overlap"},
		{name: "query row not flushed yet", setup: func(f *fakeCH, now time.Time) {
			for i := range f.logs.queries {
				if f.logs.queries[i].qid == qid(4) {
					f.logs.queries[i].flushed = now.Add(time.Second)
				}
			}
			for i := range f.logs.mvParts {
				if f.logs.mvParts[i].qid == qid(4) {
					f.logs.mvParts[i].flushed = now.Add(time.Second)
				}
			}
		}, out: 2, why: "leaf without token: INSERT " + qid(4)},
		{name: "part event lost, the other shard logged a part of the same name", twoShards: true, setup: func(f *fakeCH, _ time.Time) { dropEvent(f, 2) },
			out: 2, unlogged: 1, unloggedBy: "young-overlap"},
		{name: "a merged part, one source without event", merged: true, setup: func(f *fakeCH, _ time.Time) { dropEvent(f, 2) }, out: 2, unlogged: 1, unloggedBy: "young-overlap"},
	} {
		t.Run(c.name, func(t *testing.T) {
			clock := newVClock()
			shards := 1
			if c.twoShards {
				shards = 2
			}
			f := newFakeR(clock, 1, shards, 2, faultCfg{rollups: 1})
			f.useStates(1, 1000, time.Hour, 0)
			for n := 1; n <= 4; n++ {
				for shard := range shards {
					f.script = func(InsertRequest) *scripted { return &scripted{replica: fmt.Sprintf("ch-%d-1", shard+1)} }
					from := int64(10*n + 100*shard)
					blk := testBlock(0, 1, from, from+4, t0)
					r := InsertRequest{Partition: 0, Shard: shard, Unit: uint32(n), Day: Day(t0, time.UTC), Token: UnitToken("flows-raw", 0, Day(t0, time.UTC), 0, n-1, shard, shards), QueryID: qid(n + 10*shard)}
					for i := range blk.Rows {
						r.Rows = append(r.Rows, &blk.Rows[i])
					}
					if err := f.Insert(context.Background(), r); err != nil {
						t.Fatal(err)
					}
				}
				clock.Add(map[bool]time.Duration{true: 24 * time.Minute, false: 20 * time.Second}[n == 1])
			}
			f.mergedNames = c.merged
			if c.setup != nil {
				c.setup(f, clock.Now())
			}
			hosts := []string{a, b}
			real := f.asServer(Day(t0, time.UTC), hosts, c.merged)
			real.since = c.seen
			var mine, theirs []string
			for n := 1; n <= 4; n++ {
				mine, theirs = append(mine, fmt.Sprintf("p%d", n)), append(theirs, fmt.Sprintf("20261210_%d_%d_0", n, n))
			}
			if c.merged {
				theirs = []string{"20261210_1_99_1"}
			}
			got, why, err := f.PartOrigins(context.Background(), Day(t0, time.UTC), mine, hosts, c.seen)
			if err != nil {
				t.Fatal(err)
			}
			want, wantWhy := real.ask(t, theirs)
			for i := range want {
				want[i].Part = partName.ReplaceAllString(want[i].Part, "p$1")
			}
			wantWhy = partName.ReplaceAllString(wantWhy, "p$1")
			byPart := func(x, y PartOrigin) int { return strings.Compare(x.Part, y.Part) }
			slices.SortFunc(got, byPart)
			slices.SortFunc(want, byPart)
			if fmt.Sprintf("%+v", got) != fmt.Sprintf("%+v", want) || why != wantWhy {
				t.Errorf("fake %+v %q\nreal %+v %q", got, why, want, wantWhy)
			}
			n := 0
			for _, o := range got {
				if o.Unlogged != "" {
					n++
					if !strings.Contains(o.Unlogged, c.unloggedBy) {
						t.Errorf("unlogged by %q, want %q", o.Unlogged, c.unloggedBy)
					}
				}
			}
			if n != c.unlogged || len(got)-n != c.out || (why == "") != (c.why == "") || !strings.Contains(why, c.why) {
				t.Errorf("%d known, %d unlogged, %q; want %d, %d, %q", len(got)-n, n, why, c.out, c.unlogged, c.why)
			}
		})
	}
}
