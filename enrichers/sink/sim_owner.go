package sink

import (
	"context"
	"fmt"
	"slices"
	"sync/atomic"
	"time"
)

// The owner check in the simulator (owner_check.go): the query, and the rule that an INSERT is not sent again once raw
// shows its unit with another writer's rows.

// SimUnitLost counts the owner checks that showed a committed part with other rows: a sweep must reach it.
var SimUnitLost atomic.Int64

type unitAsk struct {
	proc, day, shard int
	partition        int32
	gen, unit        uint32
}

type unitAnswer struct {
	at       time.Time
	answered []string
}

func (f *fakeCH) UnitRows(ctx context.Context, q UnitQuery) ([]UnitHolder, []string, error) {
	return f.unitRowsBy(-1, ctx, q)
}

// unitRowsBy: UnitRows as process proc asks it. Not tick: it draws from the sources of the scenario, and a new query
// must not move the draws of the fixed seeds.
func (f *fakeCH) unitRowsBy(proc int, ctx context.Context, q UnitQuery) ([]UnitHolder, []string, error) {
	f.clock.Add(time.Millisecond)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.unitCalls++
	if f.unitHook != nil {
		if err := f.unitHook(q); err != nil {
			return nil, nil, err
		}
	}
	if f.unreachable(-1) || f.cfg.pLookupErr > 0 && f.unitRNG.Float64() < f.cfg.pLookupErr {
		return nil, nil, errConn
	}
	lost, lostParts := "", 0 // this replica goes away part way, as for a lookup (loseReplica)
	if f.states != nil && f.unitRNG.Float64() < f.states.pPartial {
		all := f.allReplicas()
		lost, lostParts = all[f.unitRNG.Intn(len(all))], f.unitRNG.Intn(2)
	}
	f.sweep()
	now := f.clock.Now()
	want := map[int64]bool{}
	for _, o := range q.Offsets {
		want[o] = true
	}
	var out []UnitHolder
	var answered []string
	other := false
	for _, r := range f.allReplicas() {
		if f.isDown(r) || f.lookupSkip[r] {
			continue
		}
		if r != lost {
			answered = append(answered, r)
		}
		read := 0
		for _, p := range f.parts {
			if p.day != q.Day || p.gen != q.Gen || p.unit != q.Unit || !p.visibleOn(r, now) {
				continue
			}
			have, asked := map[int64]bool{}, 0
			for _, row := range p.rows {
				if row.p == q.Partition && !have[row.o] {
					have[row.o] = true
					if want[row.o] {
						asked++
					}
				}
			}
			if len(have) == 0 {
				continue
			}
			if read++; r == lost && read > lostParts {
				break
			}
			out = append(out, UnitHolder{Part: f.partName(p), Replica: r, Rows: len(have), Asked: asked})
			other = other || p.shard == q.Shard && p.inKeeper && (asked != len(have) || asked != len(want))
		}
	}
	if other {
		SimUnitLost.Add(1)
	}
	if f.unitAsked == nil {
		f.unitAsked = map[unitAsk]unitAnswer{}
	}
	f.unitAsked[unitAsk{proc, q.Day, q.Shard, q.Partition, q.Gen, q.Unit}] = unitAnswer{now, answered}
	return out, answered, nil
}

// checkOwner: process proc sends req again after its attempt last failed. That is a violation if raw had a committed
// part under the token with other rows all the time since last came back, on a replica that was up and that did not miss
// in the answer the process got. The ledger excuses what such an INSERT does to a rollup (the race class: an INSERT of
// another writer under the token), so the send itself is judged. Two INSERTs in flight at once are not it: the part is
// then younger than last's end. Caller holds f.mu.
func (f *fakeCH) checkOwner(proc int, req InsertRequest, last *sendRec) {
	if req.Unit == 0 || last.back.IsZero() {
		return
	}
	k := bkey{req.Shard, req.Day, req.Token}
	mine := idsOf(req.Rows)
	same := func(ids []identity) bool { // the offsets, as the sink compares them
		return len(ids) == len(mine) && !slices.ContainsFunc(ids, func(a identity) bool {
			return !slices.ContainsFunc(mine, func(b identity) bool { return a.p == b.p && a.o == b.o })
		})
	}
	ans, asked := f.unitAsked[unitAsk{proc, req.Day, req.Shard, req.Partition, req.Gen, req.Unit}]
	asked = asked && !ans.at.Before(last.back)
	for _, p := range f.parts {
		if !p.inKeeper || p.shard != k.shard || p.day != k.day || p.token != k.token || len(p.rows) == 0 {
			continue
		}
		var ids []identity
		for _, r := range p.rows {
			ids = append(ids, identity{r.p, r.o, r.t})
		}
		if same(ids) || same(f.truth.raw[k]) { // the second: the operator deleted some of them since
			continue
		}
		for _, r := range f.reps[p.shard] {
			at, on := p.visibleAt[r]
			if !on || at.After(last.back) || f.down[r].After(last.back) || f.dropped[r] || f.lookupSkip[r] || asked && !contains(ans.answered, r) {
				continue
			}
			f.truth.resentLost = append(f.truth.resentLost, fmt.Sprintf("OWNER: process %d sent %s again with %d rows although raw held the unit with %d other rows on %s for %s",
				proc, k.token, len(mine), len(ids), r, f.clock.Now().Sub(at).Round(time.Millisecond)))
			return
		}
	}
}
