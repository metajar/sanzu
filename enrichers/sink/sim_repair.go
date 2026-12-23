package sink

import (
	"fmt"
	"time"
)

// The documented limit rollup_short_repair_cut_by_keeper_outage (seeds 57 through the adapter and 241): a repair that was
// cut off and could not be taken up again because Keeper was away until the part was too old.

// repairIRT is the identical_retry_timeout of the simulated sinks.
const repairIRT = 10 * time.Minute

// sendRec: one INSERT of a process under a token. heal: a committed raw part held the token when it was sent.
type sendRec struct {
	proc        int
	start, back time.Time // back zero: it never returned
	heal        bool
	backOrd     int // the event number of back (truth.order)
	failed      bool
	qid         string
	// from: the sink's line before it: lineHeal, lineClaim ("": none). retry: not the first INSERT since that line, and
	// the one before it failed: the identical retry of an INSERT with an unknown outcome.
	from  string
	retry bool
}

// meeting: a detail query showed process proc rows of a part.
type meeting struct {
	proc int
	at   time.Time
}

// sendStarts records an INSERT that is about to run. Caller holds f.mu.
func (f *fakeCH) sendStarts(proc int, req InsertRequest) {
	k := bkey{req.Shard, req.Day, req.Token}
	heal := false
	for _, p := range f.parts {
		heal = heal || p.inKeeper && p.shard == k.shard && p.day == k.day && p.token == k.token
	}
	if f.truth.sends == nil {
		f.truth.sends = map[bkey][]*sendRec{}
	}
	rec := &sendRec{proc: proc, start: f.clock.Now(), heal: heal, qid: req.QueryID}
	if l := f.sendLines[sendLineKey{proc, req.Token}]; l != nil {
		rec.from, rec.retry = l.from, l.last != nil && l.last.failed
		if rec.retry {
			f.checkOwner(proc, req, l.last)
		}
		l.last = rec
	}
	f.truth.sends[k] = append(f.truth.sends[k], rec)
}

// sendReturns closes the oldest open INSERT of proc under the token. Caller holds f.mu.
func (f *fakeCH) sendReturns(proc int, k bkey, err error) {
	for _, s := range f.truth.sends[k] {
		if s.proc == proc && s.back.IsZero() {
			s.back, s.failed = f.clock.Now(), err != nil
			f.truth.order++
			s.backOrd = f.truth.order
			return
		}
	}
}

// repairCutByOutage holds only if ALL of these are true for the part p, whose rollup push failed (checked by the caller):
//  1. its raw rows are stored exactly once;
//  2. a process started the identical re-send (heal) and ended before that re-send returned, and nobody re-sent the token
//     afterwards;
//  3. the first look at the part by a later process came when the part was older than identical_retry_timeout;
//  4. a Keeper outage longer than identical_retry_timeout lies between the two, and covers the moment the part passed
//     that age.
//
// A successor that saw the part while it was young is never excused. Caller holds f.mu.
func (f *fakeCH) repairCutByOutage(id identity, p *fpart, own bkey) bool {
	copies := 0
	for _, q := range f.parts {
		if !q.inKeeper {
			continue
		}
		for _, r := range q.rows {
			if r.p == id.p && r.o == id.o && r.t == id.t {
				copies++
			}
		}
	}
	if copies != 1 { // (1)
		return false
	}
	sends := f.truth.sends[own]
	limit := p.created.Add(repairIRT)
	for i, h := range sends {
		ended, gone := f.truth.ended[h.proc]
		// the INSERT of a process that ended comes back at or after the end; in one instant the event numbers say which
		if !h.heal || !gone || !h.back.IsZero() && (!h.failed || provenBefore(h.back, h.backOrd, ended, f.truth.endedOrd[h.proc]) ||
			h.back.Equal(ended) && (h.backOrd == 0 || f.truth.endedOrd[h.proc] == 0)) { // (2)
			continue
		}
		resent := false
		for j, o := range sends {
			resent = resent || j != i && !o.start.Before(h.start)
		}
		if resent {
			continue
		}
		var later time.Time // the first look at the part after the process ended
		for _, m := range f.truth.meets[p.id] {
			if !m.at.Before(ended) && (later.IsZero() || m.at.Before(later)) {
				later = m.at
			}
		}
		if later.IsZero() || !later.After(limit) { // (3)
			continue
		}
		for _, iv := range f.outIv {
			end := iv.to.Add(-6 * time.Minute)                                                                                            // outIv holds the part check after the restart too
			if end.Sub(iv.from) > repairIRT && iv.from.After(h.start) && end.Before(later) && iv.from.Before(limit) && end.After(limit) { // (4)
				return true
			}
		}
	}
	return false
}

// dupUnitVerdict judges rollup j for a row raw holds twice (power_loss_unit_reused_duplicate). The class says the rollup
// FOLLOWS raw: it holds the row at least once and at most as often as raw. A shortfall needs a failed push of one of the
// two tokens and goes through the normal rules for SHORT. An hour rebuilt from raw after the duplicate arose must hold
// it exactly as often as raw. Caller holds f.mu.
func (f *fakeCH) dupUnitVerdict(j int, id identity, giveUps map[int]int) (class, bad string) {
	var copies []*fpart
	for _, p := range f.parts {
		if !p.inKeeper {
			continue
		}
		for _, r := range p.rows {
			if r.p == id.p && r.o == id.o && r.t == id.t {
				copies = append(copies, p)
			}
		}
	}
	have := int(f.rollup[j-1][id])
	switch {
	case have == len(copies):
		return "rollup_follows_dup_unit_reused", ""
	case f.truth.rebuiltCopies[id] >= 2:
		return "", fmt.Sprintf("REBUILD: the hour of row (%d,%d) was rebuilt from raw with %d copies, rollup %d holds %d and raw %d", id.p, id.o, f.truth.rebuiltCopies[id], j, have, len(copies))
	case have < 1 || have > len(copies):
		return "", fmt.Sprintf("DUPFOLLOW: rollup %d holds row (%d,%d) %d times, raw %d times", j, id.p, id.o, have, len(copies))
	}
	for _, p := range copies {
		if f.truth.failed[pushKey{j, bkey{p.shard, p.day, p.token}}] {
			return f.shortVerdict(j, id, p, giveUps)
		}
	}
	return "", fmt.Sprintf("SHORT: rollup %d holds row (%d,%d) %d times, raw %d times, and no push of its tokens failed", j, id.p, id.o, have, len(copies))
}
