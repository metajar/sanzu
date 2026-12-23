package sink

import (
	"context"
	"slices"
	"sync"
	"time"
)

// The check of one's own INSERTs. An overtaken token (token_log.go) is met again only by a claim that finds the rows
// stored, and often there is none: the winner goes on, and the loser's claim ends with the rows that were stored. So
// every process asks the logs about each unit token for which one of its INSERTs returned OK, also when raw dropped it.
// Once it is OK, every table has its part of the token, so the answer does not change any more. Both writers may count
// the same token. Nothing in the write path waits for this; it runs in the reporter's loop.
const (
	ownCheckAfter = 30 * time.Second // after the OK, and between two reads: the logs are flushed by then
	ownCheckLimit = 10 * time.Minute // after the OK: what is still open then is counted as not checked
	ownCheckMax   = 10000            // tokens that wait; the oldest are dropped, and counted as not checked
	ownCheckBatch = 5000             // tokens per read
	ownCheckTime  = 15 * time.Second // for one round
	ownCheckStop  = 3 * time.Second  // for the last round, in Close
)

type ownToken struct {
	ci       claimInfo
	token    string
	sent, ok time.Time // the first attempt, the OK
	from, to int64     // time_received of its rows
	asked    bool      // a read did not settle it
	lost     bool      // no OK: given up because another writer's rows hold the unit (owner_check.go)
}

type ownChecks struct {
	mu      sync.Mutex
	pending []ownToken // in the order of their OK
	dropped int        // since the last round
	run     sync.Mutex // one round at a time
	last    time.Time
	logged  time.Time
}

// noteOwn: an INSERT of this process returned OK.
func (s *Sink) noteOwn(ci claimInfo, req InsertRequest, sent time.Time) {
	s.noteToken(ci, req, sent, false)
}

// noteLost: it was given up because another writer's rows hold its unit. A failed attempt of it may have reached a
// rollup before that writer's push did.
func (s *Sink) noteLost(ci claimInfo, req InsertRequest, sent time.Time) {
	s.noteToken(ci, req, sent, true)
}

func (s *Sink) noteToken(ci claimInfo, req InsertRequest, sent time.Time, lost bool) {
	if s.cfg.NoHeal || s.cfg.Mode != "claims" || ci.plain || req.Unit == 0 {
		return
	}
	o := &s.own
	o.mu.Lock()
	defer o.mu.Unlock()
	if len(o.pending) >= ownCheckMax {
		o.pending = slices.Delete(o.pending, 0, 1+len(o.pending)-ownCheckMax)
		o.dropped++
	}
	t := ownToken{ci: ci, token: req.Token, sent: sent, ok: s.cfg.Now(), lost: lost}
	if times := rowTimes(req.Rows); len(times) > 0 {
		t.from, t.to = slices.Min(times), slices.Max(times)
	}
	o.pending = append(o.pending, t)
}

// checkOwn runs a round if one is due: a read for the tokens that were not asked about yet, over the time since they
// were sent, and one that reaches further back for those that an earlier read left open.
func (s *Sink) checkOwn(ctx context.Context) {
	o := &s.own
	now := s.cfg.Now()
	if !o.run.TryLock() {
		return
	}
	defer o.run.Unlock()
	o.mu.Lock()
	due := o.dropped > 0 || len(o.pending) > 0 && now.Sub(o.pending[0].ok) >= ownCheckAfter
	o.mu.Unlock()
	if !due || now.Sub(o.last) < ownCheckAfter {
		return
	}
	o.last = now
	s.ownRound(ctx, ownCheckTime, ownCheckAfter)
}

// ownRound judges the tokens whose OK is at least age old.
func (s *Sink) ownRound(ctx context.Context, limit, age time.Duration) {
	o := &s.own
	now := s.cfg.Now()
	ctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	o.mu.Lock()
	dropped := o.dropped
	o.dropped = 0
	var late []ownToken
	var fresh, again []ownToken
	o.pending = slices.DeleteFunc(o.pending, func(t ownToken) bool {
		if !t.asked || now.Sub(t.ok) < ownCheckLimit+ownCheckAfter { // read once at least, also after a pause
			return false
		}
		late = append(late, t)
		return true
	})
	for _, t := range o.pending {
		switch {
		case now.Sub(t.ok) < age:
		case t.asked && len(again) < ownCheckBatch:
			again = append(again, t)
		case !t.asked && len(fresh) < ownCheckBatch:
			fresh = append(fresh, t)
		}
	}
	o.mu.Unlock()
	if dropped > 0 {
		s.unchecked(dropped)
		s.cfg.Log.Warn("the rollups of own INSERTs were not compared with raw: too many wait for the server logs", "inserts", dropped)
	}
	for _, t := range late {
		s.countUnchecked(t.ci, t.token, "the logs of every replica of the shard, with an entry for each table, could not be read for "+ownCheckLimit.String(), nil, []int64{t.from, t.to})
	}
	s.ownRead(ctx, fresh, time.Minute, false)
	s.ownRead(ctx, again, 2*s.cfg.IdenticalRetryTimeout, true)
}

// ownRead asks the logs back to margin before the first of the tokens was sent. wide: that is before any
// INSERT that could have used one of them.
func (s *Sink) ownRead(ctx context.Context, ask []ownToken, margin time.Duration, wide bool) {
	if len(ask) == 0 {
		return
	}
	o := &s.own
	now := s.cfg.Now()
	tokens := make([]string, len(ask))
	oldest := now
	for i, t := range ask {
		tokens[i] = t.token
		if t.sent.Before(oldest) {
			oldest = t.sent
		}
	}
	logs, err := s.be.TokenLogs(ctx, tokens, now.Sub(oldest)+margin)
	if err != nil {
		if s.ctx.Err() == nil && now.Sub(o.logged) >= 5*time.Minute {
			o.logged = now
			s.cfg.Log.Warn("the server logs could not be read to compare the rollups of own INSERTs with raw: asked again", "err", err, "inserts", len(ask))
		}
		logs = TokenLogs{Tables: []string{""}} // settles nothing
	}
	settled, asked := map[ownToken]bool{}, map[ownToken]bool{}
	for _, t := range ask {
		asked[t] = true
		l := logs.Tokens[t.token]
		v := l.judge(logs, wide && s.allAnswered(t.ci, logs.Whole))
		mine := slices.ContainsFunc(l.Inserts, func(q string) bool { return processOf(q) == s.qidPrefix })
		// The attempts of a lost INSERT may never have come to a server, then no log has them. The wide read is a minute
		// after the last one: they would be flushed.
		mine = mine || t.lost && wide
		switch {
		case len(v.other) > 0:
			s.countOther(t.ci, t.token, v)
			settled[t] = true
		case len(logs.Tables)+len(logs.Optional) == 0: // no rollups
			settled[t] = true
		case mine && len(v.unknown) == 0 && len(v.missing) == 0 && s.allAnswered(t.ci, logs.Answered):
			s.warnOptional(v.absent)
			settled[t] = true
		}
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	o.pending = slices.DeleteFunc(o.pending, func(t ownToken) bool { return settled[t] })
	for i, t := range o.pending {
		if asked[t] {
			o.pending[i].asked = true
		}
	}
}

func (s *Sink) unchecked(n int) {
	if m, ok := s.cfg.Metrics.(UncheckedMetrics); ok {
		m.RollupsUnchecked(n)
	}
}

// lastOwnRound runs in Close, when every group has ended: one read, at most ownCheckStop of the grace that is left.
// What it cannot settle stays unchecked: the newest INSERTs nearly always, their log rows are not flushed yet. That
// goes to the log only, or every deployment would raise the counter.
func (s *Sink) lastOwnRound(left time.Duration) {
	o := &s.own
	if left > 0 && o.run.TryLock() { // a round of the reporter that runs now is not waited for
		s.ownRound(s.ctx, min(left, ownCheckStop), 0)
		o.run.Unlock()
	}
	o.mu.Lock()
	n := len(o.pending)
	o.pending = nil
	o.mu.Unlock()
	if n > 0 {
		s.cfg.Log.Info("stopping: the rollups of the newest own INSERTs were not compared with raw", "inserts", n)
	}
}
