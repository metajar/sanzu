package sink

import (
	"context"
	"fmt"
	"slices"
	"time"
)

// TokenLogs: HTTPBackend.TokenLogs from the fake's logs: only flushed rows, only of replicas that are up. It draws
// nothing at random, so it moves no seed.
func (f *fakeCH) TokenLogs(ctx context.Context, tokens []string, since time.Duration) (TokenLogs, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.originsErr != nil {
		return TokenLogs{}, f.originsErr
	}
	now := f.clock.Now()
	out := TokenLogs{Tokens: map[string]TokenLog{}}
	for j := 1; j <= f.cfg.rollups; j++ {
		out.Tables = append(out.Tables, fmt.Sprintf("rollup%d", j))
	}
	for _, r := range f.allReplicas() {
		if !f.isDown(r) {
			out.Answered = append(out.Answered, r)
		}
	}
	for _, r := range out.Answered { // whole: no row of it was lost in the period
		if !slices.ContainsFunc(f.logs.gone, func(g goneRow) bool { return g.replica == r && now.Sub(g.at) <= since }) {
			out.Whole = append(out.Whole, r)
		}
	}
	if f.noQueryLog {
		return out, nil
	}
	add := func(l []string, q string) []string {
		if slices.Contains(l, q) {
			return l
		}
		return append(l, q)
	}
	readable := func(replica string, flushed time.Time) bool { return !flushed.After(now) && !f.isDown(replica) }
	for _, tok := range tokens {
		ct, ok := parseClaimToken(tok)
		if !ok {
			continue
		}
		t := TokenLog{Rollups: map[string][]string{}}
		for _, q := range f.logs.queries {
			if q.ct == ct && q.qid != "" && readable(q.replica, q.flushed) && now.Sub(q.at) <= since {
				t.Inserts = add(t.Inserts, q.qid)
			}
		}
		for _, p := range f.logs.parts {
			if p.created && slices.Contains(t.Inserts, p.qid) && readable(p.replica, p.flushed) {
				t.Raw = add(t.Raw, p.qid)
			}
		}
		for _, m := range f.logs.mvParts {
			if m.dedup && f.mvLogLag <= 0 && slices.Contains(t.Inserts, m.qid) && readable(m.replica, m.flushed) {
				t.Dropped = add(t.Dropped, fmt.Sprintf("rollup%d", m.table))
			}
			if m.created && f.mvLogLag <= 0 && slices.Contains(t.Inserts, m.qid) && readable(m.replica, m.flushed) {
				tab := fmt.Sprintf("rollup%d", m.table)
				t.Rollups[tab] = add(t.Rollups[tab], m.qid)
			}
		}
		out.Tokens[tok] = t
	}
	return out, nil
}
