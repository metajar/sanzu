package sink

import (
	"context"
	"slices"
	"strings"
	"time"
)

// Two INSERTs can carry one token with different rows: a hand-over in which the new owner looked up before the old
// one's INSERT committed. Raw keeps the one that commits first. Each rollup decides for itself, later, when the view
// pushes, and can keep the other one: it is then short of raw's rows or has rows that raw does not have. No INSERT
// fails. The server logs show it: part_log names, per table, the INSERT that created the token's part.

// TokenLog is what the logs of the servers that answered say about one token. INSERTs go by the query id that the
// sink gave them, also if a Distributed table forwarded them.
type TokenLog struct {
	Inserts []string            // every INSERT that carried the token, whatever its end
	Raw     []string            // those that created a part in raw
	Rollups map[string][]string // per rollup table: those that created a part there
}

// TokenLogs is the answer of Backend.TokenLogs.
type TokenLogs struct {
	Tokens   map[string]TokenLog
	Tables   []string // the rollup tables: every table a view on raw writes to
	Answered []string // the replicas whose logs were read
}

// sameRows: two INSERTs of one token carried the same rows. The fingerprint in their query ids decides: the set of rows
// (partition, offset, time, exporter), not their enrichment. A sink before 0.2.0 sends no fingerprint. Then two
// attempts of one process count as the same rows (a retry is identical), and those of two processes as different: this
// errs towards a count, for a heal during an upgrade.
func sameRows(a, b string) bool {
	if a == b {
		return true
	}
	qa, oka := ParseQueryID(a)
	qb, okb := ParseQueryID(b)
	if oka && okb {
		return qa.Rows == qb.Rows
	}
	pa, pb := processOf(a), processOf(b)
	return pa != "" && pa == pb
}

// processOf: the process part of any sink's query id, "" for another id.
func processOf(id string) string {
	rest, ok := strings.CutPrefix(id, "sanzu-sink-")
	if !ok {
		return ""
	}
	p, _, _ := strings.Cut(rest, "-")
	return p
}

// tokenVerdict is the comparison of raw with each rollup table, every table on its own.
type tokenVerdict struct {
	other     []string // tables with a part from an INSERT with other rows than raw's
	by        []string // those INSERTs
	raw       string   // the INSERT that created raw's part
	missing   []string // tables whose creator no log shows ("raw": raw's own; then nothing else can be judged)
	contested bool     // INSERTs with different rows used the token
}

func (t TokenLog) judge(tables []string) (v tokenVerdict) {
	for _, q := range t.Inserts {
		if !sameRows(q, t.Inserts[0]) {
			v.contested = true
		}
	}
	if len(t.Raw) == 0 {
		v.missing = []string{"raw"}
		return v
	}
	v.raw = t.Raw[0]
	for _, tab := range tables {
		made := t.Rollups[tab]
		if len(made) == 0 {
			v.missing = append(v.missing, tab)
		}
		for _, q := range made {
			if sameRows(q, v.raw) {
				continue
			}
			if !slices.Contains(v.other, tab) {
				v.other = append(v.other, tab)
			}
			if !slices.Contains(v.by, q) {
				v.by = append(v.by, q)
			}
		}
	}
	return v
}

// countOther counts a token whose rollup parts are not all from raw's rows, once per process. The rows of the other
// INSERT are not known here, so the log line names the whole day to compare.
func (s *Sink) countOther(ci claimInfo, token string, v tokenVerdict) {
	s.otherMu.Lock()
	now := s.cfg.Now()
	for t, at := range s.otherSeen {
		if now.Sub(at) > 2*s.windowSpan() {
			delete(s.otherSeen, t)
		}
	}
	_, seen := s.otherSeen[token]
	if s.otherSeen == nil {
		s.otherSeen = map[string]time.Time{}
	}
	s.otherSeen[token] = now
	s.otherMu.Unlock()
	if seen {
		return
	}
	s.cfg.Metrics.RollupHeals(HealOtherInsert, 1)
	s.countUnverified(ci, "two INSERTs with one token and different rows: rollup tables hold the rows of another INSERT than raw",
		HealOtherInsert, "nothing repairs this: compare the hours and rebuild them if they differ", token, nil,
		"tables", strings.Join(v.other, ","), "raw_insert", v.raw, "rollup_inserts", strings.Join(v.by, ","))
}

// judgeTokens reads the logs for the tokens. An empty map: they cannot be read, and the caller goes on without a verdict.
func (s *Sink) judgeTokens(ctx context.Context, ci claimInfo, tokens []string) (map[string]tokenVerdict, error) {
	var logs TokenLogs
	denied, _, err := s.healQuery(ctx, ci, "token_logs", func(ctx context.Context) error {
		var e error
		logs, e = s.be.TokenLogs(ctx, tokens, 2*s.cfg.IdenticalRetryTimeout+time.Hour)
		return e
	})
	if err != nil || denied || len(logs.Tables) == 0 {
		return nil, err
	}
	out := map[string]tokenVerdict{}
	for _, t := range tokens {
		out[t] = logs.Tokens[t].judge(logs.Tables)
	}
	return out, nil
}
