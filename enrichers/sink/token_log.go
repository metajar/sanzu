package sink

import (
	"context"
	"fmt"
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
	Dropped []string            // rollup tables that dropped one of them as a duplicate: the token's part exists there
}

// TokenLogs is the answer of Backend.TokenLogs.
type TokenLogs struct {
	Tokens   map[string]TokenLog
	Tables   []string // the rollup tables that get a part from every INSERT
	Optional []string // other tables that a view on raw writes to: a part may be missing there, its rows are compared
	Answered []string // the replicas whose logs were read
	Whole    []string // those of them whose logs cover the whole period: no restart in it, and older rows in both logs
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
	logged   bool     // some INSERT with the token is in the logs: without one nothing is known
	oneSet   bool     // every INSERT of the token is known, and all had the same rows
	raw      string   // the INSERT that created raw's part ("": no log says it, or INSERTs with different rows each created one)
	other    []string // tables with a part from an INSERT with other rows than raw's
	by       []string // those INSERTs
	unknown  []string // tables whose rows cannot be told: the part exists, no log names its creator (or raw's), and the INSERTs of the token had different rows or are not all known
	required int      // how many tables must have a part of every INSERT
	absent   []string // optional tables for which no log has the part
	missing  []string // required tables for which no log has the part, neither created nor dropped as a duplicate
}

// judge: a part can exist although no log names its creator. An INSERT that hits its time limit between the commit and
// the log row leaves none (seen on ClickHouse 26.8.55.16). The next INSERT with the token is dropped there (error 389),
// and that shows the part. If every INSERT of the token had the same rows, it does not matter whose it is. That can only
// be said if every one of them is known: whole (the logs of every replica of the shard cover the time since the token's
// first use), and each with a readable fingerprint. A gap in the logs never makes a part right.
func (t TokenLog) judge(logs TokenLogs, whole bool) (v tokenVerdict) {
	v.required = len(logs.Tables)
	v.logged = len(t.Inserts) > 0
	v.oneSet = whole && v.logged
	for _, q := range t.Inserts {
		if _, ok := ParseQueryID(q); !ok || !sameRows(q, t.Inserts[0]) {
			v.oneSet = false
		}
	}
	// Raw can have two parts of one token (a lost part, an expired record). With different rows neither is "raw's".
	if len(t.Raw) > 0 && !slices.ContainsFunc(t.Raw, func(q string) bool { return !sameRows(q, t.Raw[0]) }) {
		v.raw = t.Raw[0]
	}
	for _, tab := range slices.Concat(logs.Tables, logs.Optional) {
		made := t.Rollups[tab]
		switch {
		case len(made) == 0 && !slices.Contains(t.Dropped, tab):
			if slices.Contains(logs.Tables, tab) {
				v.missing = append(v.missing, tab)
			} else {
				v.absent = append(v.absent, tab)
			}
		case !v.oneSet && (len(made) == 0 || v.raw == ""):
			v.unknown = append(v.unknown, tab)
		}
		if len(t.Raw) == 0 {
			continue
		}
		for _, q := range made {
			if slices.ContainsFunc(t.Raw, func(r string) bool { return sameRows(q, r) }) {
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

// UncheckedMetrics is optional on Metrics.
type UncheckedMetrics interface {
	// RollupsUnchecked: tokens whose rollup parts could not be compared with raw's. Not known, not wrong.
	RollupsUnchecked(n int)
}

// countUnchecked counts a token whose rollups nobody can judge from the logs, once per process.
func (s *Sink) countUnchecked(ci claimInfo, token, why string, tables []string, times []int64, more ...any) {
	if !s.firstTime(fmt.Sprint("unchecked ", token, more)) {
		return
	}
	s.unchecked(1)
	s.cfg.Log.Warn("the server logs do not say whether the rollup tables hold the same rows as raw", append([]any{"why", why, "partition", ci.partition, "day", ci.day,
		"shard", ci.shard, "token", token, "tables", strings.Join(tables, ","), "compare", s.hoursArgs(ci.day, times)}, more...)...)
}

// firstTime: key has not been seen by this process for two deduplication windows.
func (s *Sink) firstTime(key string) bool {
	s.otherMu.Lock()
	defer s.otherMu.Unlock()
	now := s.cfg.Now()
	for k, at := range s.otherSeen {
		if now.Sub(at) > 2*s.windowSpan() {
			delete(s.otherSeen, k)
		}
	}
	if _, seen := s.otherSeen[key]; seen {
		return false
	}
	if s.otherSeen == nil {
		s.otherSeen = map[string]time.Time{}
	}
	s.otherSeen[key] = now
	return true
}

// warnOptional says once per process and table that a view target is not checked for completeness.
func (s *Sink) warnOptional(tables []string) {
	for _, t := range tables {
		s.otherMu.Lock()
		seen := s.optionalSeen[t]
		if s.optionalSeen == nil {
			s.optionalSeen = map[string]bool{}
		}
		s.optionalSeen[t] = true
		s.otherMu.Unlock()
		if !seen {
			s.cfg.Log.Warn("a table that a materialized view on raw writes to has no part of an INSERT: its completeness is not checked, because the view may filter rows; if the view has no filter, name the table in rollup_tables to have it checked", "table", t)
		}
	}
}

// forget: key counts as not seen, what it stood for was not done.
func (s *Sink) forget(key string) {
	s.otherMu.Lock()
	defer s.otherMu.Unlock()
	delete(s.otherSeen, key)
}

// countOther counts a token whose rollup parts are not all from raw's rows, once per process. The rows of the other
// INSERT are not known here, so the log line names the whole day to compare.
func (s *Sink) countOther(ci claimInfo, token string, v tokenVerdict) {
	if !s.firstTime(token) {
		return
	}
	s.cfg.Metrics.RollupHeals(HealOtherInsert, 1)
	s.countUnverified(ci, "two INSERTs with one token and different rows: rollup tables hold the rows of another INSERT than raw",
		HealOtherInsert, "nothing repairs this: compare the hours and rebuild them if they differ", token, nil,
		"tables", strings.Join(v.other, ","), "raw_insert", v.raw, "rollup_inserts", strings.Join(v.by, ","))
}

// judgeTokens reads the logs for the tokens. Logs that cannot be read give every token an empty verdict: nothing is
// known. No map: there are no rollups.
func (s *Sink) judgeTokens(ctx context.Context, ci claimInfo, tokens []string) (map[string]tokenVerdict, error) {
	var logs TokenLogs
	denied, _, err := s.healQuery(ctx, ci, "token_logs", func(ctx context.Context) error {
		var e error
		logs, e = s.be.TokenLogs(ctx, tokens, 2*s.cfg.IdenticalRetryTimeout+time.Hour)
		return e
	})
	if err != nil || !denied && len(logs.Tables)+len(logs.Optional) == 0 {
		return nil, err
	}
	out := map[string]tokenVerdict{}
	for _, t := range tokens {
		v := logs.Tokens[t].judge(logs, s.allAnswered(ci, logs.Whole))
		if v.logged && s.allAnswered(ci, logs.Answered) {
			s.warnOptional(v.absent)
		}
		out[t] = v
	}
	return out, nil
}
