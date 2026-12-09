package sink

import (
	"context"
	"sort"
	"strconv"
	"strings"
)

// claimToken is a parsed Token(): topic:partition:firstOffset:firstTime:s<shards>[:v<n>].
type claimToken struct {
	topic     string
	partition int32
	offset    int64
	time      int64
	shards    int
	v         int
}

func parseClaimToken(tok string) (claimToken, bool) {
	f := strings.Split(tok, ":")
	var ct claimToken
	if n := len(f); n > 0 && len(f[n-1]) > 1 && f[n-1][0] == 'v' {
		v, err := strconv.Atoi(f[n-1][1:])
		if err != nil || v < 1 {
			return ct, false
		}
		ct.v = v
		f = f[:n-1]
	}
	if len(f) < 5 || len(f[len(f)-1]) < 2 || f[len(f)-1][0] != 's' {
		return ct, false
	}
	n := len(f)
	sh, e1 := strconv.Atoi(f[n-1][1:])
	t, e2 := strconv.ParseInt(f[n-2], 10, 64)
	o, e3 := strconv.ParseInt(f[n-3], 10, 64)
	p, e4 := strconv.ParseInt(f[n-4], 10, 32)
	if e1 != nil || e2 != nil || e3 != nil || e4 != nil || sh < 1 {
		return ct, false
	}
	ct.topic = strings.Join(f[:n-4], ":")
	ct.partition, ct.offset, ct.time, ct.shards = int32(p), o, t, sh
	return ct, true
}

// healCount records a heal attempt that ended in a count: the rollups of these rows may be short.
func (s *Sink) healCount(ci claimInfo, result, detail string, o PartOrigin) {
	s.cfg.Metrics.RollupHeals(result, 1)
	s.cfg.Metrics.RollupsUnverified(1)
	s.cfg.Log.Warn("rows found stored that this process did not send; their rollups may be short and could not be healed",
		"reason", result, "detail", detail, "partition", ci.partition, "day", ci.day, "part", o.Part, "rows", o.Rows, "token", o.Token)
}

// healStored: rem holds rows that are already stored although this resolve did not send them, in
// parts younger than IdenticalRetryTimeout (parts). Such a part may be the raw half of an INSERT whose
// outcome was unknown when its sender stopped (the raw part committed, the materialized view pushes
// died with the query): the rollups are short and nobody would insert again. The heal re-sends that
// INSERT identically, which raw drops (its dedup block exists), the healthy rollups drop (derived
// tokens), and the starved rollup receives.
//
// It is exact or it counts. Exact means: the token of the creating INSERT is read from query_log (not
// guessed), the original part's row count from part_log, and the rows of that claim are the rows rem
// holds from the token's first offset on, verified against raw: the stored rows of the shard in that
// offset range are exactly those rows. A subset is never sent, nor a fresh token.
func (s *Sink) healStored(ctx context.Context, ci claimInfo, rem []*item, parts []string, done map[string]bool) error {
	if s.cfg.NoHeal || ci.plain || s.cfg.Mode != "claims" || len(parts) == 0 {
		return nil
	}
	sort.Strings(parts)
	var origins []PartOrigin
	var complete bool
	for attempt := 0; ; attempt++ {
		err := s.withRetry(ctx, ci.partition, "part_log", func(ctx context.Context) error {
			var e error
			origins, complete, e = s.be.PartOrigins(ctx, ci.day, parts)
			return e
		})
		if err != nil {
			return err
		}
		if complete || attempt >= 1 {
			break
		}
		if err := s.sleep(ctx, s.cfg.HealLogWait); err != nil { // the system logs flush every few seconds
			return err
		}
	}
	if !complete {
		s.healCount(ci, HealNoLog, "part_log or query_log has no entry for a part", PartOrigin{Part: strings.Join(parts, ",")})
	}
	now := s.cfg.Now()
	for _, o := range origins {
		if o.Token == "" {
			continue // counted above (incomplete)
		}
		if now.Sub(o.At) > s.cfg.IdenticalRetryTimeout || done[o.Token] {
			continue // old: the normal replay of an old claim; nothing to heal
		}
		done[o.Token] = true
		ct, ok := parseClaimToken(o.Token)
		topo := s.topology()
		if !ok || ct.topic != s.cfg.Topic || ct.partition != ci.partition || ct.shards != topo.Shards {
			s.healCount(ci, HealForeign, "token is not this sink's claim token", o)
			continue
		}
		// the original claim: o.Rows rows of rem starting at the token's first row
		start := -1
		for i, it := range rem {
			if it.row.Offset == ct.offset && it.row.Time == ct.time {
				start = i
				break
			}
		}
		if start < 0 || int64(len(rem)-start) < o.Rows || o.Rows < 1 {
			s.healCount(ci, HealNotInClaim, "the original claim's rows are not all held by this claim", o)
			continue
		}
		cand := rem[start : start+int(o.Rows)]
		lo, hi := cand[0].row.Offset, cand[len(cand)-1].row.Offset
		tlo, thi := cand[0].row.Time, cand[0].row.Time
		for _, it := range cand {
			tlo, thi = min(tlo, it.row.Time), max(thi, it.row.Time)
		}
		var raw []RawRow
		var answered []string
		err := s.withRetry(ctx, ci.partition, "raw_range", func(ctx context.Context) error {
			var e error
			raw, answered, e = s.be.RawRange(ctx, RangeQuery{Partition: ci.partition, Day: ci.day, Lo: lo, Hi: hi, TimeLo: tlo, TimeHi: thi})
			return e
		})
		if err != nil {
			return err
		}
		if !s.allAnswered(ci, answered) {
			s.healCount(ci, HealRowSet, "a replica did not answer the row-set check", o)
			continue
		}
		want := map[RawRow]bool{}
		for _, it := range cand {
			want[RawRow{it.row.Offset, it.row.Time}] = true
		}
		got := map[RawRow]bool{}
		for _, r := range raw {
			if ShardOf(ci.partition, r.Offset, topo.Weights) == ci.shard {
				got[r] = true
			}
		}
		same := len(got) == len(want)
		for r := range want {
			if !got[r] {
				same = false
			}
		}
		if !same {
			s.healCount(ci, HealRowSet, "raw holds other rows in the claim's offset range, or misses some", o)
			continue
		}
		req := InsertRequest{Rows: rowsOf(cand), Token: o.Token, Shard: ci.shard, Partition: ci.partition, Day: ci.day}
		s.cfg.Log.Info("healing rollups: re-sending the identical INSERT of a stored part", "partition", ci.partition, "day", ci.day, "part", o.Part,
			"rows", len(cand), "first", lo, "token", o.Token)
		out, err := s.sendIdentical(ctx, ci, req, s.cfg.Now())
		if err != nil && out != sendDataErr && out != sendGaveUp {
			return err
		}
		if out != sendOK {
			s.healCount(ci, HealFailed, "the identical re-send did not succeed", o)
			continue
		}
		s.cfg.Metrics.RollupHeals(HealOK, 1)
	}
	return nil
}

func (s *Sink) allAnswered(ci claimInfo, answered []string) bool {
	topo := s.topology()
	if ci.shard >= len(topo.Replicas) {
		return true
	}
	got := map[string]bool{}
	for _, a := range answered {
		got[a] = true
	}
	for _, r := range topo.Replicas[ci.shard] {
		if !got[r] {
			return false
		}
	}
	return true
}
