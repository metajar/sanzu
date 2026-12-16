package sink

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"
)

// originsFromLogs: PartOrigins as HTTPBackend.PartOrigins answers it, step by step, from what the servers logged: only
// flushed rows of replicas that are up, the creating event from part_log (of the claim's shard, not older than the
// window), the token from query_log, the rollups' parts from part_log, and for a part without an event the age from raw's
// deduplication records in Keeper (provablyOld). TestFakeOriginsAreTheRealOnes compares the two. It draws nothing at
// random. Two differences: an INSERT has no query_log row before it ended (the server writes QueryStart too), and a
// merge is only a flag (mergedNames), it has no event of its own. Caller holds f.mu.
func (f *fakeCH) originsFromLogs(day int, names, hosts []string, sinceSeen time.Duration) ([]PartOrigin, string, error) {
	const maxUnlogged = 8 // as in PartOrigins
	now := f.clock.Now()
	healAge := 10*time.Minute + max(sinceSeen, 0)
	window := healAge + 120*time.Second
	readable := func(replica string, flushed time.Time) bool { return !flushed.After(now) && !f.isDown(replica) }
	var why []string
	incomplete := func(format string, a ...any) {
		if len(why) < 3 {
			why = append(why, fmt.Sprintf(format, a...))
		} else if len(why) == 3 {
			why = append(why, "...")
		}
	}
	var unlogged, out []PartOrigin
	var leaves []partRow
	seen := map[string]bool{}
	for _, n := range names {
		if seen[n] {
			continue
		}
		seen[n] = true
		seq := -1
		if len(n) > 1 {
			if v, err := strconv.Atoi(n[1:]); err == nil {
				seq = v
			}
		}
		created := false
		for _, l := range f.logs.parts {
			if l.created && l.part.seq == seq && l.part.day == day && readable(l.replica, l.flushed) && now.Sub(l.at) <= window &&
				(len(hosts) == 0 || slices.Contains(hosts, l.replica)) {
				leaves = append(leaves, l)
				created = true
			}
		}
		if created {
			continue
		}
		if p := f.unnamedPart(seq, day, hosts); p != nil { // an INSERT without a query id is not in the fake's logs
			out = append(out, PartOrigin{Part: fmt.Sprintf("p%d", seq), Block: int64(seq), ViaMerge: f.mergedNames, MVOK: f.mvOK(p), Host: p.local, Rows: int64(len(p.rows)), Token: p.token, At: p.created})
			continue
		}
		notOld, err := f.notProvablyOld(seq, day, hosts, healAge)
		if err != nil {
			return nil, "", err
		}
		if notOld != "" && len(unlogged) < maxUnlogged {
			f.originsUnlogged++
			unlogged = append(unlogged, PartOrigin{Part: fmt.Sprintf("p%d", seq), Block: int64(seq), Unlogged: "source without event, " + notOld})
		} else if notOld != "" {
			f.originsNoEvent++
			incomplete("source without event, %s (part p%d, no part_log event in the last %d s)", notOld, seq, int(window/time.Second))
		}
	}
	done := map[string]bool{}
	for _, l := range leaves {
		p, tok := l.part, ""
		if ct, ok := parseClaimToken(p.token); !ok || !ct.units { // the fake's query_log has INSERTs under unit tokens only
			tok = p.token
		} else if slices.ContainsFunc(f.logs.queries, func(q queryRow) bool { return q.qid == l.qid && readable(q.replica, q.flushed) }) {
			tok = p.token
		}
		mvOK := f.mvFromLogSQL(l.qid, tok) && f.mvLogLag <= 0
		if tok == "" && !mvOK {
			f.originsNoToken++
			incomplete("leaf without token: INSERT %s (part p%d) has no insert_deduplication_token in query_log (not flushed, or a writer without one)", l.qid, p.seq)
			continue
		}
		if k := fmt.Sprint(p.seq, " ", tok); !done[k] {
			done[k] = true
			out = append(out, PartOrigin{Part: fmt.Sprintf("p%d", p.seq), Block: int64(p.seq), ViaMerge: f.mergedNames, MVOK: mvOK, Host: l.replica, Rows: l.rows, Token: tok, At: l.at.Truncate(time.Second)})
		}
	}
	return append(unlogged, out...), strings.Join(why, "; "), nil
}

// unnamedPart: the part if its INSERT had no query id (direct tests). Caller holds f.mu.
func (f *fakeCH) unnamedPart(seq, day int, hosts []string) *fpart {
	for _, p := range f.parts {
		if p.seq == seq && p.day == day && p.qid == "" && (len(hosts) == 0 || slices.Contains(hosts, p.local)) {
			return p
		}
	}
	return nil
}

// notProvablyOld is HTTPBackend.provablyOld on the fake's Keeper records of raw: why a part without an event may be
// young ("": it is older than healAge). Caller holds f.mu.
func (f *fakeCH) notProvablyOld(seq, day int, hosts []string, healAge time.Duration) (string, error) {
	if len(hosts) == 0 {
		return "hosts unknown: Keeper's records cannot be read without the shard's hosts", nil
	}
	if !slices.ContainsFunc(hosts, func(r string) bool { return !f.isDown(r) }) {
		return "keeper not covering: the shard's replicas report 0 Keeper paths for the table", nil
	}
	if f.keeperOut() {
		return "", errKeeperGone // system.zookeeper has no answer
	}
	f.evict()
	now, period := f.clock.Now(), healAge+oldRefMargin
	shard, t := f.shardOf(hosts), f.keeper[0]
	var ages []time.Duration // of the shard's records, the oldest first
	young := false
	for _, k := range t.order {
		if k.shard != shard {
			continue
		}
		age := now.Sub(t.at[k])
		ages = append(ages, age)
		if s, ok := f.recPart[k]; ok && s == seq && k.day == day && age < period {
			young = true
		}
	}
	sec := func(d time.Duration) int { return int(d / time.Second) }
	if len(ages) == 0 {
		return "keeper not covering: Keeper holds no deduplication records for the table", nil
	}
	if o := slices.Max(ages); sec(o) < sec(period) {
		return fmt.Sprintf("keeper not covering: Keeper's oldest deduplication record is %d s old, the period is %d s (records cleared or a young table)", sec(o), sec(period)), nil
	}
	if w := f.cfg.window; w > 0 && len(ages) >= w {
		slices.Sort(ages)
		if e := ages[w-1]; sec(e) < sec(period) {
			return fmt.Sprintf("keeper not covering: the count window's oldest kept record is %d s old, the period is %d s", sec(e), sec(period)), nil
		}
	}
	if young {
		return fmt.Sprintf("young-overlap: its blocks %d..%d overlap blocks %d..%d an INSERT committed in the period", seq, seq, seq, seq), nil
	}
	return "", nil
}
