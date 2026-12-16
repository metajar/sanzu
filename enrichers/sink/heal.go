package sink

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
)

// claimToken is a parsed claim token: UnitToken() topic:partition:d<day>:g<gen>:u<n>:s<shard>of<shards>;
// its pre-release form topic:partition:d<day>:u<n>:s<shards> (generation 0, shard unknown); or the
// first-offset format of Token() topic:partition:firstOffset:firstTime:s<shards>[:v<n>] (generation 0).
type claimToken struct {
	topic     string
	partition int32
	shards    int
	// unit tokens
	units bool
	day   int
	gen   uint32
	shard int // 1-based; 0: the token does not say
	n     int // the index: rows carry unit n+1 of generation gen
	// first-offset tokens
	offset int64
	time   int64
	v      int
}

var unitTokenRE = regexp.MustCompile(`^(.+):(\d+):d(\d{8}):g(\d+):u(\d+):s(\d+)of(\d+)$`)

func parseClaimToken(tok string) (claimToken, bool) {
	f := strings.Split(tok, ":")
	var ct claimToken
	if m := unitTokenRE.FindStringSubmatch(tok); m != nil {
		p, e1 := strconv.ParseInt(m[2], 10, 32)
		d, e2 := strconv.Atoi(m[3])
		g, e3 := strconv.ParseUint(m[4], 10, 32)
		u, e4 := strconv.ParseUint(m[5], 10, 32)
		sh, e5 := strconv.Atoi(m[6])
		of, e6 := strconv.Atoi(m[7])
		if errors.Join(e1, e2, e3, e4, e5, e6) != nil || sh < 1 || sh > of {
			return ct, false
		}
		return claimToken{topic: m[1], partition: int32(p), shards: of, units: true, day: d, gen: uint32(g), shard: sh, n: int(u)}, true
	}
	if n := len(f); n >= 5 && len(f[n-1]) > 1 && f[n-1][0] == 's' && len(f[n-2]) > 1 && f[n-2][0] == 'u' && len(f[n-3]) > 1 && f[n-3][0] == 'd' {
		sh, e1 := strconv.Atoi(f[n-1][1:])
		u, e2 := strconv.Atoi(f[n-2][1:])
		d, e3 := strconv.Atoi(f[n-3][1:])
		p, e4 := strconv.ParseInt(f[n-4], 10, 32)
		if e1 != nil || e2 != nil || e3 != nil || e4 != nil || sh < 1 || u < 0 {
			return ct, false
		}
		ct.topic = strings.Join(f[:n-4], ":")
		ct.partition, ct.shards, ct.units, ct.day, ct.n = int32(p), sh, true, d, u
		return ct, true
	}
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
	s.countUnverified(ci, "rows found stored that this process did not send; their rollups may be short and could not be healed",
		result, detail, o.Token, o.times, "part", o.Part, "rows", o.Rows)
}

// Reasons of a count that is no heal's result.
const (
	unverifiedGaveUp    = "gave_up"    // an INSERT of unknown outcome was not sent again until it returned OK, and its rows are stored
	unverifiedDataError = "data_error" // a view rejected the data after raw had committed the rows
)

// countUnverified is the one place that counts rollups as unverified. Its log line names the INSERT by its token, and
// the hours to compare as verify_rollups.sh takes them: those of times (time_received), or the whole day if not known.
func (s *Sink) countUnverified(ci claimInfo, msg, reason, detail, token string, times []int64, more ...any) {
	s.cfg.Metrics.RollupsUnverified(1)
	s.cfg.Log.Warn(msg, append([]any{"reason", reason, "detail", detail, "partition", ci.partition, "day", ci.day, "shard", ci.shard, "token", token,
		"verify_rollups", s.hoursArgs(ci.day, times)}, more...)...)
}

// hoursArgs: "--from 'YYYY-MM-DD HH:00' --to 'YYYY-MM-DD HH:00'" in the server's time zone, --to exclusive.
func (s *Sink) hoursArgs(day int, times []int64) string {
	from := s.dayStart(day)
	to := from.AddDate(0, 0, 1)
	if len(times) > 0 {
		hour := func(t int64) time.Time {
			at := time.Unix(t, 0).In(from.Location())
			return at.Add(-time.Duration(at.Minute())*time.Minute - time.Duration(at.Second())*time.Second)
		}
		from, to = hour(slices.Min(times)), hour(slices.Max(times)).Add(time.Hour)
	}
	const f = "2006-01-02 15:00"
	return "--from '" + from.Format(f) + "' --to '" + to.Format(f) + "'"
}

func rowTimes(rows []*Row) []int64 {
	out := make([]int64, len(rows))
	for i, r := range rows {
		out[i] = r.Time
	}
	return out
}

// healStored: rem holds rows that are already stored although this resolve did not send them, in
// parts younger than IdenticalRetryTimeout (parts). Such a part may be the raw half of an INSERT whose
// outcome was unknown when its sender stopped (the raw part committed, the materialized view pushes
// died with the query): the rollups are short and nobody would insert again. The heal re-sends that
// INSERT identically, which raw drops (its dedup block exists), the healthy rollups drop (derived
// tokens), and the starved rollup receives.
//
// It is exact or it counts. Exact means: the token of the creating INSERT is read from query_log (not
// guessed), the original part's row count from part_log, and the claim's rows are the rows of that very
// part, read by its name (so a sender that skipped rows stored earlier is reproduced, not guessed).
// All of them must be rows this resolve holds. A merged-away part cannot be read this way: counted
// ("merged"). A subset is never sent, nor a fresh token.
func (s *Sink) healStored(ctx context.Context, ci claimInfo, rem []*item, parts []string, gen uint32, done map[string]bool, seenAt time.Time) error {
	if s.cfg.NoHeal || ci.plain || s.cfg.Mode != "claims" || len(parts) == 0 {
		return nil
	}
	sort.Strings(parts)
	var origins []PartOrigin
	var incomplete string
	for attempt := 0; ; attempt++ {
		denied, cause, err := s.healQuery(ctx, ci, "part_log", func(ctx context.Context) error {
			var e error
			origins, incomplete, e = s.be.PartOrigins(ctx, ci.day, parts, myHostsOf(s.topology(), ci.shard), s.cfg.Now().Sub(seenAt))
			return e
		})
		if err != nil {
			return err
		}
		if denied {
			s.healCount(ci, HealNoLog, healDeniedDetail("system.part_log / system.query_log", cause), PartOrigin{Part: strings.Join(parts, ",")})
			return nil
		}
		// settled: every young origin has its rollup parts logged. A missing one may only be a log that
		// has not flushed yet: ask once more after HealLogWait, then take it as missing (never assume OK).
		settled := incomplete == ""
		if settled {
			nowT := seenAt
			for _, o := range origins {
				if o.Unlogged != "" {
					settled = false
					continue
				}
				if o.MVOK || nowT.Sub(o.At) > s.cfg.IdenticalRetryTimeout {
					continue
				}
				if ct, ok := parseClaimToken(o.Token); !o.ViaMerge || (ok && ct.topic == s.cfg.Topic && ct.partition == ci.partition) {
					settled = false
				}
			}
		}
		if settled || attempt >= 1 {
			break
		}
		if err := s.sleep(ctx, s.cfg.HealLogWait); err != nil { // the system logs flush every few seconds
			return err
		}
	}
	if incomplete != "" {
		s.healCount(ci, HealNoLog, "no_log: "+incomplete, PartOrigin{Part: strings.Join(parts, ",")})
	}
	for _, o := range origins {
		if o.Unlogged != "" {
			if err := s.judgeUnlogged(ctx, ci, o); err != nil {
				return err
			}
		}
	}
	origins = slices.DeleteFunc(origins, func(o PartOrigin) bool { return o.Unlogged != "" })
	now := seenAt
	// Whose rows are in the rollups: a part of the token alone does not say it.
	var ask []string
	for _, o := range origins {
		ct, ok := parseClaimToken(o.Token)
		mine := ok && ct.topic == s.cfg.Topic && ct.partition == ci.partition
		if (mine || !o.ViaMerge) && o.Token != "" && now.Sub(o.At) <= s.cfg.IdenticalRetryTimeout && !done[o.Token] && !slices.Contains(ask, o.Token) {
			ask = append(ask, o.Token)
		}
	}
	var verdicts map[string]tokenVerdict
	if len(ask) > 0 {
		var err error
		if verdicts, err = s.judgeTokens(ctx, ci, ask); err != nil {
			return err
		}
	}
	// good counts a result that says the rollups are right. A table that no log has the part in may still have it, with
	// the rows of an INSERT that the logs do not show: it dropped the re-send then. Only a whole view excludes that.
	good := func(o PartOrigin, result string) {
		if v, ok := verdicts[o.Token]; ok && !v.oneSet && (!v.logged || len(v.missing) > 0) {
			s.countUnchecked(ci, o.Token, "the logs do not show a rollup part of the token, nor that every INSERT with it had the same rows (heal: "+result+")", v.missing, o.times)
			return
		}
		s.cfg.Metrics.RollupHeals(result, 1)
	}
	topoNow := s.topology()
	var myHosts []string
	if ci.shard < len(topoNow.Replicas) {
		myHosts = topoNow.Replicas[ci.shard]
	}
	for _, o := range origins {
		if len(myHosts) > 0 && o.Host != "" && !contains(myHosts, o.Host) {
			continue // the same part name on another shard: not a part of this claim's shard
		}
		if v, ok := verdicts[o.Token]; ok && !done[o.Token] {
			switch {
			case len(v.other) > 0:
				done[o.Token] = true
				s.countOther(ci, o.Token, v)
				continue
			case len(v.unknown) > 0:
				s.countUnchecked(ci, o.Token, "no log names the creator of the part, and the logs do not show that every INSERT with the token had the same rows", v.unknown, nil)
				if len(v.missing) == 0 {
					done[o.Token] = true
					continue
				}
			case v.logged && len(v.missing) == 0:
				o.MVOK = true // every table has the part, also one that no log names the creator of
			}
		}
		if o.MVOK && !o.ViaMerge {
			if now.Sub(o.At) <= s.cfg.IdenticalRetryTimeout && !done["mv:"+o.Part+o.Host] {
				done["mv:"+o.Part+o.Host] = true
				good(o, HealMVOK) // the INSERT's materialized views pushed: nothing was short
			}
			continue
		}
		if o.Token == "" {
			continue // counted above, or a leaf of a merge whose pushes are logged
		}
		if now.Sub(o.At) > s.cfg.IdenticalRetryTimeout || done[o.Token] {
			continue // old: the normal replay of an old claim; nothing to heal
		}
		done[o.Token] = true
		ct, ok := parseClaimToken(o.Token)
		topo := s.topology()
		if o.MVOK && ok && ct.topic == s.cfg.Topic && ct.partition == ci.partition && ct.shards == topo.Shards {
			good(o, HealMVOK) // one of this partition's INSERTs inside a merge result: its pushes are logged
			continue
		}
		if o.ViaMerge && (!ok || ct.topic != s.cfg.Topic || ct.partition != ci.partition || o.MVOK) {
			continue // one of the many INSERTs inside a merge result, not this claim's, or pushed under another shard count
		}
		if !ok || ct.topic != s.cfg.Topic || ct.partition != ci.partition || ct.shards != topo.Shards || ct.units && ct.day != ci.day {
			s.healCount(ci, HealForeign, "token is not this sink's claim token, or of another shard count", o)
			continue
		}
		if ct.gen != gen && !s.cfg.Variant.HealOldGen {
			// R1: its deduplication record may be gone from one table and not another since the operator
			// deleted rows; what its rollups miss is the operator's to rebuild
			s.healCount(ci, HealOldGeneration, "the INSERT is of an older generation", o)
			continue
		}
		// Membership is proved in the original part itself: its rows, read by its name (it must not have
		// been merged, which hides which rows an INSERT carried), are the claim's rows. The sender's claim
		// may have skipped rows that were stored already, so the claim is not "the next o.Rows rows".
		var shardHosts []string
		if ci.shard < len(topo.Replicas) {
			shardHosts = topo.Replicas[ci.shard]
		}
		var prows []RawRow
		var answered []string
		reused := false
		denied, cause, err := s.healQuery(ctx, ci, "part_rows", func(ctx context.Context) error {
			var e error
			prows, answered, e = s.be.PartRows(ctx, ci.day, ci.partition, o.Block, shardHosts)
			if errors.Is(e, ErrBlockReused) {
				reused = true
				return nil
			}
			return e
		})
		if err != nil {
			return err
		}
		if denied {
			s.healCount(ci, HealNoLog, healDeniedDetail("the original part's rows", cause), o)
			continue
		}
		if reused {
			// a young INSERT of this partition whose pushes are not logged, but its block number holds another
			// partition's rows (numbers reused after the partition was emptied, or an identity the logs cannot
			// prove): it cannot be healed, and a skip would leave a possible shortfall uncounted
			s.healCount(ci, HealRowSet, "the block number holds another partition's rows: the INSERT's rows cannot be identified", o)
			continue
		}
		if int64(len(prows)) == o.Rows {
			for _, r := range prows {
				o.times = append(o.times, r.Time)
			}
		}
		if o.ViaMerge {
			// inside a merge result: only the INSERTs that hold rows of this resolve are its business
			mine := false
			for _, r := range prows {
				for _, it := range rem {
					if it.row.Offset == r.Offset && it.row.Time == r.Time {
						mine = true
					}
				}
			}
			if !mine && int64(len(prows)) == o.Rows {
				// an INSERT of this partition whose pushes are not logged, but none of its rows is in this
				// resolve (acknowledged earlier): this resolve cannot re-send it, and nobody else will look
				s.healCount(ci, HealNotInClaim, "an INSERT inside the merge result holds no row of this claim and its rollup parts are not logged", o)
				continue
			}
		}
		if int64(len(prows)) != o.Rows && o.ViaMerge {
			// the rows of that INSERT cannot be told apart in the merge result (merged before migration 0205)
			s.healCount(ci, HealMerged, "the stored part is a merge result without _block_number: the INSERT's rows cannot be identified", o)
			continue
		}
		if !s.allAnswered(ci, answered) || int64(len(prows)) != o.Rows {
			s.healCount(ci, HealRowSet, "the original part's rows are not what part_log says (a replica did not answer, or the row count differs)", o)
			continue
		}
		type ident struct{ o, t int64 }
		held := make(map[ident]*item, len(rem))
		for _, it := range rem {
			held[ident{it.row.Offset, it.row.Time}] = it
		}
		if ct.units {
			// membership by the cell and the unit: every row of the original part is in this claim's cell
			// (PartRows reads the partition and day) and carries the token's unit
			foreignUnit := false
			for _, r := range prows {
				if r.Gen != ct.gen || r.Unit != uint32(ct.n+1) {
					foreignUnit = true
				}
			}
			if foreignUnit {
				s.healCount(ci, HealRowSet, "the original part's rows do not carry the token's unit", o)
				continue
			}
		}
		var cand []*item
		allHeld := true
		for _, r := range prows {
			it := held[ident{r.Offset, r.Time}]
			if it == nil {
				allHeld = false
				break
			}
			cand = append(cand, it)
		}
		if !allHeld {
			s.healCount(ci, HealNotInClaim, "the original part holds rows this claim does not hold", o)
			continue
		}
		sort.Slice(cand, func(a, b int) bool { return cand[a].row.Offset < cand[b].row.Offset }) // the claim's order
		// first-offset tokens: the token's first row is the part's first row
		if !ct.units && (cand[0].row.Offset != ct.offset || cand[0].row.Time != ct.time) {
			s.healCount(ci, HealRowSet, "the token's first row is not the original part's first row", o)
			continue
		}
		lo := cand[0].row.Offset
		req := InsertRequest{Rows: rowsOf(cand), Token: o.Token, Shard: ci.shard, Partition: ci.partition, Day: ci.day}
		if ct.units {
			req.Gen, req.Unit = ct.gen, uint32(ct.n+1) // the original unit: the re-send is identical
		}
		// the re-send relies on raw still holding the record: for the time it may take, by age and by count
		if age := s.cfg.Now().Sub(o.At); age+s.cfg.IdenticalRetryTimeout+clockSkew > s.windowSpan() {
			s.healCount(ci, HealWindowShort, "the INSERT is "+age.Round(time.Second).String()+" old: its deduplication record may expire before the re-send ends", o)
			continue
		}
		if why := s.spanShort(ctx, ci.shard, s.cfg.Now().Sub(o.At)); why != "" {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			s.healCount(ci, HealWindowShort, why, o)
			continue
		}
		s.cfg.Log.Info("healing rollups: re-sending the identical INSERT of a stored part", "partition", ci.partition, "day", ci.day, "part", o.Part,
			"rows", len(cand), "first", lo, "token", o.Token)
		out, err := s.sendIdentical(ctx, ci, req, s.cfg.Now(), nil)
		if err != nil && out != sendDataErr && out != sendGaveUp {
			return err
		}
		if out != sendOK {
			s.healCount(ci, HealFailed, "the identical re-send did not succeed", o)
			continue
		}
		good(o, HealOK)
	}
	return nil
}

// judgeUnlogged: no log says which INSERT created this raw part (its server stopped before the log was flushed, or the
// INSERT hit its time limit between the commit and the log row). That proves nothing about the rollups. The part's rows
// name the token by their unit, and the INSERT by their fingerprint: if a logged INSERT had exactly these rows, the
// rollups are compared with it. That the logged INSERTs agree with each other is not enough, raw's may be missing among
// them. Whatever stays open is counted as unchecked. Many claims meet the part, inside a merge that holds their rows:
// it is judged once per process, for the verdict is about the token and not about the claim.
func (s *Sink) judgeUnlogged(ctx context.Context, ci claimInfo, o PartOrigin) (err error) {
	key := fmt.Sprintf("unlogged %d:%d:%d", ci.shard, ci.day, o.Block)
	if !s.firstTime(key) {
		return nil
	}
	defer func() {
		if err != nil {
			s.forget(key)
		}
	}()
	hosts := myHostsOf(s.topology(), ci.shard)
	var rows []RawRow
	denied, cause, err := s.healQuery(ctx, ci, "part_rows", func(ctx context.Context) error {
		var e error
		rows, _, e = s.be.PartRows(ctx, ci.day, ci.partition, o.Block, hosts)
		var other blockOfOther
		if errors.As(e, &other) {
			ci.partition = other.partition // another partition's INSERT in the same merge
			rows, _, e = s.be.PartRows(ctx, ci.day, ci.partition, o.Block, hosts)
		}
		if errors.Is(e, ErrBlockReused) {
			rows, e = nil, nil // rows of several partitions: no INSERT of this sink
		}
		return e
	})
	if err != nil {
		return err
	}
	open := func(token, why string, tables []string) error {
		s.countUnchecked(ci, token, "no log has the creation of a raw part ("+o.Unlogged+"), and "+why, tables, nil, "part", o.Part)
		return nil
	}
	if denied {
		return open("", healDeniedDetail("its rows", cause), nil)
	}
	set := make([]*Row, len(rows))
	for i, r := range rows {
		if r.Unit == 0 || r.Gen != rows[0].Gen || r.Unit != rows[0].Unit {
			set = nil
			break
		}
		set[i] = &Row{Partition: ci.partition, Offset: r.Offset, Time: r.Time, Exporter: r.Exporter}
	}
	if len(set) == 0 {
		return open("", "its rows do not name one INSERT", nil)
	}
	token := UnitToken(s.cfg.Topic, ci.partition, ci.day, rows[0].Gen, int(rows[0].Unit)-1, ci.shard, s.topology().Shards)
	var logs TokenLogs
	denied, cause, err = s.healQuery(ctx, ci, "token_logs", func(ctx context.Context) error {
		var e error
		logs, e = s.be.TokenLogs(ctx, []string{token}, 2*s.cfg.IdenticalRetryTimeout+time.Hour)
		return e
	})
	if err != nil {
		return err
	}
	if denied {
		return open(token, healDeniedDetail("the logs of its token", cause), nil)
	}
	l, want := logs.Tokens[token], rowSetOf(set)
	for _, q := range l.Inserts {
		if id, ok := ParseQueryID(q); ok && id.Rows == want {
			l.Raw = []string{q}
		}
	}
	v := l.judge(logs.Tables, s.allAnswered(ci, logs.Whole))
	switch {
	case v.raw == "":
		return open(token, "no logged INSERT of its token had its rows", logs.Tables)
	case len(v.other) > 0:
		s.countOther(ci, token, v)
	case len(v.missing)+len(v.unknown) > 0:
		return open(token, "none that shows whose rows these rollup tables have", append(v.missing, v.unknown...))
	default:
		s.cfg.Metrics.RollupHeals(HealMVOK, 1)
	}
	return nil
}

// healQuery runs a heal's read. Transient failures are retried like any other query; a config error
// (a missing grant, a replica the sink cannot identify) or a third failure only disables this heal: the
// heal is a repair, it must not block ingestion. cause is the error that made it give up.
func (s *Sink) healQuery(ctx context.Context, ci claimInfo, what string, f func(ctx context.Context) error) (denied bool, cause error, err error) {
	failures := 0
	err = s.withRetry(ctx, ci.partition, what, func(ctx context.Context) error {
		e := f(ctx)
		if e == nil {
			return nil
		}
		failures++
		// a grant that is missing, or a read that keeps failing, only gives up this heal (counted): the
		// repair of a rollup must never hold the ingestion of its partition
		if Classify(e) == ClassConfig || failures >= 3 {
			denied, cause = true, e
			return nil
		}
		return e
	})
	return denied, cause, err
}

// healDeniedDetail words why a heal read gave up: a replica the sink cannot identify, a missing grant
// (another config error), or a read that kept failing.
func healDeniedDetail(what string, cause error) string {
	var ie *IdentityError
	switch {
	case errors.As(cause, &ie):
		return "no_log: read failed, replica unidentified: " + what + " (" + ie.Error() + ")"
	case Classify(cause) == ClassConfig:
		return "no_log: read failed, grants: " + what + " not readable for the sink's user"
	case cause != nil:
		return "no_log: read failed: " + what + " (" + cause.Error() + ")"
	}
	return "no_log: read failed: " + what + " not readable"
}

func myHostsOf(t Topology, shard int) []string {
	if shard < len(t.Replicas) {
		return t.Replicas[shard]
	}
	return nil
}

func contains(l []string, x string) bool {
	for _, v := range l {
		if v == x {
			return true
		}
	}
	return false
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
