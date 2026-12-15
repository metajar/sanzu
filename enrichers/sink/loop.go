package sink

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"
)

// Log messages the alert annotations quote (prometheus/rules/sanzu-alerts.yaml; TestAlertsQuoteTheLogLines).
const (
	msgWaiting  = "claim is waiting"
	msgHoldPast = "claim holding past the visibility timeout"
)

type claimInfo struct {
	partition int32
	day       int
	shard     int
	plain     bool
}

type failure struct {
	it  *item
	err error
}

type lookupOut struct {
	hits     map[int64]bool
	complete bool
	at       time.Time
	units    unitView // the cell's committed units, from the same snapshot as hits (unit claims only; see ensureUnits)
	rawUnits []UnitPart
	counted  bool // units computed from rawUnits
	// keeperOK: Keeper was read just before this lookup, and every part it lists for the day partition
	// under any replica of the shard is covered by an Active part on a replica that answered this lookup:
	// no committed unit of the cell can be missing from it (down, lagging or unread replicas included)
	keeperOK bool
	// for the operator (the hold's ERROR): replicas of the shard that did not answer, and the parts Keeper
	// lists that no answering replica covers (keeper read only)
	silent   []string
	blockers []KeeperPart
	// dropped: replicas of the topology that did not answer and that Keeper no longer knows (every replica
	// under <zk>/replicas answered this lookup): SYSTEM DROP REPLICA removed them, they hold no committed
	// part, and they do not count against completeness (here and in confirm's detail answer)
	dropped []string
}

type sendOutcome int

const (
	sendOK sendOutcome = iota
	sendGaveUp
	sendDataErr
	sendStale
)

// withRetry runs f until it succeeds, with backoff, forever (only shutdown ends it).
func (s *Sink) withRetry(ctx context.Context, p int32, what string, f func(ctx context.Context) error) error {
	b := s.cfg.BackoffInitial
	for {
		rel, err := s.slot(ctx)
		if err != nil {
			return err
		}
		err = f(ctx)
		rel()
		if err == nil {
			// not clearBlocked: a query that succeeds inside a hold is no progress (the gauge is the
			// partition's continuous time without progress; it ends when rows resolve or the claim ends)
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		s.noteErr(p, what, err)
		if err := s.sleep(ctx, b); err != nil {
			return err
		}
		if b *= 2; b > s.cfg.BackoffMax {
			b = s.cfg.BackoffMax
		}
	}
}

func sortedOffsets(items []*item) []int64 {
	offs := make([]int64, len(items))
	for i, it := range items {
		offs[i] = it.row.Offset
	}
	sort.Slice(offs, func(a, b int) bool { return offs[a] < offs[b] })
	return offs
}

// lookup asks which rows of rem are stored (design 3.4), counts the cell's committed units (from the
// same snapshot: a unit committed after it cannot be counted while its rows are missing from hits) and
// reports whether every replica of the claim's shard answered.
func (s *Sink) lookup(ctx context.Context, ci claimInfo, rem []*item) (lookupOut, error) {
	return s.lookupK(ctx, ci, rem, false)
}

// lookupK: with keeper, Keeper's list of the shard's committed parts is read first (BEFORE the lookup: a
// part committed after it was listed is the lookup's to see, or a later unit's), then lookupOut.keeperOK.
func (s *Sink) lookupK(ctx context.Context, ci claimInfo, rem []*item, keeper bool) (lookupOut, error) {
	var kview KeeperView
	kread := false
	keeper = keeper || s.shardSilent(ci.shard) // a shard with a silent replica: Keeper decides completeness
	if keeper {
		err := s.withRetry(ctx, ci.partition, "keeper_parts", func(ctx context.Context) error {
			var e error
			kview, kread, e = s.be.KeeperParts(ctx, ci.day, ci.shard)
			return e
		})
		if err != nil {
			return lookupOut{}, err
		}
	}
	offs := sortedOffsets(rem)
	last := offs[len(offs)-1]
	if s.cfg.Variant.VerifyLastOnly {
		offs = []int64{last}
	}
	var res LookupResult
	err := s.withRetry(ctx, ci.partition, "lookup", func(ctx context.Context) error {
		t0 := s.cfg.Now()
		var e error
		res, e = s.be.Lookup(ctx, LookupQuery{Partition: ci.partition, Day: ci.day, Shard: ci.shard, Offsets: offs})
		s.cfg.Metrics.LookupSeconds(s.cfg.Now().Sub(t0).Seconds())
		return e
	})
	if err != nil {
		return lookupOut{}, err
	}
	s.cfg.Metrics.LookupRowsRead(res.RowsRead)
	out := lookupOut{hits: map[int64]bool{}, at: s.cfg.Now(), complete: true}
	for _, o := range res.Hits {
		out.hits[o] = true
	}
	if s.cfg.Variant.VerifyLastOnly && out.hits[last] {
		for _, it := range rem {
			out.hits[it.row.Offset] = true
		}
	}
	answered := map[string]bool{}
	for _, r := range res.Answered {
		answered[r] = true
	}
	topo := s.topology()
	if ci.shard < len(topo.Replicas) {
		for _, r := range topo.Replicas[ci.shard] {
			if !answered[r] {
				out.complete = false
				out.silent = append(out.silent, r)
				s.cfg.Metrics.ReplicaSkipped(r, 1)
			}
		}
	}
	if kread {
		// Every replica Keeper knows for the shard answered this lookup: the topology's replicas that did not
		// are unknown to Keeper (dropped). A replica holds committed parts only while it is under
		// <zk>/replicas, so the lookup read every replica that can hold one. Keeper's list was read before
		// the lookup: a replica added after it (re-created with the same name or new) has no part yet
		// that it did not fetch from a replica Keeper listed, or one committed after the read (a later
		// unit, met by the same rule on the next lookup).
		all := len(kview.Replicas) > 0
		for _, kr := range kview.Replicas {
			all = all && kr.Host != "" && answered[kr.Host]
		}
		if all && !out.complete {
			out.complete, out.dropped, out.silent = true, out.silent, nil
		}
		out.keeperOK = true
		for _, kp := range kview.Parts {
			covered := false
			for _, r := range kp.CoveredOn {
				covered = covered || answered[r]
			}
			if !covered {
				out.keeperOK = false
				out.blockers = append(out.blockers, kp)
			}
		}
	}
	// while a replica of the shard is silent, its lookups read Keeper first (to tell a dropped replica
	// from a down one); a lookup every replica answered ends that
	s.setShardSilent(ci.shard, len(out.silent) > 0 || len(out.dropped) > 0)
	out.rawUnits = res.Units
	return out, nil
}

// ensureUnits counts the lookup's units (commit evidence; may query PartStates) when a decision needs
// them: a claim whose rows are all confirmed by this lookup never does.
func (s *Sink) ensureUnits(ctx context.Context, ci claimInfo, lk *lookupOut) error {
	if lk.counted {
		return nil
	}
	u, err := s.countUnits(ctx, ci, lk.rawUnits)
	if err != nil {
		return err
	}
	lk.units, lk.counted = u, true
	return nil
}

// unitClaim: the claim takes a unit index (UnitToken). Rows mode keeps a row's own token.
func (s *Sink) unitClaim(ci claimInfo, rem []*item) bool {
	return !ci.plain && !(s.cfg.Mode == "rows" && rem[0].row.Token != "")
}

// confirm keeps only the hits that are committed parts with a matching
// time_received (3.4): present on >= 2 replicas, older than ConfirmAge, or
// listed in Keeper.
func (s *Sink) confirm(ctx context.Context, ci claimInfo, rem []*item, hits map[int64]bool, sent map[int64]bool, dropped []string) (confirmed map[int64]bool, vanished int, complete bool, young []string, err error) {
	// All of rem is asked, not only the hits: the detail answer is one snapshot, so that a
	// part that committed between the lookup and now cannot be seen for some rows only
	// (a claim would then start in the middle of it with another token).
	var offs, times []int64
	var hitOffs []int64
	for _, it := range rem {
		offs = append(offs, it.row.Offset)
		times = append(times, it.row.Time)
		if hits[it.row.Offset] {
			hitOffs = append(hitOffs, it.row.Offset)
		}
	}
	// The exporter is part of a row's identity (it is in the row's own JSON), so filtering the
	// primary key's second column by the claim's exporters cannot drop a stored copy of a claim row.
	// Any row without a usable exporter switches the filter off.
	exporters := distinctExporters(rem)
	var parts []PartHit
	var answered []string
	s.cfg.Metrics.DetailLookups(1)
	err = s.withRetry(ctx, ci.partition, "confirm", func(ctx context.Context) error {
		var e error
		parts, answered, e = s.be.Detail(ctx, LookupQuery{Partition: ci.partition, Day: ci.day, Shard: ci.shard, Offsets: offs, Times: times, Exporters: exporters})
		return e
	})
	if err != nil {
		return nil, 0, false, nil, err
	}
	// Part names repeat per shard (20261209_0_0_0 exists on every shard), so only the claim's own
	// shard's replicas may count: a same-named part elsewhere is another part, and must neither make a
	// part look present on two replicas nor stand in for a part that vanished.
	var shardHosts []string
	if topo := s.topology(); ci.shard < len(topo.Replicas) {
		shardHosts = topo.Replicas[ci.shard]
	}
	if len(shardHosts) > 0 {
		mine := parts[:0:0]
		for _, ph := range parts {
			if contains(shardHosts, ph.Replica) {
				mine = append(mine, ph)
			}
		}
		parts = mine
	}
	complete = true
	ans := map[string]bool{}
	for _, r := range answered {
		ans[r] = true
	}
	if topo := s.topology(); ci.shard < len(topo.Replicas) {
		for _, r := range topo.Replicas[ci.shard] {
			if !ans[r] && !contains(dropped, r) {
				complete = false
			}
		}
	}
	replicas := map[string]map[string]bool{} // part -> replicas holding it
	for _, ph := range parts {
		if replicas[ph.Part] == nil {
			replicas[ph.Part] = map[string]bool{}
		}
		replicas[ph.Part][ph.Replica] = true
	}
	wantTime := map[int64]int64{}
	for _, it := range rem {
		wantTime[it.row.Offset] = it.row.Time
	}
	out := map[int64]bool{}
	provenSet := map[string]bool{}
	var provenParts []string
	defer func() { s.addProven(ci, provenParts) }()
	youngSet := map[string]bool{}
	found := map[int64]bool{}
	for _, ph := range parts {
		found[ph.Offset] = true
		if ph.Time != wantTime[ph.Offset] {
			continue
		}
		if len(replicas[ph.Part]) >= 2 || ph.Age >= s.cfg.ConfirmAge || ph.InKeeper {
			out[ph.Offset] = true
			if !ci.plain && len(shardHosts) > 0 && !provenSet[ph.Part] {
				provenSet[ph.Part] = true
				provenParts = append(provenParts, ph.Part)
			}
			if !sent[ph.Offset] && ph.Age < s.cfg.IdenticalRetryTimeout && !youngSet[ph.Part] &&
				(len(shardHosts) == 0 || contains(shardHosts, ph.Replica)) { // part names repeat across shards
				youngSet[ph.Part] = true
				young = append(young, ph.Part)
			}
		}
	}
	// A hit the detail query cannot find again: the part was dropped (an unknown-outcome local
	// part), or its only holder went silent in between. Not knowing which, the caller waits.
	for _, o := range hitOffs {
		if !found[o] {
			vanished++
		}
	}
	return out, vanished, complete, young, nil
}

// tokenFor: the claim's token at unit index n (v: rows mode's :v suffix of a row's own token).
func (s *Sink) tokenFor(ci claimInfo, rem []*item, n, v int) string {
	if ci.plain {
		if s.cfg.Mode == "rows" && len(rem) == 1 {
			return rem[0].row.Token // "" unless the row has its own token
		}
		return ""
	}
	f := rem[0].row
	if s.cfg.Mode == "rows" && f.Token != "" {
		t := f.Token
		if v > 0 {
			t += ":v" + itoa(v)
		}
		return t
	}
	return UnitToken(s.cfg.Topic, ci.partition, ci.day, n, s.topology().Shards)
}

func itoa(v int) string {
	b := [20]byte{}
	i := len(b)
	for {
		i--
		b[i] = byte('0' + v%10)
		v /= 10
		if v == 0 {
			break
		}
	}
	return string(b[i:])
}

// sendIdentical re-sends the same INSERT until it returns OK. It gives up after
// IdenticalRetryTimeout (ClickHouse must still hold the dedup block for the
// identical retry to heal a rollup) and returns the data error for bad rows.
// qids (may be nil) collects the query id of every attempt.
func (s *Sink) sendIdentical(ctx context.Context, ci claimInfo, req InsertRequest, lookedUpAt time.Time, qids *[]string) (sendOutcome, error) {
	start := s.cfg.Now()
	b := s.cfg.BackoffInitial
	first := true
	for {
		rel, err := s.slot(ctx)
		if err != nil {
			return 0, err
		}
		if first && !lookedUpAt.IsZero() && s.cfg.Now().Sub(lookedUpAt) > s.cfg.MaxLookupAge {
			rel()
			return sendStale, nil // the lookup is too old for a new INSERT (waited for a slot)
		}
		first = false
		t0 := s.cfg.Now()
		req.QueryID = s.newQueryID()
		if qids != nil {
			*qids = append(*qids, req.QueryID)
		}
		err = s.be.Insert(ctx, req)
		rel()
		s.cfg.Metrics.Inserts(1)
		s.cfg.Metrics.InsertSeconds(s.cfg.Now().Sub(t0).Seconds())
		s.cfg.Metrics.InsertRows(len(req.Rows))
		if err == nil {
			return sendOK, nil // an OK is no progress either (it may have been deduplicated): see withRetry
		}
		if ctx.Err() != nil {
			return 0, ctx.Err()
		}
		if Classify(err) == ClassData {
			s.noteErr(ci.partition, "insert", err)
			return sendDataErr, err
		}
		s.noteErr(ci.partition, "insert", err)
		if s.cfg.Variant.NoIdenticalRetry {
			return sendGaveUp, err
		}
		if s.cfg.Now().Sub(start) >= s.cfg.IdenticalRetryTimeout {
			return sendGaveUp, err
		}
		if err := s.sleep(ctx, b); err != nil {
			return 0, err
		}
		if b *= 2; b > s.cfg.BackoffMax {
			b = s.cfg.BackoffMax
		}
		// the retry relies on every table still holding the first attempt's record (span.go)
		if why := s.spanShort(ctx, ci.shard); why != "" {
			if ctx.Err() != nil {
				return 0, ctx.Err()
			}
			s.cfg.Log.Warn("sink: an identical retry is not sent: a deduplication window may no longer hold the first attempt's record; the claim's rows are looked up instead (its rollups are counted unverified if they are found stored)",
				"partition", ci.partition, "day", ci.day, "shard", ci.shard, "token", req.Token, "why", why)
			return sendGaveUp, err
		}
	}
}

func (s *Sink) fetchesPending(ctx context.Context, ci claimInfo) (bool, error) {
	var pend bool
	err := s.withRetry(ctx, ci.partition, "replication_queue", func(ctx context.Context) error {
		var e error
		pend, e = s.be.FetchesPending(ctx, ci.day, ci.shard)
		return e
	})
	return pend, err
}

func without(items []*item, drop map[int64]bool) []*item {
	out := items[:0:0]
	for _, it := range items {
		if !drop[it.row.Offset] {
			out = append(out, it)
		}
	}
	return out
}

// resolve runs the loop of design 3.3 for one claim: afterwards every row is
// stored or returned as a failure.
func (s *Sink) resolve(ctx context.Context, ci claimInfo, items []*item) ([]failure, error) {
	rem := items
	m := s.cfg.Metrics
	var (
		ownOK       bool // an INSERT of this claim returned OK
		sent        = map[int64]bool{}
		lastSentN   int      // len(rem) at the last OK INSERT, until its effect was checked
		lastIdx     int      // unit index of that INSERT
		lastUnit    bool     // that INSERT took a unit index (else: rows mode's own token)
		lastQIDs    []string // its attempts' query ids
		idx         int      // unit index of the next INSERT (from the last lookup)
		noProg      int      // OKs at this position whose rows did not show up (reset by row progress)
		v           int      // rows mode: :v suffix of a row's own token
		holdSince   time.Time
		holdB       = s.cfg.BackoffInitial
		pendClear   bool      // the replication queue was found empty just before the next lookup
		unverified  bool      // gave up an identical retry: a rollup may be short if rows turn out stored
		settleSince time.Time // no progress, queue empty and complete since then (zero: not settling)
		vanishSince time.Time // a hit has been invisible with a complete view since (zero: none)
		freshOK     bool      // rows mode: an INSERT under a fresh :v token returned OK
		waitSince   time.Time // the claim has been holding or settling since (zero: not waiting)
		lastWarn    time.Time
		healDone    = map[string]bool{} // tokens whose heal was attempted in this resolve
		heldPast    bool                // a unit claim's hold passed the visibility timeout (logged once)
		wantKeeper  bool                // read Keeper's committed parts before each lookup (lookupOut.keeperOK)
		curKeeperOK bool                // the last lookup was vouched for by Keeper
		curSilent   []string            // the last lookup: replicas of the shard that did not answer
		curBlockers []KeeperPart        // the last lookup: Keeper's parts no answering replica covers
		lastWhy     string              // the last reason the claim waited (warnWait)
		noExpire    bool                // the current hold may not end by timeout (set by its caller)
		holdReason  = ReasonVisibility  // the gauge reason of the current hold (set by its caller)
	)
	// warnWait logs a claim that has been holding or settling for more than 30 s (counted from its
	// first wait): once, then at most every 5 min.
	warnWait := func(reason string) {
		lastWhy = reason
		now := s.cfg.Now()
		if waitSince.IsZero() {
			waitSince = now
		}
		if now.Sub(waitSince) < 30*time.Second || !lastWarn.IsZero() && now.Sub(lastWarn) < 5*time.Minute {
			return
		}
		lastWarn = now
		args := []any{"reason", reason, "partition", ci.partition, "day", ci.day, "shard", ci.shard, "first", rem[0].row.Offset,
			"rows", len(rem), "token", s.tokenFor(ci, rem, idx, v), "waiting", now.Sub(waitSince).Round(time.Second)}
		// what blocks it, as the last lookup saw it (parts: when that lookup read Keeper, which every lookup
		// of a shard with a silent replica does)
		if len(curSilent) > 0 {
			args = append(args, "silent_replicas", strings.Join(curSilent, ","))
		}
		if len(curBlockers) > 0 {
			args = append(args, "blocking_parts", blockersText(curBlockers))
		}
		s.cfg.Log.Warn(msgWaiting, args...)
	}
	// hold waits a backoff step before the next lookup (bounded by the visibility timeout); false: the
	// timeout passed, the caller goes on (counted).
	hold := func() (bool, error) {
		if holdSince.IsZero() {
			holdSince = s.cfg.Now()
		}
		if s.cfg.Now().Sub(holdSince) < s.cfg.VisibilityTimeout {
			s.setBlocked(ci.partition, holdReason)
			if err := s.sleep(ctx, holdB); err != nil {
				return false, err
			}
			if holdB *= 2; holdB > s.cfg.BackoffMax {
				holdB = s.cfg.BackoffMax
			}
			return true, nil
		}
		if s.unitClaim(ci, rem) && (ownOK || !curKeeperOK || noExpire) {
			// After an OK of its own, a unit claim never leaves a hold by guessing: every way on from here
			// (a new index, a ghost, rows treated as not stored) can store its rows a second time when the
			// evidence it waited for is missing. It holds until the evidence comes (a stall, alerted on;
			// never a duplicate). Before any OK the claim may go on once Keeper vouches for its lookup (no
			// committed part of the day sits only where the lookup did not read): its INSERT lands on the
			// index of a view that misses nothing. Without that, a unit the view missed is fenced only by its
			// deduplication record, which may expire while its replica is down (window 1 h).
			keeperAsked := wantKeeper
			wantKeeper = true
			if !heldPast && keeperAsked { // logged on a lookup that read Keeper: it names what blocks the claim
				heldPast = true
				why := lastWhy
				if why == "" {
					why = "visibility"
				}
				advice := ": it waits for the replicas and parts named here rather than risk a duplicate; bring them back, or drop a lost replica (SYSTEM DROP REPLICA on a surviving one)"
				if strings.HasPrefix(why, "window_edge") {
					advice = ": it waits until the deduplication record of its index is gone from raw and every rollup (or held by all), rather than store its rows in one table and not another; it clears as the windows move on with new INSERTs on the shard, on a shard without them once raw and every rollup have held the same records for a cleanup period (5 min), or when the replicas named in the reason answer again"
				}
				s.cfg.Log.Error(msgHoldPast+advice,
					"partition", ci.partition, "day", ci.day, "shard", ci.shard, "first", rem[0].row.Offset, "rows", len(rem),
					"held", s.cfg.Now().Sub(holdSince).Round(time.Second), "reason", why,
					"silent_replicas", strings.Join(curSilent, ","), "blocking_parts", blockersText(curBlockers))
			}
			s.setBlocked(ci.partition, holdReason)
			if err := s.sleep(ctx, s.cfg.BackoffMax); err != nil {
				return false, err
			}
			return true, nil
		}
		m.UnverifiedBlocks(1)
		holdSince = time.Time{}
		holdB = s.cfg.BackoffInitial
		return false, nil
	}
	// giveUp ends the claim with its rows treated as stored (consult B): an INSERT of this claim
	// created a part (the server logs say so; rows mode: a fresh :v token) and its rows never showed up
	// in their cell, so the rows' stored identity differs from the one claimed. Inserting again would
	// only add copies.
	giveUp := func(verdict createdVerdict) {
		m.UnverifiedBlocks(1)
		s.cfg.Log.Error("claim not visible after repeated OK inserts: giving up re-inserting, rows treated as stored; check that the rows carry their own kafka_partition/kafka_offset/time_received",
			"partition", ci.partition, "day", ci.day, "first", rem[0].row.Offset, "rows", len(rem), "index", lastIdx, "insert", verdict.String())
	}
	// awaitVerdict asks the server logs whether one of our INSERT attempts created a raw part. Unknown
	// (part_log not readable, not flushed yet, the inserting replica not answering) never ends a claim:
	// the claim holds (blocked, warned) and asks again until the logs say created or deduplicated.
	awaitVerdict := func() (createdVerdict, error) {
		b := s.cfg.BackoffInitial
		for warned := false; ; warned = true {
			verdict, err := s.insertCreated(ctx, ci, lastQIDs)
			if err != nil || verdict != createdUnknown {
				return verdict, err
			}
			if !warned {
				s.cfg.Log.Warn("claim holds: the server logs cannot say whether its INSERT created a part (system.part_log column error readable by the sink's user? part_log and query_log enabled?)",
					"partition", ci.partition, "day", ci.day, "first", rem[0].row.Offset, "rows", len(rem), "index", lastIdx)
			}
			warnWait("insert outcome unknown")
			s.setBlocked(ci.partition, ReasonVisibility)
			if err := s.sleep(ctx, b); err != nil {
				return createdUnknown, err
			}
			if b *= 2; b > s.cfg.BackoffMax {
				b = s.cfg.BackoffMax
			}
		}
	}
	// ghostBump counts an OK without progress after a settle (a deduplication record without rows, or
	// one taken while we settled): per claim (logged when the claim ends) and in total
	// (sanzu_sink_ghost_bumps_total, SanzuSinkGhostClimb).
	var ghostBumps int
	var ghostSince time.Time
	ghostBump := func() {
		if ghostBumps == 0 {
			ghostSince = s.cfg.Now()
		}
		ghostBumps++
		if gm, ok := m.(GhostMetrics); ok {
			gm.GhostBumps(1)
		}
	}
	defer func() {
		if ghostBumps > 0 {
			s.cfg.Log.Warn("claim climbed deduplication records without rows (ghosts: rows deleted or a partition dropped inside the deduplication window)",
				"partition", ci.partition, "day", ci.day, "shard", ci.shard, "ghosts", ghostBumps, "stall", s.cfg.Now().Sub(ghostSince).Round(time.Second))
		}
	}()
	for len(rem) > 0 {
		var lk lookupOut
		if !ci.plain {
			var err error
			lk, err = s.lookupK(ctx, ci, rem, wantKeeper)
			if err != nil {
				return nil, err
			}
			curKeeperOK, curSilent, curBlockers = lk.keeperOK, lk.silent, lk.blockers
			hits := lk.hits
			// rows the lookup found that the detail query found too but could not confirm (a part on one
			// replica, young, not in Keeper, or one whose committed copy it could not see)
			unconfirmed := 0
			s.cfg.Log.Debug("lookup", "p", ci.partition, "first", rem[0].row.Offset, "n", len(rem), "hits", len(hits), "complete", lk.complete, "ownOK", ownOK, "unitParts", len(lk.rawUnits))
			// No fast path for hits seen on >= 2 replicas: after two unknown-outcome INSERTs on two
			// replicas each holds its own uncommitted local part of the same token (design 2.2;
			// property test seed 1894 loses rows when such hits are trusted).
			if len(hits) > 0 && !s.cfg.Variant.NoConfirm {
				var vanished int
				var detailComplete bool
				nhits := len(hits)
				var young []string
				seenAt := s.cfg.Now() // a part's age is judged at this moment: the heal's own waits must not age it out
				if hits, vanished, detailComplete, young, err = s.confirm(ctx, ci, rem, hits, sent, lk.dropped); err != nil {
					return nil, err
				}
				for o := range lk.hits {
					if !hits[o] {
						unconfirmed++
					}
				}
				unconfirmed -= vanished // not found again: handled below (settle, then not stored)
				if len(young) > 0 {
					if err := s.healStored(ctx, ci, rem, young, healDone, seenAt); err != nil {
						return nil, err
					}
				}
				if len(hits) < nhits && !detailComplete {
					// "not stored" rests on a view without a silent replica: treat like an
					// incomplete lookup (a committed part may sit only there)
					lk.complete = false
				}
				s.cfg.Log.Debug("confirm", "p", ci.partition, "confirmed", len(hits), "vanished", vanished)
				if vanished == 0 {
					vanishSince = time.Time{}
				}
				if vanished > 0 {
					warnWait("a row the lookup reports could not be found again (replica went silent, part dropped, or another row has this identity)")
					// With every replica answering and nothing queued for the day partition, a hit the
					// detail query cannot find is gone (a dropped local part) or was never this row (a
					// different row with the same identity: another time_received or exporter). Waiting
					// the visibility timeout for it would wedge the partition; after a settle the
					// claim goes on and the rows are stored under their own token.
					silent := !lk.complete || !detailComplete
					pend := false
					if !silent {
						var perr error
						if pend, perr = s.fetchesPending(ctx, ci); perr != nil {
							return nil, perr
						}
					}
					if !silent && !pend && s.cfg.Settle > 0 && !s.cfg.Variant.NoSettle {
						if vanishSince.IsZero() {
							vanishSince = lk.at
							m.Settles(1)
						}
						if wait := s.cfg.Settle - lk.at.Sub(vanishSince); wait > 0 {
							if err := s.sleep(ctx, wait); err != nil {
								return nil, err
							}
							continue
						}
						m.ForeignOffsets(vanished) // not sanzu_sink_unverified_blocks_total: that one pages as 'possible duplicate'
						s.cfg.Log.Warn("a lookup hit stayed invisible with every replica answering and nothing queued: another row holds this identity (or its part is gone); the claim's own row is treated as not stored", "partition", ci.partition, "day", ci.day, "first", rem[0].row.Offset, "offsets", vanished)
						vanishSince = time.Time{}
						vanished = 0
					}
				}
				if vanished > 0 {
					again, err := hold()
					if err != nil {
						return nil, err
					}
					if again {
						continue // look up again: the hit is either gone for good or its holder is silent
					}
				}
			}
			if len(hits) > 0 {
				ins, already := 0, 0
				for _, it := range rem {
					if hits[it.row.Offset] {
						if sent[it.row.Offset] {
							ins++
						} else {
							already++
						}
					}
				}
				m.Rows("inserted", ins)
				m.Rows("already_stored", already)
				if unverified {
					m.RollupsUnverified(1)
					unverified = false
				}
				// Progress: the evidence about the old position (rows mode's :v counter and fresh OK, the
				// OKs whose rows did not show up) belongs to it.
				v, freshOK, noProg = 0, false, 0
				rem = without(rem, hits)
				holdSince = time.Time{}
				s.clearBlocked(ci.partition) // progress: rows of the claim resolved
			}
			if len(rem) == 0 {
				break
			}
			unit := s.unitClaim(ci, rem)
			if unit {
				if err := s.ensureUnits(ctx, ci, &lk); err != nil {
					return nil, err
				}
				idx = s.index(ci, lk.units)
			}
			noProgress := ownOK && lastSentN > 0 && len(rem) >= lastSentN
			if noProgress && lastUnit && unit && (unconfirmed > 0 || !lk.complete) {
				// Count and confirm must agree before an OK without progress is read as lost (to another
				// writer's INSERT, or to a ghost): a unit counted from commit evidence whose rows the detail
				// query cannot confirm (a replica stopped answering between the two queries, or the committed
				// part is not Active where the detail query looked) may be our own INSERT, and a new index
				// would store its rows again (property seeds 16196, 29937). Hold until they agree.
				warnWait("visibility: own rows found but not confirmed, or a replica did not answer")
				again, err := hold()
				if err != nil {
					return nil, err
				}
				if again {
					continue // lastSentN is kept: the no-progress verdict is re-evaluated
				}
			}
			if noProgress && lastUnit && unit && idx > lastIdx {
				// None of our rows showed up, but the cell has more committed units than our index: the
				// index was used by another writer's INSERT (ours was deduplicated). Go on at the new
				// count. Unless it was our own INSERT whose rows are stored under another identity
				// (offsets that differ from the metadata): from the second such OK on, the server logs
				// decide (consult B, CE4).
				noProg++
				m.ClaimsLost(1)
				if noProg >= 2 {
					verdict, err := awaitVerdict()
					if err != nil {
						return nil, err
					}
					if verdict == createdYes {
						giveUp(verdict)
						rem = nil
						break
					}
				}
				noProgress = false
				lastSentN = 0
				settleSince = time.Time{}
			}
			if !noProgress {
				settleSince = time.Time{}
			}
			if ownOK && lastSentN > 0 && !noProgress {
				m.ClaimsLost(1) // a shorter winner took the token
				lastSentN = 0
			}
			if unit && lk.units.gap {
				// a unit's part could not be judged (gone since the lookup, or its replica did not answer):
				// the count is unknown, and an undercount is only safe inside the deduplication window
				warnWait("visibility: a unit's commit evidence is missing")
				again, err := hold()
				if err != nil {
					return nil, err
				}
				if again {
					continue
				}
			}
			if noProgress || !lk.complete {
				// Either our OK INSERT stored nothing we can see (a winner took the token), or a
				// replica did not answer: a committed part may sit only on a silent replica, and
				// a claim with another first offset would store its rows again. A live replica
				// with GET_PART entries for the day partition says such a part exists. The queue
				// is read BEFORE the lookup that is acted on (a part that was pending when we
				// asked is visible, or still pending, by the time of the next lookup).
				pend := false
				if pendClear {
					pendClear = false
				} else {
					var err error
					if pend, err = s.fetchesPending(ctx, ci); err != nil {
						return nil, err
					}
					if !pend {
						pendClear = true
						continue // look up again, now that nothing is pending
					}
				}
				if pend || noProgress && !lk.complete {
					settleSince = time.Time{}
					warnWait("visibility: replicas missing or parts still being fetched")
					again, err := hold()
					if err != nil {
						return nil, err
					}
					if again {
						continue // lastSentN is kept: the no-progress verdict is re-evaluated
					}
					s.cfg.Log.Error("claim unverified after visibility timeout: possible duplicate", "partition", ci.partition, "day", ci.day, "first", rem[0].row.Offset)
					if noProgress && !(lastUnit && unit) {
						v++ // rows mode only: a unit claim never gets here after an OK (hold never times out), and a
						// ghost is never recorded without the settle and Keeper's word
					}
				} else if noProgress {
					// The winner's part is not visible and nothing is queued. Not yet proof that it is
					// gone: it may be committed in Keeper but not Active on its replica, with the other
					// replicas not having queued it. Require the verdict to hold across lookups at
					// least Settle apart.
					if s.cfg.Settle > 0 && !s.cfg.Variant.NoSettle {
						if settleSince.IsZero() {
							settleSince = lk.at
							m.Settles(1)
							wantKeeper = lastUnit && unit // the lookup that ends the settle reads Keeper first
						}
						// measured between lookups (lk.at), not by the clock: a stall between the check and
						// the first lookup must not count as a verdict that held
						wait := s.cfg.Settle - lk.at.Sub(settleSince)
						s.cfg.Log.Debug("settle", "p", ci.partition, "first", rem[0].row.Offset, "wait", wait)
						if wait > 0 {
							warnWait("settle: own INSERT acknowledged but the rows are not visible (index used without rows, or the row's identity differs from the one looked up)")
							if err := s.sleep(ctx, wait); err != nil {
								return nil, err
							}
							pendClear = false
							continue // lastSentN is kept: lookup and queue check again
						}
						settleSince = time.Time{}
					}
					if lastUnit && unit && !lk.keeperOK {
						// No ghost without Keeper's word: a committed part of the day that no replica read
						// by this lookup holds (its replica down or unread, Active nowhere yet) may be the
						// unit at our index, holding our rows. Hold until every committed part is readable.
						if !wantKeeper {
							wantKeeper = true
							continue
						}
						warnWait("visibility: Keeper lists a committed part of the day that no replica read by the lookup holds")
						if _, err := hold(); err != nil {
							return nil, err
						}
						continue
					}
					if lastUnit && unit {
						// Settled: neither our rows nor a unit at our index showed up. The index is used
						// without rows (a ghost: its deduplication record outlived its part), or our own
						// INSERT stored the rows outside this cell. The first time, take the next index;
						// from the second time on (an index we bumped to), the server logs decide: our
						// INSERT created a part: give up (consult B); it was deduplicated: another ghost,
						// climb on; the logs cannot say: hold until they can (never treated as stored).
						noProg++
						if noProg >= 2 {
							verdict, err := awaitVerdict()
							if err != nil {
								return nil, err
							}
							if verdict == createdYes {
								giveUp(verdict)
								rem = nil
								break
							}
						}
						m.ClaimsLost(1)
						s.addGhost(ci, lastIdx)
						ghostBump()
						idx = s.index(ci, lk.units)
					} else {
						if freshOK {
							// rows mode: an INSERT under a fresh :v token returned OK and, after a settle, the
							// rows are still entirely invisible: it is the lookup that cannot find them.
							giveUp(createdUnknown)
							rem = nil
							break
						}
						m.ClaimsLost(1)
						v++
					}
				}
			}
			lastSentN = 0
		}

		unit := !ci.plain && s.unitClaim(ci, rem)
		if unit && s.skipsGhost(ci, lk.units, idx) && !(lk.complete && lk.keeperOK) {
			// the index passes over a cached ghost: only on a lookup that read every committed part
			if !wantKeeper {
				wantKeeper = true
				continue
			}
			warnWait("visibility: the index passes a cached deduplication record without rows, and Keeper lists a committed part the lookup did not read, or a replica did not answer")
			// this hold has no way on by timeout (the send it guards is the one that needs the evidence):
			// it never counts an unverified block, it waits
			noExpire = true
			_, err := hold()
			noExpire = false
			if err != nil {
				return nil, err
			}
			continue
		}
		if unit {
			// the window-edge guard: an index an earlier INSERT used is sent only when every table holds
			// its record or none does (window.go); it never ends by timeout
			why, err := s.windowGate(ctx, ci, idx, s.tokenFor(ci, rem, idx, v))
			if err != nil {
				return nil, err
			}
			if why != "" {
				warnWait(why)
				noExpire, holdReason = true, ReasonWindowEdge
				_, err := hold()
				noExpire, holdReason = false, ReasonVisibility
				if err != nil {
					return nil, err
				}
				continue
			}
		}
		req := InsertRequest{Rows: rowsOf(rem), Token: s.tokenFor(ci, rem, idx, v), Shard: ci.shard, Partition: ci.partition, Day: ci.day}
		if unit {
			req.Unit = uint32(idx + 1)
			s.windowSent(ci, idx)
		}
		s.cfg.Log.Debug("send", "p", ci.partition, "token", req.Token, "n", len(rem), "first", rem[0].row.Offset, "last", rem[len(rem)-1].row.Offset)
		var qids []string
		out, err := s.sendIdentical(ctx, ci, req, lk.at, &qids)
		if err != nil && out != sendDataErr && out != sendGaveUp {
			return nil, err
		}
		switch out {
		case sendOK:
			ownOK = true
			// evidence for exactly this rem (overwritten by every OK, cleared when rem shrinks)
			freshOK = !unit && v > 0
			lastIdx, lastUnit, lastQIDs = idx, unit, qids
			for _, it := range rem {
				sent[it.row.Offset] = true
			}
			if ci.plain {
				m.Rows("inserted", len(rem))
				rem = nil
			} else {
				lastSentN = len(rem)
			}
		case sendStale:
			continue
		case sendGaveUp:
			unverified = !s.cfg.Variant.NoIdenticalRetry // the broken variant does not even notice
		case sendDataErr:
			if ci.plain {
				return s.bisect(ctx, ci, rem, err)
			}
			// a data error may come from a materialized view after the raw part committed
			lk, lerr := s.lookupComplete(ctx, ci, rem)
			if lerr != nil {
				return nil, lerr
			}
			stored := lk.hits
			if len(stored) > 0 && !s.cfg.Variant.NoConfirm {
				var cerr error
				if stored, _, _, _, cerr = s.confirm(ctx, ci, rem, stored, nil, lk.dropped); cerr != nil {
					return nil, cerr
				}
			}
			if len(stored) > 0 {
				m.RollupsUnverified(1)
				m.Rows("inserted", len(stored))
				rem = without(rem, stored)
				continue
			}
			// the halves go through this loop again, with their own lookups and indices (a failed
			// INSERT used no index)
			return s.bisect(ctx, ci, rem, err)
		}
	}
	return nil, nil
}

func rowsOf(items []*item) []*Row {
	rs := make([]*Row, len(items))
	for i, it := range items {
		rs[i] = it.row
	}
	return rs
}

// lookupComplete looks up until every replica of the shard answers (bounded by
// the visibility timeout) so that "nothing stored" is trustworthy.
func (s *Sink) lookupComplete(ctx context.Context, ci claimInfo, rem []*item) (lookupOut, error) {
	start := s.cfg.Now()
	b := s.cfg.BackoffInitial
	for {
		lk, err := s.lookup(ctx, ci, rem)
		if err != nil {
			return lk, err
		}
		if len(lk.hits) > 0 || lk.complete || s.cfg.Now().Sub(start) >= s.cfg.VisibilityTimeout {
			return lk, nil
		}
		s.setBlocked(ci.partition, ReasonVisibility)
		if err := s.sleep(ctx, b); err != nil {
			return lk, err
		}
		if b *= 2; b > s.cfg.BackoffMax {
			b = s.cfg.BackoffMax
		}
	}
}

// bisect splits a claim that ClickHouse rejected for its data (nothing of it is
// stored) until the single bad rows are left (about 2*log2(n) INSERTs per bad row).
func (s *Sink) bisect(ctx context.Context, ci claimInfo, rem []*item, cause error) ([]failure, error) {
	if len(rem) == 1 {
		s.cfg.Metrics.Rows("dlq", 1)
		return []failure{{it: rem[0], err: cause}}, nil
	}
	mid := len(rem) / 2
	f1, err := s.resolve(ctx, ci, rem[:mid])
	if err != nil {
		return nil, err
	}
	f2, err := s.resolve(ctx, ci, rem[mid:])
	if err != nil {
		return nil, err
	}
	return append(f1, f2...), nil
}

var errShutdown = errors.New("sink: shutting down")

func distinctExporters(rem []*item) []string {
	seen := map[string]bool{}
	var out []string
	for _, it := range rem {
		e := it.row.Exporter
		if e == "" {
			return nil
		}
		if !seen[e] {
			seen[e] = true
			out = append(out, e)
		}
	}
	sort.Strings(out)
	return out
}

// blockersText: "part (listed by r1,r2); ..." for the hold's ERROR, at most 20 parts.
func blockersText(ps []KeeperPart) string {
	var b strings.Builder
	for i, p := range ps {
		if i == 20 {
			fmt.Fprintf(&b, "; +%d more", len(ps)-i)
			break
		}
		if i > 0 {
			b.WriteString("; ")
		}
		by := strings.Join(p.ListedBy, ",")
		if by == "" {
			by = "no replica"
		}
		fmt.Fprintf(&b, "%s (listed by %s)", p.Name, by)
	}
	return b.String()
}
