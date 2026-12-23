package sink

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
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
	// gen: the highest generation a replica showed. genWhy: why nothing may be sent under it yet ("": it may)
	gen     uint32
	genWhy  string
	genFrom time.Time // from when on gen could be used: no INSERT under it was sent before (zero or 1970: not known)
	// anyAnswered: a replica of the claim's shard answered; answered: who did, on any shard
	anyAnswered bool
	answered    map[string]bool
	// keeperOK: Keeper was read (keeperRead) just before this lookup, and every part it lists for the day partition
	// under any replica of the shard is covered by an Active part on a replica that answered this lookup:
	// no committed unit of the cell can be missing from it (down, lagging or unread replicas included)
	keeperRead, keeperOK bool
	// elsewhere: the view of another shard, where rows of the claim may lie, misses something (the same test). So
	// while all replicas of one shard are silent, no shard stores anything: without that shard's answer "not stored"
	// is not known. The partition's offsets could not be committed anyway: each block has rows of every shard
	elsewhere bool
	// for the operator (the hold's ERROR): replicas that did not answer, and the parts Keeper
	// lists that no answering replica covers (keeper read only)
	silent   []string
	blockers []KeeperPart
	// dropped: replicas of the topology that did not answer and that Keeper no longer knows (every replica
	// under <zk>/replicas answered this lookup): SYSTEM DROP REPLICA removed them, they hold no committed
	// part, and they do not count against completeness
	dropped []string
}

type sendOutcome int

const (
	sendOK sendOutcome = iota
	sendGaveUp
	sendDataErr
	sendStale
	sendLost // not sent again: another writer's rows hold the unit (owner_check.go)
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
	// A row can lie on another shard than its own: the shard count or a weight changed after it was stored. So "not
	// stored" needs the same completeness there (out.elsewhere); units and gens stay the claim's shard's business.
	topo := s.topology()
	others := map[int]KeeperView{} // of other shards with a silent replica: Keeper's list, read before the lookup too
	for sh := range topo.Replicas {
		if sh == ci.shard || ci.shard >= len(topo.Replicas) || !s.shardSilent(sh) {
			continue
		}
		err := s.withRetry(ctx, ci.partition, "keeper_parts", func(ctx context.Context) error {
			v, ok, e := s.be.KeeperParts(ctx, ci.day, sh)
			if e == nil && ok {
				others[sh] = v
			}
			return e
		})
		if err != nil {
			return lookupOut{}, err
		}
	}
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
	out.answered = answered
	out.anyAnswered = len(answered) > 0
	if ci.shard < len(topo.Replicas) {
		out.anyAnswered = false
		for _, r := range topo.Replicas[ci.shard] {
			if answered[r] {
				out.anyAnswered = true
			} else {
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
		// A shard none of whose replicas answered is unknown, not empty: whoever listed Keeper's parts for it
		// (no replica, or one that stopped answering) vouches for nothing.
		out.keeperRead = true
		out.blockers = notCovered(kview, answered)
		out.keeperOK = out.anyAnswered && len(kview.Replicas) > 0 && len(out.blockers) == 0
	}
	// while a replica of the shard is silent, its lookups read Keeper first (to tell a dropped replica
	// from a down one); a lookup every replica answered ends that
	s.setShardSilent(ci.shard, len(out.silent) > 0 || len(out.dropped) > 0)
	for sh, reps := range topo.Replicas {
		if sh == ci.shard || ci.shard >= len(topo.Replicas) {
			continue
		}
		var silent []string
		for _, r := range reps {
			if !answered[r] {
				silent = append(silent, r)
			}
		}
		s.setShardSilent(sh, len(silent) > 0)
		if len(silent) == 0 {
			continue
		}
		v, read := others[sh]
		blockers := notCovered(v, answered)
		if !read || len(silent) == len(reps) || len(v.Replicas) == 0 || len(blockers) > 0 {
			out.elsewhere = true
			out.silent = append(out.silent, silent...)
			out.blockers = append(out.blockers, blockers...)
		}
	}
	out.rawUnits = res.Units
	out.gen, out.genFrom, out.genWhy = s.generation(res.Gens)
	return out, nil
}

// notCovered: the parts Keeper lists that no replica that answered covers.
func notCovered(v KeeperView, answered map[string]bool) (out []KeeperPart) {
	for _, kp := range v.Parts {
		if !slices.ContainsFunc(kp.CoveredOn, func(r string) bool { return answered[r] }) {
			out = append(out, kp)
		}
	}
	return out
}

// generation (R1) returns the highest generation the replicas show, from when on it could be used (the earliest
// usable_from they show for it; zero or 1970: not known) and why nothing may be sent under it yet.
func (s *Sink) generation(gens []ReplicaGen) (g uint32, from time.Time, why string) {
	for _, r := range gens {
		g = max(g, r.Gen)
	}
	first := true
	for _, r := range gens {
		if r.Gen != g {
			continue
		}
		if first || r.UsableFrom.Before(from) {
			first, from = false, r.UsableFrom
		}
		if r.Now.Before(r.UsableFrom) {
			why = fmt.Sprintf("generation %d may be used from %s on (sanzu.sink_generation.usable_from), %s shows %s",
				g, r.UsableFrom.UTC().Format(time.RFC3339), r.Replica, r.Now.UTC().Format(time.RFC3339))
		}
	}
	// a generation this process has seen stays the lowest it uses: the replicas that show it may be silent now
	for {
		seen := s.genSeen.Load()
		if g < seen {
			return seen, time.Time{}, fmt.Sprintf("generation %d was in use, the replicas that answered show only %d (sanzu.sink_generation)", seen, g)
		}
		if g == seen || s.genSeen.CompareAndSwap(seen, g) {
			return g, from, why
		}
	}
}

// ensureUnits counts the lookup's units (commit evidence; may query PartStates) when a decision needs
// them: a claim whose rows are all confirmed by this lookup never does.
func (s *Sink) ensureUnits(ctx context.Context, ci claimInfo, lk *lookupOut) error {
	if lk.counted {
		return nil
	}
	u, err := s.countUnits(ctx, ci, lk.rawUnits, lk.gen)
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

// sentRow: a row for which an INSERT under the unit returned OK. The OK may be that of an INSERT deduplicated
// against another writer's, with other rows: only a row that is stored under this very unit is ours. One stored
// under another unit came from another writer, and its rollups have to be looked at (healStored).
type sentRow struct {
	offset    int64
	gen, unit uint32
}

// confirmation is what the detail query says about a lookup's hits.
type confirmation struct {
	hits     map[int64]bool // the rows that are stored
	vanished []int64        // hits the detail query did not find
	openOnly []int64        // hits it found only in parts without evidence (unconfirmed, elsewhere)
	complete bool           // every replica that answered the lookup answered it too
	ours     map[int64]bool // those of hits that are stored under a unit this claim got an OK for
	// young: per shard, the parts of hits that are not ours, young enough to heal
	young map[int][]string
	// elsewhere: parts on other shards that hold rows of the claim without evidence that they are committed. No
	// token of the claim fences them: it waits until they are committed or gone
	elsewhere []string
	// unplaced: replicas in no shard of the topology that hold rows of the claim (the sink's topology is out of date):
	// neither stored nor missing
	unplaced []string
	// awaited: the rows that are only in such parts (elsewhere, unplaced)
	awaited []int64
	// unconfirmed: the parts that hold rows of the claim without evidence that they are committed
	unconfirmed []string
	// stale: those of them older than ConfirmAge (see confirm)
	stale []string
}

// confirm keeps only the hits that are committed parts with a matching
// time_received (3.4): present on >= 2 replicas or listed in Keeper. Age is no
// evidence: an INSERT that lost Keeper in its commit leaves an Active part on one
// replica, which stays while Keeper is away and is detached once it is back. A part
// older than ConfirmAge without evidence is stale: the claim waits until it is
// listed or gone, because its token may no longer fence the rows.
// A committed copy on any shard counts: the shard count or a weight may have changed since the row was stored. Part
// names repeat across shards (20261209_0_0_0 exists on each), so the evidence is kept by shard and part name.
// sent: what INSERTs of this claim returned OK for.
func (s *Sink) confirm(ctx context.Context, ci claimInfo, rem []*item, lk lookupOut, sent map[sentRow]bool) (cf confirmation, err error) {
	hits := lk.hits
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
	asked := s.cfg.Now()
	err = s.withRetry(ctx, ci.partition, "confirm", func(ctx context.Context) error {
		var e error
		parts, answered, e = s.be.Detail(ctx, LookupQuery{Partition: ci.partition, Day: ci.day, Shard: ci.shard, Offsets: offs, Times: times, Exporters: exporters})
		return e
	})
	if err != nil {
		return cf, err
	}
	type shardPart struct {
		shard int
		part  string
	}
	topo := s.topology()
	known := len(myHostsOf(topo, ci.shard)) > 0 // else no replica is known: everything is the claim's shard
	shardOf := map[string]int{}
	for sh, reps := range topo.Replicas {
		for _, r := range reps {
			shardOf[r] = sh
		}
	}
	// keyOf: ok is false for a replica of no known shard
	keyOf := func(ph PartHit) (k shardPart, ok bool) {
		if !known {
			return shardPart{ci.shard, ph.Part}, true
		}
		sh, ok := shardOf[ph.Replica]
		return shardPart{sh, ph.Part}, ok
	}
	cf.complete = true
	ans := map[string]bool{}
	for _, r := range answered {
		ans[r] = true
	}
	if known {
		for r := range shardOf {
			if !ans[r] && lk.answered[r] { // one silent already then is the lookup's to judge (Keeper, dropped)
				cf.complete = false
			}
		}
	}
	replicas := map[shardPart]map[string]bool{} // part -> replicas holding it
	for _, ph := range parts {
		k, ok := keyOf(ph)
		if !ok {
			continue
		}
		if replicas[k] == nil {
			replicas[k] = map[string]bool{}
		}
		replicas[k][ph.Replica] = true
	}
	wantTime := map[int64]int64{}
	for _, it := range rem {
		wantTime[it.row.Offset] = it.row.Time
	}
	// The answer may have taken long (Keeper was away): a part that was young when it was first asked for is healed or
	// counted, or its rollups would be short in silence.
	took := s.cfg.Now().Sub(asked)
	out := map[int64]bool{}
	cf.ours = map[int64]bool{}
	provenSet := map[string]bool{}
	var provenParts []string
	defer func() { s.addProven(ci, provenParts) }()
	youngSet := map[shardPart]bool{}
	cf.young = map[int][]string{}
	open := map[int64][]shardPart{} // rows found in parts without evidence
	old := map[shardPart]bool{}     // of those parts, the ones older than ConfirmAge
	found := map[int64]bool{}
	strange := map[int64]string{} // rows on a replica of no known shard
	for _, ph := range parts {
		if ph.Time != wantTime[ph.Offset] {
			continue // another row: it says nothing about the claim's, whose part this answer may miss
		}
		k, ok := keyOf(ph)
		if !ok {
			strange[ph.Offset] = ph.Replica
			continue
		}
		mine := k.shard == ci.shard
		found[ph.Offset] = true
		if len(replicas[k]) >= 2 || ph.InKeeper || s.cfg.Variant.AgeIsEvidence && ph.Age >= s.cfg.ConfirmAge {
			out[ph.Offset] = true
			ours := mine && sent[sentRow{ph.Offset, ph.Gen, ph.Unit}] // units of another shard are numbered apart
			if ours {
				cf.ours[ph.Offset] = true
			}
			if !ci.plain && known && mine && !provenSet[ph.Part] {
				provenSet[ph.Part] = true
				provenParts = append(provenParts, ph.Part)
			}
			if !ours && ph.Age-took < s.cfg.IdenticalRetryTimeout && !youngSet[k] {
				youngSet[k] = true
				cf.young[k.shard] = append(cf.young[k.shard], ph.Part)
			}
		} else {
			open[ph.Offset] = append(open[ph.Offset], k)
			old[k] = old[k] || ph.Age >= s.cfg.ConfirmAge
		}
	}
	await := map[int64]bool{}
	for o, r := range strange {
		if !out[o] {
			await[o] = true
			if !contains(cf.unplaced, r) {
				cf.unplaced = append(cf.unplaced, r)
			}
		}
	}
	for o, ps := range open {
		for _, k := range ps {
			switch {
			case out[o]:
			case k.shard != ci.shard:
				await[o] = true
				if !contains(cf.elsewhere, k.part) {
					cf.elsewhere = append(cf.elsewhere, k.part)
				}
			case !contains(cf.unconfirmed, k.part):
				cf.unconfirmed = append(cf.unconfirmed, k.part)
				if old[k] {
					cf.stale = append(cf.stale, k.part)
				}
			}
		}
	}
	// A hit the detail query cannot find again: the part was dropped (an unknown-outcome local
	// part), or its only holder went silent in between. Not knowing which, the caller waits.
	for _, o := range hitOffs {
		switch {
		case await[o]:
		case !found[o]:
			cf.vanished = append(cf.vanished, o)
		case !out[o]:
			cf.openOnly = append(cf.openOnly, o)
		}
	}
	cf.awaited = slices.Sorted(maps.Keys(await))
	cf.hits = out
	return cf, nil
}

// tokenFor: the claim's token at unit index n of generation gen. Rows mode: the row's own token, with the
// generation, so that a raise also frees the tokens of rows that were deleted.
func (s *Sink) tokenFor(ci claimInfo, rem []*item, gen uint32, n int) string {
	if ci.plain {
		if s.cfg.Mode == "rows" && len(rem) == 1 {
			if t := rem[0].row.Token; t != "" {
				return fmt.Sprintf("%s:g%d", t, gen)
			}
		}
		return ""
	}
	if f := rem[0].row; s.cfg.Mode == "rows" && f.Token != "" {
		return fmt.Sprintf("%s:g%d", f.Token, gen)
	}
	return UnitToken(s.cfg.Topic, ci.partition, ci.day, gen, n, ci.shard, s.topology().Shards)
}

// sendIdentical re-sends the same INSERT until it returns OK. It gives up after
// IdenticalRetryTimeout (ClickHouse must still hold the dedup block for the
// identical retry to heal a rollup) and returns the data error for bad rows.
// qids (may be nil) collects the query id of every attempt. age: how old the INSERT's deduplication record is at the
// first attempt (0: it has none yet); every retry needs it to last until the retries end (spanShort). Before every
// retry of a unit claim it asks whether the unit is another writer's by now (sendLost, owner_check.go).
func (s *Sink) sendIdentical(ctx context.Context, ci claimInfo, req InsertRequest, lookedUpAt time.Time, qids *[]string, age time.Duration) (sendOutcome, error) {
	start := s.cfg.Now()
	b := s.cfg.BackoffInitial
	rows := rowSetOf(req.Rows)
	first := true
	var failed error // of the last attempt that was sent
	for {
		rel, err := s.slot(ctx)
		if err != nil {
			return 0, err
		}
		if first && !lookedUpAt.IsZero() && s.cfg.Now().Sub(lookedUpAt) > s.cfg.MaxLookupAge {
			rel()
			return sendStale, nil // the lookup is too old for a new INSERT (waited for a slot)
		}
		asked := true
		if !first && req.Unit > 0 && !s.cfg.Variant.NoOwnerCheck {
			// with the slot in hand, so that nothing but this answer lies between the question and the INSERT
			lost, err := s.unitLost(ctx, ci, req)
			if lost {
				rel()
				s.noteLost(ci, req, start)
				s.cfg.Log.Info("an INSERT is not sent again: raw holds its unit with another writer's rows", "partition", ci.partition, "day", ci.day,
					"shard", ci.shard, "token", req.Token, "rows", len(req.Rows), "last_error", failed)
				return sendLost, nil
			}
			if err != nil {
				rel()
				if ctx.Err() != nil {
					return 0, ctx.Err()
				}
				s.noteErr(ci.partition, "unit_rows", err)
				asked = false // not known: ask again after the pause (unitLost says why)
			}
		}
		first = false
		if asked {
			t0 := s.cfg.Now()
			req.QueryID = s.newQueryID(rows)
			if qids != nil {
				*qids = append(*qids, req.QueryID)
			}
			err = s.be.Insert(ctx, req)
			rel()
			s.cfg.Metrics.Inserts(1)
			s.cfg.Metrics.InsertSeconds(s.cfg.Now().Sub(t0).Seconds())
			s.cfg.Metrics.InsertRows(len(req.Rows))
			if err == nil {
				s.noteOwn(ci, req, start)
				if req.Unit > 0 {
					s.unitOK(ci, req.Gen, int(req.Unit)-1) // R5: here, so that no send path, a heal's either, can forget it
				}
				return sendOK, nil // an OK is no progress either (it may have been deduplicated): see withRetry
			}
			if ctx.Err() != nil {
				return 0, ctx.Err()
			}
			s.noteErr(ci.partition, "insert", err)
			if Classify(err) == ClassData {
				return sendDataErr, err
			}
			if s.cfg.Variant.NoIdenticalRetry {
				return sendGaveUp, err
			}
			failed = err
		}
		if s.cfg.Now().Sub(start) >= s.cfg.IdenticalRetryTimeout {
			return sendGaveUp, failed
		}
		if err := s.sleep(ctx, b); err != nil {
			return 0, err
		}
		if b *= 2; b > s.cfg.BackoffMax {
			b = s.cfg.BackoffMax
		}
		// the retry relies on every table still holding the first attempt's record (span.go)
		if why := s.spanShort(ctx, ci.shard, age); why != "" {
			if ctx.Err() != nil {
				return 0, ctx.Err()
			}
			s.cfg.Log.Warn("sink: an identical retry is not sent: a deduplication window may no longer hold the first attempt's record; the claim's rows are looked up instead (its rollups are counted unverified if they are found stored)",
				"partition", ci.partition, "day", ci.day, "shard", ci.shard, "token", req.Token, "why", why)
			return sendGaveUp, failed
		}
	}
}

// fetchesPending: on any shard, for a row may lie on another than its own.
func (s *Sink) fetchesPending(ctx context.Context, ci claimInfo) (bool, error) {
	var pend bool
	for sh := range max(len(s.topology().Replicas), ci.shard+1) {
		err := s.withRetry(ctx, ci.partition, "replication_queue", func(ctx context.Context) error {
			var e error
			pend, e = s.be.FetchesPending(ctx, ci.day, sh)
			return e
		})
		if err != nil || pend {
			return pend, err
		}
	}
	return false, nil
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

// missingAfter: how long a claim waits for a used unit to show up before the hold is reported as
// unit_missing (an operator has to act) rather than visibility (replication is behind).
const missingAfter = 30 * time.Second

// resolve runs the loop of design 3.3 for one claim: afterwards every row is
// stored or returned as a failure. Nothing in it ends by timeout: a claim that lacks the evidence for a send
// holds, with its reason in sanzu_sink_partition_blocked_seconds, until the evidence comes.
func (s *Sink) resolve(ctx context.Context, ci claimInfo, items []*item) ([]failure, error) {
	if ci.plain {
		return s.resolvePlain(ctx, ci, items)
	}
	rem := items
	m := s.cfg.Metrics
	var (
		sent        = map[sentRow]bool{}
		idx         int    // unit index of the next INSERT (from the last lookup)
		gen         uint32 // the generation the last lookup returned
		healDone    = map[string]bool{}
		awaited     = map[int64]bool{}     // rows that showed only on another shard without evidence, or on an unknown replica
		unitless    = map[string]bool{}    // parts without units that held unconfirmed hits (see disagree)
		vanishSince map[int64]time.Time    // per row: its hit has been invisible with a complete view since
		vanishUnits map[uint32][]unitRange // the cell's units at the last lookup with such a hit
		vanishCount []unitRange            // those of them that counted
		gaveUp      []InsertRequest        // the INSERTs that unverified is about, one per token
		unverified  bool                   // gave up an identical retry: a rollup may be short if rows turn out stored
		wantKeeper  bool                   // read Keeper's committed parts before each lookup
		needKeeper  bool                   // send only on Keeper's word (an identical retry was given up)

		// the last INSERT that returned OK, or was given up as sendLost, until its effect was judged (ok.n 0: none)
		ok struct {
			n   int // rows sent
			gen uint32
		}
		noProg  int       // of those in a row, the ones that stored none of the claim's rows
		anyOK   bool      // one of tried returned OK: the server logs have it
		triedAt time.Time // when the last of tried came back
		tried   []string  // the query id of every INSERT attempt since the claim's last progress, failed ones too
		askQIDs []string  // tried, while the server logs have not said what they did

		holdSince time.Time // zero: not holding
		holdB     = s.cfg.BackoffInitial
		lastWarn  time.Time
		heldPast  bool // the hold passed the visibility timeout, or a unit is missing (logged once each)
		missLog   bool
	)
	// hold waits a backoff step before the next lookup. It is logged after 30 s, then at most every 5 min.
	hold := func(reason, why string, lk lookupOut) error {
		now := s.cfg.Now()
		if holdSince.IsZero() {
			holdSince = now
		}
		held := now.Sub(holdSince)
		if !s.cfg.Variant.SilentHold {
			s.setBlocked(ci.partition, reason)
		}
		args := []any{"reason", reason, "why", why, "partition", ci.partition, "day", ci.day, "shard", ci.shard, "first", rem[0].row.Offset,
			"rows", len(rem), "token", s.tokenFor(ci, rem, gen, idx), "waiting", held.Round(time.Second)}
		// what blocks it, as the last lookup saw it (parts: when that lookup read Keeper)
		if len(lk.silent) > 0 {
			args = append(args, "silent_replicas", strings.Join(lk.silent, ","))
		}
		if len(lk.blockers) > 0 {
			args = append(args, "blocking_parts", blockersText(lk.blockers))
		}
		if held >= missingAfter {
			wantKeeper = true // Keeper tells a unit that is gone from one no replica shows yet, and who has it
			if lastWarn.IsZero() || now.Sub(lastWarn) >= 5*time.Minute {
				lastWarn = now
				s.cfg.Log.Warn(msgWaiting, args...)
			}
		}
		if reason == ReasonUnitMissing && !missLog {
			missLog = true
			s.cfg.Log.Error("a unit that INSERTs used is not in raw, although every committed part was read: rows were deleted, a partition was dropped, or the only replica holding them was lost. "+
				"The claim holds: nothing is stored twice. Follow the delete-and-replay procedure and raise the generation (clickhouse/raise_generation.sh)", args...)
		}
		if held >= s.cfg.VisibilityTimeout && !heldPast {
			heldPast = true
			s.cfg.Log.Error(msgHoldPast+": it waits rather than risk a duplicate; bring back the replicas named here, or drop a lost one (SYSTEM DROP REPLICA on a surviving one)", args...)
		}
		if err := s.sleep(ctx, holdB); err != nil {
			return err
		}
		holdB = min(2*holdB, s.cfg.BackoffMax)
		return nil
	}
	// missing holds for a unit that was used and does not show. Since when is counted apart from holdSince:
	// an INSERT of another writer that commits during a long hold is no missing unit.
	var missSince time.Time
	missing := func(why string, lk lookupOut) error {
		if missSince.IsZero() {
			missSince = s.cfg.Now()
		}
		reason := ReasonVisibility
		if s.cfg.Now().Sub(missSince) >= missingAfter && lk.keeperOK {
			reason = ReasonUnitMissing
		}
		return hold(reason, why, lk)
	}
	for len(rem) > 0 {
		lk, err := s.lookupK(ctx, ci, rem, wantKeeper || needKeeper)
		if err != nil {
			return nil, err
		}
		gen = lk.gen
		s.cfg.Log.Debug("lookup", "p", ci.partition, "first", rem[0].row.Offset, "n", len(rem), "hits", len(lk.hits), "gen", gen, "complete", lk.complete, "unitParts", len(lk.rawUnits))
		if lk.genWhy != "" && !s.cfg.Variant.NoUsableWait {
			// R1: before usable_from INSERTs of the older generation may still commit: no send, no heal
			if err := hold(ReasonGeneration, lk.genWhy, lk); err != nil {
				return nil, err
			}
			continue
		}
		// A row that was waited for and no longer shows may be missing from this one answer only: it counts as a hit that
		// the detail query has to find, and settles like any other if it does not.
		for _, it := range rem {
			if awaited[it.row.Offset] {
				lk.hits[it.row.Offset] = true
			}
		}
		hits := lk.hits
		var unconfirmed, stale []string
		var ours map[int64]bool
		// No fast path for hits seen on >= 2 replicas: after two unknown-outcome INSERTs on two
		// replicas each holds its own uncommitted local part of the same token (design 2.2;
		// property test seed 1894 loses rows when such hits are trusted).
		if len(hits) > 0 && !s.cfg.Variant.NoConfirm {
			seenAt := s.cfg.Now() // a part's age is judged at this moment: the heal's own waits must not age it out
			cf, err := s.confirm(ctx, ci, rem, lk, sent)
			if err != nil {
				return nil, err
			}
			for _, sh := range slices.Sorted(maps.Keys(cf.young)) {
				on := ci // the shard that holds the parts: their logs, rows and deduplication records are there
				on.shard = sh
				var parts []string
				for _, p := range cf.young[sh] { // once: a claim that has to wait sees them again at every lookup
					if k := fmt.Sprintf("asked:%d:%s", sh, p); !healDone[k] {
						healDone[k] = true
						parts = append(parts, p)
					}
				}
				if err := s.healStored(ctx, on, rem, parts, gen, healDone, seenAt); err != nil {
					return nil, err
				}
			}
			if len(cf.hits) < len(hits) && !cf.complete {
				// "not stored" rests on a view without a replica the lookup read: no evidence (a
				// committed part may sit only there)
				lk.complete, lk.keeperOK = false, false
			}
			s.cfg.Log.Debug("confirm", "p", ci.partition, "confirmed", len(cf.hits), "vanished", len(cf.vanished))
			if why := s.awaitText(cf); why != "" {
				// before any settle: while it shows, such a row is never settled away
				for _, o := range cf.awaited {
					awaited[o] = true
				}
				vanishSince = nil
				if err := hold(ReasonVisibility, why, lk); err != nil {
					return nil, err
				}
				continue
			}
			hits, ours, unconfirmed, stale = cf.hits, cf.ours, cf.unconfirmed, cf.stale
			// A row that shows only in a part without evidence may be committed in another part, which this one answer
			// misses: "not stored" needs the same proof as for a vanished one. With a stale part the claim waits anyway.
			unseen := cf.vanished
			if len(stale) == 0 && !s.cfg.Variant.OpenIsAbsent {
				unseen = slices.Concat(cf.vanished, cf.openOnly)
			}
			if len(unseen) == 0 {
				vanishSince = nil
			} else {
				// With every replica answering and nothing queued for the day partition, a hit the
				// detail query cannot find is gone (a dropped local part) or was never this row (a
				// different row with the same identity: another time_received or exporter). Waiting
				// for it would wedge the partition; after a settle the claim goes on and the rows
				// are stored under their own token.
				gone := s.evidence(lk, needKeeper)
				if gone {
					pend, err := s.fetchesPending(ctx, ci)
					if err != nil {
						return nil, err
					}
					gone = !pend
				}
				if !gone {
					vanishSince = nil
					if err := hold(ReasonVisibility, "a row the lookup reports could not be found again in a committed part (a replica went silent, or its part was dropped or is not committed)", lk); err != nil {
						return nil, err
					}
					continue
				}
				if s.cfg.Settle > 0 && !s.cfg.Variant.NoSettle {
					// every row settles for itself: one that is new here may have been stored just now, and be
					// missing from this one answer only
					if vanishSince == nil {
						m.Settles(1)
					}
					since, newest := make(map[int64]time.Time, len(unseen)), time.Time{}
					for _, o := range unseen {
						at, ok := vanishSince[o]
						if !ok {
							at = lk.at
						}
						since[o] = at
						if at.After(newest) {
							newest = at
						}
					}
					vanishSince = since
					// A foreign row keeps the hit up while the claim's own row is stored next to it: then this is the
					// first answer that could show it. Two in a row must miss it, with the same units in the cell.
					units := s.cellUnits(ci, lk.rawUnits)
					// Nor may one have been committed meanwhile: a row in a part that was dropped uncommitted may have
					// been stored again under the same unit, and the next index is past that one now.
					if err := s.ensureUnits(ctx, ci, &lk); err != nil {
						return nil, err
					}
					same := maps.EqualFunc(units, vanishUnits, slices.Equal[[]unitRange]) && slices.Equal(lk.units.runs, vanishCount)
					vanishUnits, vanishCount = units, lk.units.runs
					// between lookups (lk.at), not by the clock: a stall is not a view that held
					wait := s.cfg.Settle - lk.at.Sub(newest)
					if wait <= 0 && lk.units.gap {
						if err := hold(ReasonVisibility, "a unit's commit evidence is missing", lk); err != nil {
							return nil, err
						}
						continue
					}
					if wait <= 0 && !same {
						// Not a whole settle: other claims may store in the cell all the time. Nor a growing pause: the
						// longer it is, the less likely are two answers with the same units.
						wait = s.cfg.BackoffInitial
					}
					if wait > 0 {
						// One settle is short, but repeated ones add up, and the units may change for long: show it.
						s.setBlocked(ci.partition, ReasonVisibility)
						if err := s.sleep(ctx, wait); err != nil {
							return nil, err
						}
						continue
					}
				}
				if len(cf.vanished) > 0 {
					m.ForeignOffsets(len(cf.vanished))
					s.cfg.Log.Warn("a lookup hit stayed invisible with every replica answering and nothing queued: another row holds this identity (or its part is gone); the claim's own row is treated as not stored", "partition", ci.partition, "day", ci.day, "first", rem[0].row.Offset, "offsets", cf.vanished)
				}
				vanishSince = nil
				for _, o := range unseen {
					delete(awaited, o)
				}
			}
		}
		progress := len(hits) > 0
		if progress {
			ins, already := 0, 0
			for _, it := range rem {
				if hits[it.row.Offset] {
					if ours[it.row.Offset] {
						ins++
					} else {
						already++
					}
				}
			}
			m.Rows("inserted", ins)
			m.Rows("already_stored", already)
			if unverified {
				for _, r := range gaveUp {
					s.countUnverified(ci, "rows of an INSERT whose outcome stayed unknown are stored; its rollups may be short",
						unverifiedGaveUp, "the INSERT was not repeated until it returned OK", r.Token, rowTimes(r.Rows), "rows", len(r.Rows))
				}
				unverified, gaveUp = false, nil
			}
			rem = without(rem, hits)
			noProg, tried, askQIDs, anyOK = 0, nil, nil, false
			holdSince, missSince, holdB = time.Time{}, time.Time{}, s.cfg.BackoffInitial
			s.clearBlocked(ci.partition) // progress: rows of the claim resolved
			if len(rem) == 0 {
				break
			}
		}
		if len(stale) > 0 {
			sort.Strings(stale)
			if err := hold(ReasonVisibility, "rows of the claim are in a part older than "+s.cfg.ConfirmAge.String()+" that is on one replica only and not listed in Keeper (an INSERT that lost Keeper in its commit): ClickHouse lists or detaches it: "+strings.Join(stale, ","), lk); err != nil {
				return nil, err
			}
			continue
		}
		if why := s.layoutHold(); why != "" { // what is stored by now is done with; nothing new is sent (layout.go)
			if err := hold(ReasonLayout, why, lk); err != nil {
				return nil, err
			}
			continue
		}
		// R2: the rows that were not found are not stored, and no unit is missing from the count
		// One answer is enough: its rows, its units and the list of replicas that answered come from one query, which reads
		// one snapshot per server only because lookupParams sends enable_shared_storage_snapshot_in_query = 1. Without
		// that setting a unit can show whose rows do not, and the claim would store them again under the next unit.
		if !s.evidence(lk, needKeeper) {
			if err := hold(ReasonVisibility, "a replica did not answer, or Keeper lists a committed part that no answering replica holds", lk); err != nil {
				return nil, err
			}
			continue
		}
		if ok.n > 0 && ok.gen != gen { // the operator raised the generation: what was used before says nothing now
			ok.n, noProg, tried, askQIDs, anyOK = 0, 0, nil, nil, false
		}
		if unit := s.unitClaim(ci, rem); unit {
			if err := s.ensureUnits(ctx, ci, &lk); err != nil {
				return nil, err
			}
			why := ""
			switch {
			case lk.units.gap:
				why = "a unit's commit evidence is missing"
			case lk.units.newer:
				why = "a unit of a newer generation than the one the replicas show is stored"
			case s.disagree(lk, unconfirmed, unitless):
				// the part committed between the two queries: its unit counts, its rows are still in the claim
				why = "a part holding rows of the claim was not committed yet when its rows were checked"
			}
			if why != "" {
				if err := hold(ReasonVisibility, why, lk); err != nil {
					return nil, err
				}
				continue
			}
			// R3: the units are exactly 1..N
			n, hole := lk.units.next()
			if hole && !s.cfg.Variant.SmallestUnused {
				if err := missing("the cell's units have a hole: "+lk.units.String(), lk); err != nil {
					return nil, err
				}
				continue
			}
			idx = n
			// R4 (a) and R5: every index this process used shows
			if own := s.unitOKNext(ci, gen); n < own && !s.cfg.Variant.NoHighWater && !s.cfg.Variant.NoOwnUnits {
				if err := missing(fmt.Sprintf("this process used units 1..%d, raw shows %s", own, lk.units), lk); err != nil {
					return nil, err
				}
				continue
			}
		} else if ok.n > 0 && !progress {
			// R6: the row's token is used and its rows do not show. Another token could store them twice.
			if err := missing("an INSERT under the row's own token returned OK and its rows do not show", lk); err != nil {
				return nil, err
			}
			continue
		}
		if ok.n > 0 {
			// the unit of our OK shows, with rows of the claim left: another writer's INSERT took the index
			m.ClaimsLost(1)
			if len(rem) >= ok.n {
				noProg++
				askQIDs = tried
			}
			ok.n = 0
		}
		if noProg >= 2 && askQIDs != nil {
			// Twice in a row nothing of ours was stored: lost to other writers, or stored under another
			// identity than the one looked up (then each INSERT adds a copy). The server logs know.
			verdict, err := s.insertCreated(ctx, ci, askQIDs)
			if err != nil {
				return nil, err
			}
			switch {
			// Attempts that all failed may have come to no server: then no log has them, ever. Unknown says that only once
			// their entries would have been flushed; one that lost its connection may run on for a while before.
			case verdict == createdNo, verdict == createdUnknown && !anyOK && s.cfg.Now().Sub(triedAt) >= 2*logFlushed:
				tried, askQIDs, anyOK = nil, nil, false
			case verdict == createdYes:
				if err := hold(ReasonIdentity, "the claim's INSERT created a part and its rows do not show: check that the rows carry their own kafka_partition, kafka_offset and time_received", lk); err != nil {
					return nil, err
				}
				continue
			default:
				if err := hold(ReasonVisibility, "the server logs do not say yet whether the claim's INSERT created a part (system.part_log, system.query_log)", lk); err != nil {
					return nil, err
				}
				continue
			}
		}
		unit := s.unitClaim(ci, rem)
		if unit && !s.cfg.Variant.NoHighWater && !s.cfg.Variant.NoUnitHistory {
			// R4 (b): every index that finished INSERTs used shows
			used, why, err := s.historyNext(ctx, ci, gen, lk.genFrom)
			if err != nil {
				return nil, err
			}
			if why != "" {
				if err := hold(ReasonUnitHistory, why, lk); err != nil {
					return nil, err
				}
				continue
			}
			if idx < used {
				if err := missing(fmt.Sprintf("INSERTs used units 1..%d (system.query_log), raw shows %s", used, lk.units), lk); err != nil {
					return nil, err
				}
				continue
			}
		}
		missSince = time.Time{}
		if unit {
			s.refreshSpans(ctx, ci.shard)
		}
		req := InsertRequest{Rows: rowsOf(rem), Token: s.tokenFor(ci, rem, gen, idx), Shard: ci.shard, Partition: ci.partition, Day: ci.day}
		if unit {
			req.Gen, req.Unit = gen, uint32(idx+1)
		}
		s.cfg.Log.Debug("send", "p", ci.partition, "token", req.Token, "n", len(rem), "first", rem[0].row.Offset, "last", rem[len(rem)-1].row.Offset)
		out, err := s.sendIdentical(ctx, ci, req, lk.at, &tried, 0)
		triedAt = s.cfg.Now()
		if err != nil && out != sendDataErr && out != sendGaveUp {
			return nil, err
		}
		switch out {
		case sendOK:
			ok.n, ok.gen, anyOK = len(rem), gen, true
			needKeeper = false
			holdSince, holdB = time.Time{}, s.cfg.BackoffInitial
			for _, it := range rem {
				sent[sentRow{it.row.Offset, req.Gen, req.Unit}] = true
			}
		case sendStale:
		case sendLost:
			// The next lookup shows the unit, on the evidence that unitLost had. The rows of it that are in the claim are
			// found stored and not ours, so healStored looks at their rollups; the rest goes under the next unit. Nothing is
			// unverified: raw's record of that unit stops whatever of this INSERT may still be on its way. Judged like an OK
			// that raw deduplicated: the index is lost, and twice without progress the logs are asked (rows whose JSON
			// names other offsets look like another writer's).
			ok.n, ok.gen = len(rem), gen
		case sendGaveUp:
			unverified = !s.cfg.Variant.NoIdenticalRetry // the broken variant does not even notice
			if unverified && !slices.ContainsFunc(gaveUp, func(r InsertRequest) bool { return r.Token == req.Token }) {
				gaveUp = append(gaveUp, req)
			}
			needKeeper = unverified // its record may be gone: only a view that misses nothing may send again
		case sendDataErr:
			// a data error may come from a materialized view after the raw part committed
			stored, serr := s.storedAfterError(ctx, ci, rem)
			if serr != nil {
				return nil, serr
			}
			if len(stored) > 0 {
				s.countUnverified(ci, "rows are stored although their INSERT failed for its data in a materialized view; their rollups may be short",
					unverifiedDataError, "a materialized view rejected the data", req.Token, rowTimes(req.Rows), "rows", len(req.Rows), "stored", len(stored))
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

// readGeneration asks every replica for the generation, with a lookup of one offset (R1).
func (s *Sink) readGeneration(ctx context.Context) (gen uint32, why string, err error) {
	res, err := s.be.Lookup(ctx, LookupQuery{Day: Day(s.cfg.Now().Unix(), s.loc.Load()), Offsets: []int64{0}})
	if err != nil {
		return 0, "", err
	}
	if len(res.Answered) == 0 {
		return 0, "", errors.New("no replica answered")
	}
	gen, _, why = s.generation(res.Gens)
	return gen, why, nil
}

// plainGeneration is the generation for the tokens of rows without provenance, which are never looked up. Start
// read it (a raise needs the sink stopped); here the row waits until it may be used.
func (s *Sink) plainGeneration(ctx context.Context, ci claimInfo, rem []*item) (uint32, error) {
	b := s.cfg.BackoffInitial
	since, logged := s.cfg.Now(), false
	for !s.plainUsable.Load() {
		var why string
		err := s.withRetry(ctx, ci.partition, "generation", func(ctx context.Context) error {
			var e error
			_, why, e = s.readGeneration(ctx)
			return e
		})
		if err != nil {
			return 0, err
		}
		if why == "" {
			s.plainUsable.Store(true)
			break
		}
		s.setBlocked(ci.partition, ReasonGeneration)
		if waited := s.cfg.Now().Sub(since); waited >= missingAfter && !logged {
			logged = true
			s.cfg.Log.Warn(msgWaiting, "reason", ReasonGeneration, "why", why, "partition", ci.partition, "token", rem[0].row.Token, "waiting", waited.Round(time.Second))
		}
		if err := s.sleep(ctx, b); err != nil {
			return 0, err
		}
		b = min(2*b, s.cfg.BackoffMax)
	}
	return s.genSeen.Load(), nil
}

// resolvePlain inserts rows without provenance: no lookup, no unit; only a row's own token (rows mode)
// deduplicates.
func (s *Sink) resolvePlain(ctx context.Context, ci claimInfo, rem []*item) ([]failure, error) {
	var gen uint32
	if s.cfg.Mode == "rows" && rem[0].row.Token != "" {
		var err error
		if gen, err = s.plainGeneration(ctx, ci, rem); err != nil {
			return nil, err
		}
	}
	req := InsertRequest{Rows: rowsOf(rem), Token: s.tokenFor(ci, rem, gen, 0), Shard: ci.shard, Partition: ci.partition, Day: ci.day}
	for {
		for s.layoutHold() != "" { // nothing new is sent (layout.go)
			s.setBlocked(ci.partition, ReasonLayout)
			if err := s.sleep(ctx, s.cfg.BackoffMax); err != nil {
				return nil, err
			}
		}
		out, err := s.sendIdentical(ctx, ci, req, time.Time{}, nil, 0)
		switch out {
		case sendOK:
			if err != nil {
				return nil, err
			}
			s.cfg.Metrics.Rows("inserted", len(rem))
			return nil, nil
		case sendDataErr:
			return s.bisect(ctx, ci, rem, err)
		}
	}
}

// awaitText: why a claim has to wait for rows that show where nothing tells whether they are stored ("": it does not).
// For a replica of no known shard the topology is read again.
func (s *Sink) awaitText(cf confirmation) string {
	var why []string
	if len(cf.unplaced) > 0 {
		sort.Strings(cf.unplaced)
		s.refreshTopology()
		why = append(why, "rows of the claim are on a replica that the sink knows in no shard (the cluster definition has changed): "+strings.Join(cf.unplaced, ","))
	}
	if len(cf.elsewhere) > 0 {
		sort.Strings(cf.elsewhere)
		why = append(why, "rows of the claim are in a part on another shard (the shards or their weights were changed) that is on one replica only and not listed in Keeper: ClickHouse lists, drops or detaches it: "+strings.Join(cf.elsewhere, ","))
	}
	return strings.Join(why, "; ")
}

// evidence (R2): what the lookup did not find is not there. Keeper's list decides when it was read (every
// committed part is covered by a replica that answered), else every replica of the shard must have answered. The
// same holds for every other shard, where a row may lie since a change of the shards.
func (s *Sink) evidence(lk lookupOut, needKeeper bool) bool {
	if s.cfg.Variant.SilentIsEmpty && !lk.anyAnswered {
		return true
	}
	if lk.elsewhere {
		return false
	}
	if lk.keeperRead {
		return lk.keeperOK
	}
	return lk.complete && !needKeeper
}

// disagree: an unconfirmed hit lies in a part whose unit counts, so N is past rows that are still in the
// claim. A part the lookup shows with units that do not count is an uncommitted one: the claim goes on (its
// index is fenced by the token). A part the lookup does not show at all was merged in between, or holds rows
// without units: seen says which, it is unknown to the next lookup too.
func (s *Sink) disagree(lk lookupOut, unconfirmed []string, seen map[string]bool) bool {
	shown := map[string]bool{}
	for _, u := range lk.rawUnits {
		shown[u.Part] = true
	}
	bad := false
	for _, p := range unconfirmed {
		switch {
		case lk.units.counted[p]:
			bad = true
		case !shown[p] && !seen[p]:
			seen[p] = true
			bad = true
		}
	}
	return bad
}

func rowsOf(items []*item) []*Row {
	rs := make([]*Row, len(items))
	for i, it := range items {
		rs[i] = it.row
	}
	return rs
}

// storedAfterError looks up, until the view misses nothing, which rows of a rejected INSERT are stored. Hits that the
// detail query does not find are looked up once more: "not stored" sends a single row to the DLQ, and one answer may
// miss a row that is there. Two in a row: another row holds the identity.
func (s *Sink) storedAfterError(ctx context.Context, ci claimInfo, rem []*item) (map[int64]bool, error) {
	b := s.cfg.BackoffInitial
	missed := false // the last answer, with a complete view, did not find the hits
	waited := false // rows showed where nothing tells whether they are stored (awaitText): no single answer clears them
	for {
		lk, err := s.lookup(ctx, ci, rem)
		if err != nil {
			return nil, err
		}
		if len(lk.hits) > 0 {
			if s.cfg.Variant.NoConfirm {
				return lk.hits, nil
			}
			cf, err := s.confirm(ctx, ci, rem, lk, nil)
			none := err == nil && len(cf.hits) == 0 && len(cf.awaited) == 0 && cf.complete && s.evidence(lk, false)
			if err == nil && s.awaitText(cf) != "" {
				waited = true
			}
			if err != nil || len(cf.hits) > 0 || none && missed {
				return cf.hits, err
			}
			missed = none
		} else if s.evidence(lk, false) {
			if !waited || missed {
				return nil, nil
			}
			missed = true
		} else {
			missed = false
		}
		s.setBlocked(ci.partition, ReasonVisibility)
		if err := s.sleep(ctx, b); err != nil {
			return nil, err
		}
		b = min(2*b, s.cfg.BackoffMax)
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
