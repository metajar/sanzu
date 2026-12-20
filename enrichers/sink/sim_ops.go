package sink

import (
	"fmt"
	"log/slog"
	"slices"
	"sync/atomic"
	"time"
)

// What an operator (or an accident) does to the stored rows, and what the fake knows about it.

// cellGen: a cell in one generation.
type cellGen struct {
	p     int32
	day   int
	shard int
	gen   uint32
}

// maxGen: the highest generation raised so far. Caller holds f.mu, as for the next ones.
func (f *fakeCH) maxGen() (g uint32) {
	for _, r := range f.logs.gens {
		g = max(g, r.gen)
	}
	return g
}

// held: the units of the cell that committed parts with rows hold.
func (f *fakeCH) held(c cellGen) map[uint32]bool {
	out := map[uint32]bool{}
	for _, p := range f.parts {
		if p.inKeeper && p.unit > 0 && len(p.rows) > 0 && (cellGen{p.rows[0].p, p.day, p.shard, p.gen}) == c {
			out[p.unit] = true
		}
	}
	return out
}

// unitMissing: a used unit of the partition in the current generation is in no committed part.
func (f *fakeCH) unitMissing(partition int32) bool {
	g := f.maxGen()
	for c, used := range f.truth.used {
		if c.p != partition || c.gen != g {
			continue
		}
		held := f.held(c)
		for u := range used {
			if !held[u] {
				return true
			}
		}
	}
	return false
}

// failedRowPresent names a reuse of a unit that a committed INSERT used, whose only log rows are errors (the INSERT
// failed after it committed) and a live server still has one of them. Not approved: a failure (the sink may have
// to read part_log there). failedRowGone is the approved residual: no live server has any row of the unit or a
// later one, and the unit's failed row is among those that were lost (spec: "no live server logged the unit").
const (
	failedRowPresent = "reuse_failed_row_present"
	failedRowGone    = "failed_insert_log_row_gone"
)

// lookKey: a claim of one process, by its partition and first offset.
type lookKey struct {
	proc      int
	partition int32
	first     int64
}

// looking: process proc looks the claim up now (its last lookup before the next send).
func (f *fakeCH) looking(proc int, q LookupQuery) {
	if len(q.Offsets) == 0 {
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.lookedAt == nil {
		f.lookedAt, f.claimLook = map[lookKey]time.Time{}, map[string]time.Time{}
	}
	if f.lookFirst == nil {
		f.lookFirst = map[lookKey]int64{}
	}
	// under every offset it asks for: an INSERT sends only what is left of its claim (rows stored already, halves after
	// a data error), so it finds the newest lookup that CONTAINS its first row
	for _, o := range q.Offsets {
		f.lookedAt[lookKey{proc, q.Partition, o}] = f.clock.Now()
		f.lookFirst[lookKey{proc, q.Partition, o}] = q.Offsets[0]
	}
}

// sawUnits: what the answer of proc's last lookup of the claim showed RAW to hold: per cell, the highest unit with a
// committed part on a server that answered. The third kind of evidence (noteUse): a unit below it that is missing is a hole.
func (f *fakeCH) sawUnits(proc int, q LookupQuery, res LookupResult) {
	if len(q.Offsets) == 0 {
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	saw := map[cellGen]uint32{}
	for _, u := range res.Units {
		for _, p := range f.parts {
			if p.inKeeper && p.day == q.Day && len(p.rows) > 0 && p.rows[0].p == q.Partition && p.gen == u.Gen && f.partName(p) == u.Part && contains(f.reps[p.shard], u.Replica) {
				c := cellGen{q.Partition, p.day, p.shard, p.gen}
				saw[c] = max(saw[c], u.Hi)
			}
		}
	}
	if f.sawHigh == nil {
		f.sawHigh, f.claimSaw = map[lookKey]map[cellGen]uint32{}, map[string]map[cellGen]uint32{}
	}
	for _, o := range q.Offsets {
		f.sawHigh[lookKey{proc, q.Partition, o}] = saw
	}
}

// sending: process proc sends this INSERT now; the time of the claim's last lookup is kept for this attempt. An
// identical retry keeps it; a new lookup before a send starts again.
func (f *fakeCH) sending(proc int, req InsertRequest) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.longHeld(proc, req)
	if f.lookedAt == nil || len(req.Rows) == 0 {
		return
	}
	if t, ok := f.lookedAt[lookKey{proc, req.Partition, req.Rows[0].Offset}]; ok {
		f.claimLook[req.QueryID] = t
		if first, ok := f.lookFirst[lookKey{proc, req.Partition, req.Rows[0].Offset}]; ok && first != req.Rows[0].Offset {
			f.lookNotFirst++ // the lookup's first offset differs: keyed by that alone, it was not found
		}
		if f.claimProc == nil {
			f.claimProc = map[string]int{}
		}
		f.claimProc[req.QueryID] = proc
		if saw, ok := f.sawHigh[lookKey{proc, req.Partition, req.Rows[0].Offset}]; ok {
			f.claimSaw[req.QueryID] = saw
		}
		if high := f.ownAbove(proc, req, t); high > 0 {
			if f.claimOwn == nil {
				f.claimOwn = map[string]uint32{}
			}
			f.claimOwn[req.QueryID] = high
		}
	}
}

// healSend: the INSERT is a heal's identical re-send of a stored part, sent under the part's own index with the part's
// own rows. It chooses no number: a lookup that showed a higher unit, or an OK of that process for one, says nothing
// about it (seed 159: a heal's INSERT landed after the operator deleted the rows, with Connect stopped, before the raise).
func (f *fakeCH) healSend(k bkey, queryID string) bool {
	return queryID != "" && slices.ContainsFunc(f.truth.sends[k], func(s *sendRec) bool { return s.qid == queryID && s.from == lineHeal })
}

// noteUse runs when an INSERT under k reaches raw. If k's unit was used before and its rows are gone, the index is
// used again: truth.reused says whether the INSERT log could have told the sink so.
func (f *fakeCH) noteUse(k bkey, partition int32, gen, unit uint32, queryID string) {
	if unit == 0 || f.healSend(k, queryID) {
		return
	}
	c := cellGen{partition, k.day, k.shard, gen}
	if !f.truth.used[c][unit] || f.held(c)[unit] {
		return
	}
	SimUnitReuse.Add(1)
	now := f.clock.Now()
	// The index was chosen at the claim's last lookup before the send that landed: what the INSERT log showed
	// later, when an identical retry lands, was not available to that choice.
	first := now
	if t, ok := f.claimLook[queryID]; ok {
		first = t
	}
	evidence := false
	cause := map[string]bool{}
	cell := func(l queryRow) bool {
		return l.ct.shard == k.shard+1 && l.ct.partition == partition && l.ct.day == k.day && l.ct.gen == gen && l.ct.n+1 >= int(unit)
	}
	for _, l := range f.logs.queries {
		if !cell(l) {
			continue
		}
		// A replica that was silent is read again historyRedo after it answers, and the read waits for the next
		// incremental read (historyTTL): until then the sink may not have seen its rows (history.go).
		up := !f.isDown(l.replica) && now.Sub(f.down[l.replica]) >= historyRedo+historyTTL
		switch {
		case !l.finished && !f.committedQ[l.qid]:
			// the error row of an attempt that stored nothing is no evidence of a used index
		case !up:
			cause["replica_silent_or_just_back"] = true // R4: a silent replica does not hold; read again later
		case first.Sub(l.flushed) < historyTTL && !(l.finished && f.readSeen(queryID, l, first)):
			// the sink reads new entries when its newest read is historyTTL old; the overlap (historyOverlap) covers the flush
			cause["log_row_not_read_yet"] = true
		case !l.finished:
			cause[failedRowPresent] = true // the error row of an INSERT that committed its raw rows, readable at the lookup
		default:
			evidence = true
		}
	}
	live := false // any row of this unit or a later one on a server that is up
	for _, l := range f.logs.queries {
		live = live || cell(l) && !f.isDown(l.replica) && (l.finished || f.committedQ[l.qid])
	}
	for _, l := range f.logs.gone {
		if !l.finished && f.committedQ[l.qid] && cell(l.queryRow) {
			cause[failedRowGone] = !live
		}
		if l.finished && cell(l.queryRow) {
			cause["query_log_"+map[string]string{"lost": "lost_everywhere", "crash": "crash"}[l.why]] = true // spec table: query_log rows lost -> rollup short only; a crashed replica lost its unflushed rows
		}
	}
	// R3: the lookup the number was chosen on showed a higher unit of the cell: this one was a hole, whatever the log says
	hole := f.claimSaw[queryID][c]
	if hole > unit { // measured: how the reuse would have been filed without what raw showed
		would := "nothing_would_excuse_it"
		if evidence {
			would = "the_insert_log_showed_it"
		} else {
			for _, r := range []string{"replica_silent_or_just_back", "log_row_not_read_yet", "query_log_lost_everywhere", "query_log_crash", failedRowGone, failedRowPresent} {
				if cause[r] {
					would = r
					break
				}
			}
		}
		if f.truth.holeFiled == nil {
			f.truth.holeFiled = map[string]int{}
		}
		f.truth.holeFiled[would]++
	}
	own := f.claimOwn[queryID] // R5: the process had OK for this unit or a higher one before its lookup
	evidence = evidence || hole > unit || own >= unit && own > 0
	f.truth.reused[k] = f.truth.reused[k] || evidence
	rule := ""
	if own >= unit && own > 0 {
		f.truth.shown = append(f.truth.shown, fmt.Sprintf("R5: %s used again although this process had OK for unit %d", k.token, own))
	} else if hole > unit {
		f.truth.shown = append(f.truth.shown, fmt.Sprintf("R3: %s used again although raw showed unit %d above it", k.token, hole))
	} else if evidence {
		f.truth.shown = append(f.truth.shown, fmt.Sprintf("R4: %s used again although the INSERT log showed it used and its rows are gone", k.token))
	}
	if !evidence {
		// a live server that still has the row, silent or not read yet, comes before the rows that are gone
		for _, r := range []string{"replica_silent_or_just_back", "log_row_not_read_yet", "query_log_lost_everywhere", "query_log_crash", failedRowGone, failedRowPresent} {
			if cause[r] {
				rule = r
				break
			}
		}
		if rule == failedRowPresent {
			// approved residual, strictly: (1) rows of the very cell were deleted, or its partition dropped, with no
			// raise after it; (2) the only log evidence is a failed INSERT (the rule order above gives it last);
			// (3) raw exact at the end (checked in check())
			switch {
			case f.noRaiseSeen(f.truth.opDeleted, c, first):
			case f.noRaiseSeen(f.truth.replicaLost, c, first):
				// SYSTEM DROP REPLICA lost committed rows of the very cell, no raise after: a residual of its own
				rule = "reuse_failed_row_replica_lost"
			case f.diskLostUnit(k, c):
				// the rows of this very unit were lost with the disk (power cut, their only copy), no raise after the loss,
				// and the only log evidence is the failed INSERT: the sink sends the same rows again under the same index
				rule = "reuse_failed_row_disk_lost"
			default:
				f.truth.unnamed = append(f.truth.unnamed, fmt.Sprintf("REUSE %s: %s, but no rows of its cell were deleted, its partition dropped, or lost with a dropped replica, without a raise after", k.token, failedRowPresent))
			}
			f.truth.failedRow = append(f.truth.failedRow, failedRowCell{partition, k.token})
		}
		if rule == "" {
			rule = "UNNAMED"
			f.truth.unnamed = append(f.truth.unnamed, fmt.Sprintf("REUSE %s: its rows are gone, the INSERT log did not show it, and no rule of the spec excuses that", k.token))
		}
		f.truth.rules[rule]++
		if f.truth.reuseRule == nil {
			f.truth.reuseRule = map[bkey]string{}
		}
		f.truth.reuseRule[k] = rule
		if f.truth.example[rule] == "" {
			f.truth.example[rule] = k.token
		}
	}
	f.note("REUSE %s: its rows are gone; the INSERT log shows it: %v; excused by: %q", k.token, evidence, rule)
}

// committed records a used unit.
func (t *truth) commit(k bkey, partition int32, gen, unit uint32) {
	c := cellGen{partition, k.day, k.shard, gen}
	if t.used[c] == nil {
		t.used[c] = map[uint32]bool{}
	}
	t.used[c][unit] = true
}

// deleteWhere is ALTER TABLE raw DELETE (records stay), and the same on the rollups or not. It returns the rows
// that are gone.
func (f *fakeCH) deleteWhere(rollups bool, match func(p *fpart, r frow) bool) map[identity]bool {
	gone := map[identity]bool{}
	for _, p := range f.parts {
		var kept []frow
		for _, r := range p.rows {
			if match(p, r) {
				f.truth.opDeleted[cellGen{r.p, p.day, p.shard, p.gen}] = f.clock.Now()
				gone[identity{r.p, r.o, r.t}] = true
			} else {
				kept = append(kept, r)
			}
		}
		p.rows = kept
	}
	f.rowsGone(gone, rollups)
	return gone
}

// rowsGone: the rows are gone from raw; the operator deletes them from the rollups too or not.
func (f *fakeCH) rowsGone(gone map[identity]bool, rollups bool) {
	// A row that a remaining committed part still holds (a second copy: an uncommitted part's twin, or a copy under
	// another claim) is not gone: it stays in the rollups and out of the caller's list.
	for _, p := range f.parts {
		if !p.inKeeper {
			continue
		}
		for _, r := range p.rows {
			delete(gone, identity{r.p, r.o, r.t})
		}
	}
	for id := range gone {
		f.truth.deleted(id, rollups)
		if rollups {
			for _, m := range f.rollup {
				delete(m, id)
			}
		}
	}
}

// dropRawDay: ALTER TABLE raw DROP (DETACH, TRUNCATE) PARTITION day on a shard. ClickHouse 26.8 removes the
// table's deduplication records of that partition with it (getClearBlocksInPartitionOps); the rollups keep theirs.
func (f *fakeCH) dropRawDay(shard, day int, rollups bool) map[identity]bool {
	f.evict()
	gone := map[identity]bool{}
	kept := f.parts[:0:0]
	for _, p := range f.parts {
		if p.shard != shard || p.day != day {
			kept = append(kept, p)
			continue
		}
		for _, r := range p.rows {
			f.truth.opDeleted[cellGen{r.p, p.day, p.shard, p.gen}] = f.clock.Now()
			gone[identity{r.p, r.o, r.t}] = true
		}
	}
	f.parts = kept
	t := f.keeper[0]
	order := t.order[:0:0]
	for _, k := range t.order {
		if k.shard == shard && k.day == day {
			delete(t.has, k)
			delete(t.at, k)
			continue
		}
		order = append(order, k)
	}
	t.order = order
	f.rowsGone(gone, rollups)
	f.note("DROP PARTITION %d on raw, shard%d: %d rows", day, shard, len(gone))
	return gone
}

// onlyCopy: an up replica that alone holds a committed part while another replica of its shard is up ("": none).
func (f *fakeCH) onlyCopy() string {
	now := f.clock.Now()
	for _, p := range f.parts {
		if !p.inKeeper || len(p.rows) == 0 {
			continue
		}
		on, others := "", 0
		n := 0
		for _, r := range f.reps[p.shard] {
			switch {
			case f.dropped[r] || f.isDown(r):
			case p.visibleOn(r, now):
				on = r
				n++
			default:
				others++
			}
		}
		if n == 1 && others > 0 {
			return on
		}
	}
	return ""
}

// dropReplica: SYSTEM DROP REPLICA of a replica that is down for good. The parts only it held are lost; the
// rollups' rows of them are deleted (the runbook rebuilds those hours).
func (f *fakeCH) dropReplica(r string) map[identity]bool {
	if f.dropped == nil {
		f.dropped = map[string]bool{}
	}
	f.dropped[r] = true
	now := f.clock.Now()
	gone := map[identity]bool{}
	lostCells := map[identity]cellGen{}
	kept := f.parts[:0:0]
	for _, p := range f.parts {
		if !f.lostWithDropped(p, now) {
			kept = append(kept, p)
			continue
		}
		for _, x := range p.rows {
			gone[identity{x.p, x.o, x.t}] = true
			if p.inKeeper {
				lostCells[identity{x.p, x.o, x.t}] = cellGen{x.p, p.day, p.shard, p.gen}
			}
		}
	}
	f.parts = kept
	f.rowsGone(gone, true)
	for id, c := range lostCells {
		if gone[id] { // a row that a kept committed part still holds is not lost: nothing to excuse for its cell
			f.truth.replicaLost[c] = now
		}
	}
	f.note("DROP REPLICA %s: %d rows lost: %v", r, len(gone), sortedIDs(gone))
	return gone
}

// noRaiseAfter: the operator did something to the cell (at[c]: deleted rows, dropped its partition, dropped a
// replica that held its rows) and no raise came after.
func (f *fakeCH) noRaiseAfter(m map[cellGen]time.Time, c cellGen) bool {
	at, ok := m[c]
	if !ok {
		return false
	}
	first := map[uint32]time.Time{} // per raised generation: when its first replica showed it (the raise itself)
	for _, r := range f.logs.gens {
		if t, ok := first[r.gen]; !ok || r.at.Before(t) {
			first[r.gen] = r.at
		}
	}
	for g, t := range first {
		if g > c.gen && !t.Before(at) { // a raise in the same instant counts: a tie never excuses
			return false
		}
	}
	return true
}

// noRaiseSeen: the operator did something to the cell and no raise showed between that and the claim's last lookup
// (by). A raise after the lookup that chose the index cannot have told the claim anything, also when its INSERT lands
// after the raise (an identical retry). A raise in the instant of the operation or of the lookup counts.
func (f *fakeCH) noRaiseSeen(m map[cellGen]time.Time, c cellGen, by time.Time) bool {
	at, ok := m[c]
	return ok && !f.raisedBetween(c.gen, at, by)
}

// readSeen: the process that sent this attempt had read the INSERT history that holds the row after the row was
// flushed and before the claim's last lookup (the sink reads the whole history at its first claim of a shard and
// forward from then on): the row was evidence, however young it was.
func (f *fakeCH) readSeen(queryID string, l queryRow, first time.Time) bool {
	proc, ok := f.claimProc[queryID]
	return ok && f.readSince(proc, l, first)
}

// dupSilentLost: the row is stored twice under ONE token, whose raw record was lost (Keeper restored from a snapshot)
// while its part was committed but not Active anywhere, and no raise followed for the cell: the runbook demands a
// raise after such a restore, so this is outside supported operation, and named exactly: every copy of the row has
// that token. Any other DUP stays a failure.
func (f *fakeCH) dupSilentLost(id identity) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	var tok *bkey
	n := 0
	for _, p := range f.parts {
		if !p.inKeeper {
			continue
		}
		for _, r := range p.rows {
			if r.p != id.p || r.o != id.o || r.t != id.t {
				continue
			}
			n++
			k := bkey{p.shard, p.day, p.token}
			if tok != nil && *tok != k {
				return false
			}
			tok = &k
		}
	}
	if n < 2 || tok == nil {
		return false
	}
	c, ok := f.truth.silentLost[*tok]
	return ok && f.noRaiseAfter(f.truth.silentLostAt, c)
}

// noteRecordLost: a fault took raw's record of the token at that time. Caller holds f.mu.
func (f *fakeCH) noteRecordLost(k bkey, at time.Time) {
	if f.rawRecordLost == nil {
		f.rawRecordLost = map[bkey][]time.Time{}
	}
	f.rawRecordLost[k] = append(f.rawRecordLost[k], at)
}

// raisedBetween: a generation above gen showed on its first replica in (from, to].
func (f *fakeCH) raisedBetween(gen uint32, from, to time.Time) bool {
	first := map[uint32]time.Time{}
	for _, r := range f.logs.gens {
		if t, ok := first[r.gen]; !ok || r.at.Before(t) {
			first[r.gen] = r.at
		}
	}
	for g, t := range first {
		if g > gen && !t.Before(from) && !t.After(to) { // both ends count: a tie never excuses
			return true
		}
	}
	return false
}

// What became of the push of a raw copy's rows to a rollup. A push that the rollup dropped, or that died with its
// sender, is none of them.
const (
	pushLanded    = "landed"
	pushCutOutage = "cut by a Keeper outage"
	pushCutMVFail = "failed in the view"
)

// notePush: a push under k to rollup j landed or was cut. It belongs to the newest committed copy of the token: a re-send
// that raw drops carries that copy's rows. What has landed stays so. Caller holds f.mu.
func (f *fakeCH) notePush(j int, k bkey, what string) {
	for _, p := range slices.Backward(f.parts) {
		if p.inKeeper && p.shard == k.shard && p.day == k.day && p.token == k.token {
			if p.pushes == nil {
				p.pushes = map[int]string{}
			}
			if p.pushes[j] != pushLanded {
				p.pushes[j] = what
			}
			return
		}
	}
}

// notePushCut: the INSERT ended before it reached the rollups from j on; those that hold its record lost nothing.
func (f *fakeCH) notePushCut(j int, k bkey, why string) {
	for ; j <= f.cfg.rollups; j++ {
		if !f.keeper[j].has[k] {
			f.notePush(j, k, why)
		}
	}
}

// The sink says what it is about to send: a claim's INSERT ("send") or a heal.
const (
	lineClaim = "send"
	lineHeal  = "healing rollups: re-sending the identical INSERT of a stored part"
)

type sendLineKey struct {
	proc  int
	token string
}

type sendLine struct {
	from string
	last *sendRec // the last INSERT since the line
}

// sendLine notes such a line of process proc.
func (f *fakeCH) sendLine(proc int, r slog.Record) {
	if r.Message != lineClaim && r.Message != lineHeal {
		return
	}
	r.Attrs(func(a slog.Attr) bool {
		if a.Key != "token" {
			return true
		}
		f.mu.Lock()
		defer f.mu.Unlock()
		if f.sendLines == nil {
			f.sendLines = map[sendLineKey]*sendLine{}
		}
		f.sendLines[sendLineKey{proc, a.Value.String()}] = &sendLine{from: r.Message}
		return false
	})
}

// resent: the INSERT that created the copy was a heal's, or the same process's identical retry. A claim that sends rows
// which raw shows is neither: the records would hide that bug.
func (f *fakeCH) resent(k bkey, p *fpart) bool {
	return slices.ContainsFunc(f.truth.sends[k], func(s *sendRec) bool {
		return s.qid == p.qid && p.qid != "" && (s.from == lineHeal || s.retry)
	})
}

// dupRecordLostHealed: raw holds the row more than once because Keeper lost raw's deduplication record of a stored part
// and the part's identical INSERT was sent again before the operator raised the generation, which the runbook demands
// after such a loss. All of: every copy has the same token; between each copy and the next one a fault took raw's record
// of it; no raise for the cell between that loss and the next copy; the copies hold the same rows; each later copy comes
// from a heal or an identical retry. And the rollups, either
//   - dup_record_lost_healed: every rollup holds the row exactly as often as raw, or
//   - dup_record_lost_healed_rollup_behind: each rollup holds it once per copy whose push landed there, at least once, and
//     a Keeper outage or a failing view cut the push of every other copy.
//
// Any other DUP stays a failure. A row that it excuses is noted: check() does not judge its rollups a second time.
func (f *fakeCH) dupRecordLostHealed(id identity) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var copies []*fpart
	for _, p := range f.parts {
		if p.inKeeper && slices.ContainsFunc(p.rows, func(r frow) bool { return r.p == id.p && r.o == id.o && r.t == id.t }) {
			copies = append(copies, p)
		}
	}
	if len(copies) < 2 {
		return ""
	}
	slices.SortFunc(copies, func(a, b *fpart) int { return a.id - b.id }) // the order in which they were committed
	k := bkey{copies[0].shard, copies[0].day, copies[0].token}
	ct, ok := parseClaimToken(k.token)
	if !ok {
		return ""
	}
	for i, p := range copies[1:] {
		prev := copies[i]
		if (bkey{p.shard, p.day, p.token}) != k || !slices.Equal(p.rows, prev.rows) || !f.resent(k, p) {
			return ""
		}
		if !slices.ContainsFunc(f.rawRecordLost[k], func(lost time.Time) bool {
			return lost.After(prev.created) && lost.Before(p.created) && !f.raisedBetween(ct.gen, lost, p.created)
		}) {
			return ""
		}
	}
	class := "dup_record_lost_healed"
	for j := range f.rollup {
		if int(f.rollup[j][id]) != len(copies) {
			class = "dup_record_lost_healed_rollup_behind"
		}
	}
	if class != "dup_record_lost_healed" {
		for j := range f.rollup {
			landed := 0
			for _, p := range copies {
				switch p.pushes[j+1] {
				case pushLanded:
					landed++
				case pushCutOutage, pushCutMVFail:
				default:
					return ""
				}
			}
			if landed < 1 || int(f.rollup[j][id]) != landed {
				return ""
			}
		}
	}
	if f.dupHealed == nil {
		f.dupHealed = map[identity]string{}
	}
	f.dupHealed[id] = class
	return class
}

// diskLostCell: a unit reused as reuse_failed_row_disk_lost, with the rows it carried when they were lost.
type diskLostCell struct {
	k    bkey
	lost map[identity]bool
}

// diskLostUnit: every row of the unit k (this very unit, not just any of its cell) is in truth.diskRaws and no raise
// followed the loss. It records the unit so that check() can verify that it carries no other rows afterwards. Caller
// holds f.mu.
func (f *fakeCH) diskLostUnit(k bkey, c cellGen) bool {
	ids := f.truth.raw[k]
	if len(ids) == 0 {
		return false
	}
	lost := map[identity]bool{}
	var last time.Time
	for _, id := range ids {
		at, ok := f.truth.diskRaws[id]
		if !ok {
			return false
		}
		lost[id] = true
		if at.After(last) {
			last = at
		}
	}
	if !f.noRaiseAfter(map[cellGen]time.Time{c: last}, c) {
		return false
	}
	f.truth.diskLostReuse = append(f.truth.diskLostReuse, diskLostCell{k, lost})
	return true
}

// diskLostReuseOtherRows: the unit reused after a disk loss must carry exactly the rows that were lost (otherwise raw's
// record of the old rows can drop the new ones: a different matter, reported as its own failure).
func (t *truth) diskLostReuseOtherRows() (out []string) {
	for _, d := range t.diskLostReuse {
		for _, id := range t.raw[d.k] {
			if !d.lost[id] {
				out = append(out, fmt.Sprintf("REUSE %s: reuse_failed_row_disk_lost, but the unit carries row (%d,%d) that was not lost with the disk", d.k.token, id.p, id.o))
				break
			}
		}
	}
	return out
}

// sortedIDs: the (partition, offset) of the identities, for the log.
func sortedIDs(m map[identity]bool) []string {
	var out []string
	for id := range m {
		out = append(out, fmt.Sprintf("(%d,%d)", id.p, id.o))
	}
	slices.Sort(out)
	return out
}

// dupPowerLossUnitReuse: a documented limit, named exactly. A row stored twice in raw, under two tokens of the SAME cell
// (partition, day, shard, generation) with different unit numbers, where (1) one of the two numbers was used before and
// every raw copy of its rows was lost with the disk (both servers), (2) the INSERT log that would have shown that use was
// lost or its server silent (the reuse was excused by one of the log rules, not by evidence), and (3) the two tokens were
// sent by different processes. Any other duplicate stays a failure. Caller does not hold f.mu.
func (f *fakeCH) dupPowerLossUnitReuse(id identity) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	toks := map[bkey]bool{}
	cells := map[cellGen]bool{}
	for _, p := range f.parts {
		if !p.inKeeper {
			continue
		}
		for _, r := range p.rows {
			if r.p == id.p && r.o == id.o && r.t == id.t {
				toks[bkey{p.shard, p.day, p.token}] = true
				cells[cellGen{r.p, p.day, p.shard, p.gen}] = true
			}
		}
	}
	if len(toks) != 2 || len(cells) != 1 {
		return false
	}
	var ks []bkey
	for k := range toks {
		ks = append(ks, k)
	}
	units := map[uint32]bool{}
	for _, k := range ks {
		ct, ok := parseClaimToken(k.token)
		if !ok || !ct.units {
			return false
		}
		units[uint32(ct.n)] = true
	}
	if len(units) != 2 {
		return false
	}
	lostReused := false
	for _, k := range ks {
		lost := f.truth.diskLostTok[k]
		switch f.truth.reuseRule[k] {
		case "replica_silent_or_just_back", "query_log_lost_everywhere", "query_log_crash": // the log was lost or its server silent
			lostReused = lostReused || lost
		}
	}
	if !lostReused {
		return false
	}
	// different senders: the reused number was sent by a process that never sent the other number (the process that sent
	// the number's first life may have sent the other one too: it is the new process that makes the duplicate)
	for _, a := range ks {
		b := ks[0]
		if a == ks[0] {
			b = ks[1]
		}
		for p0 := range f.truth.sent[a] {
			if _, also := f.truth.sent[b][p0]; !also {
				if f.truth.dupUnitRows == nil {
					f.truth.dupUnitRows = map[identity]bool{}
				}
				f.truth.dupUnitRows[id] = true // the rollups follow raw for this very row (rollupVerdict)
				return true
			}
		}
	}
	return false
}

// SimLongHeld counts the INSERTs a process sends for a token whose committed part it met young at least 30 minutes
// before (a claim held that long, for instance by a silent replica, and then healed); SimLongHeldGone those of them
// whose raw record was gone by then (a count window of less than an hour).
var SimLongHeld, SimLongHeldGone atomic.Int64

// longHeld: caller holds f.mu. It also notes, per hour of the rows, the last time an INSERT was sent AGAIN under a token
// (an identical retry or a heal): retriedWithin.
func (f *fakeCH) longHeld(proc int, req InsertRequest) {
	f.sendStarts(proc, req)
	tk := fmt.Sprintf("%d %s", req.Day, req.Token)
	if f.sentTok[tk] {
		if f.resentHour == nil {
			f.resentHour = map[int64]time.Time{}
		}
		for _, r := range req.Rows {
			f.resentHour[r.Time/3600] = f.clock.Now()
		}
	}
	if f.sentTok == nil {
		f.sentTok = map[string]bool{}
	}
	f.sentTok[tk] = true
	for _, p := range f.parts {
		if !p.inKeeper || p.day != req.Day || p.token != req.Token {
			continue
		}
		if at, ok := f.truth.seen[seenKey{p.id, proc}]; ok && f.clock.Now().Sub(at) >= 30*time.Minute {
			SimLongHeld.Add(1)
			if !f.keeper[0].has[bkey{p.shard, p.day, p.token}] {
				SimLongHeldGone.Add(1)
			}
			return
		}
	}
}

// retriedWithin: an INSERT of rows of the hour was sent again (retry or heal) within d before now.
func (f *fakeCH) retriedWithin(hour int64, d time.Duration) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	at, ok := f.resentHour[hour]
	return ok && f.clock.Now().Sub(at) <= d
}

// SimUnitReuse counts the INSERTs under a unit that was used before and whose rows are gone, whatever excuses them.
var SimUnitReuse atomic.Int64
