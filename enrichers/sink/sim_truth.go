package sink

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"
)

// The ledger of what really happened to each row's rollup pushes, and to whom the sink owed what. check() judges
// every deviation of a rollup by it, row by row. A rollup may be wrong for a row only if (docs/delivery.md):
//
//   - short, counted: a push of the row's INSERT failed after raw committed, and the sink counted that INSERT (a
//     heal that gave up names its token or part; an identical retry given up is counted by the process that
//     sent it);
//   - short, unchecked: the sink named the INSERT's token as "not checked", and the simulator knows why the server
//     logs could not decide (uncheckedReason). With whole logs it is a failure;
//   - short, stale: the push died with its sender, and no process met the part while it was young enough to heal;
//   - short or over, race: the push of an INSERT failed and another writer's INSERT under the same token, with
//     other rows, reached the rollups first;
//   - index reused: units were deleted without a raise and the INSERT log no longer shows that they were used;
//   - over, rows left: an operator deleted rows from raw and not from the rollups, and they were replayed.
type truth struct {
	sends  map[bkey][]*sendRec
	meets  map[int][]meeting           // per part id
	pushes []map[identity][]push       // per rollup: what it counts for the row
	raw    map[bkey][]identity         // what the INSERT that created the token's raw part held
	failed map[pushKey]bool            // the push to that rollup failed after raw committed
	used   map[cellGen]map[uint32]bool // the units committed INSERTs used
	// reused: an INSERT went out under the index of a unit whose rows were gone; true: although the INSERT log showed it
	reused           map[bkey]bool
	rules            map[string]int                 // reused indexes the INSERT log did not show, by the rule that excuses it
	example          map[string]string              // one token per rule
	shown            []string                       // an index reused although the INSERT log showed it: an R4 (or R3) violation
	resentLost       []string                       // an INSERT sent again although raw showed its unit with another writer's rows: a violation (checkOwner)
	unnamed          []string                       // an index reused, not shown by the log, and no rule excuses it: a violation
	diskRaws         map[identity]time.Time         // raw rows lost with their only copy (power loss), and when
	confirmed        map[identity]map[int]time.Time // per process: the last time a detail query showed it a committed part of the row
	acked            map[identity]map[int]time.Time // per process: the last time it acknowledged the row's block
	delivered        map[identity]time.Time         // when Kafka last gave the row to a process (states sim)
	dataErr          map[int]map[identity]bkey      // per process: rows of an INSERT that it sent and that was rejected with a data error (117), and its token
	lastFailed       map[int]bkey                   // per process: the token of its last INSERT that ended in an error
	unverLines       map[int]int                    // per process: its WARN lines with verify_rollups
	unverNoToken     map[int]int                    // of them, the ones without a token (reason no_log)
	unverTok         map[int]map[bkey]int           // per process: its counts of RollupsUnverified that are not heals, by the token of its last failed INSERT
	dataUsed         map[int]map[bkey]map[int]bool  // per process and token: the parts a count of the data-error path was used for
	silentLost       map[bkey]cellGen               // raw's record of the token was lost while its part was committed but not Active anywhere
	silentLostAt     map[cellGen]time.Time          // and when
	rebuiltTok       map[identity]string            // per row of a rebuilt hour: the raw token it had when the rebuild vouched for it
	rebuilt          map[int64]bool                 // the hours (unix/3600) whose rollup rows were rebuilt from raw without a raise
	recordCleared    map[pushKey]bool               // the deduplication record of the token was cleared on that rollup by a disk loss
	replicaLost      map[cellGen]time.Time          // SYSTEM DROP REPLICA lost committed rows of the cell at
	opDeleted        map[cellGen]time.Time          // the operator deleted rows of the cell, or dropped its partition, at
	dupUnitRows      map[identity]bool              // rows raw holds twice under power_loss_unit_reused_duplicate
	holeFiled        map[string]int                 // reuses of a unit that raw showed a higher one above, by how the log alone files them
	late             []latePush                     // pushes after the rebuild of rows that raw held at the rebuild
	lateNotInRaw     int                            // pushes after the rebuild of rows that raw did not hold then (harmless)
	pushAfterRebuild map[int64]bool                 // rebuilt hours for which a push of one of their rows landed afterwards
	rebuiltCopies    map[identity]int               // raw copies of a row when its hour was rebuilt
	diskLostTok      map[bkey]bool                  // tokens whose raw part lost its only copy with the disk
	reuseRule        map[bkey]string                // the rule that excused the reuse of the unit under this token
	diskLostReuse    []diskLostCell                 // reuses excused as reuse_failed_row_disk_lost
	failedRow        []failedRowCell                // reuses excused as reuse_failed_row_present: raw must be exact in their partition
	rollupLostAt     map[identity]time.Time         // when a rollup lost the row's part
	lostRows         []lostRow                      // rows that a rollup lost with the only copy of its part
	rollupLost       map[pushKey]bool               // rollup j lost the part of the token's INSERT with its only copy
	sent             map[bkey]map[int]bool          // the processes that sent an INSERT under the token and got an error last

	cmu       sync.Mutex
	counted   []countedHeal
	unchecked map[bkey]string       // tokens the sink named as "not checked", and the reason (uncheckedReason)
	gaveUp    map[int]map[bkey]bool // filled by check: tokens excused by a process's count of given-up retries
	seen      map[seenKey]time.Time // when the process first met the part while it could heal it
	ended     map[int]time.Time     // processes that are gone
	// order numbers: virtual time stands still between events, so two events can carry one time; these say which came
	// first. 0 or absent: not recorded (tests that write the maps), and then a tie proves nothing.
	order    int
	seenOrd  map[seenKey]int
	ackOrd   map[identity]map[int]int
	endedOrd map[int]int
}

type push struct {
	token string
	left  bool // the operator deleted the row from raw and left it here
	disk  bool // with left: raw lost the row with its only copy (power loss) and the rollup kept it
}

type countedHeal struct {
	partition int32
	day       int
	token     string
	parts     []string
}

type seenKey struct{ part, proc int }

// healMargin: a part this much younger than identical_retry_timeout was certainly young when the sink judged it.
const healMargin = time.Minute

func newTruth(rollups int) *truth {
	t := &truth{raw: map[bkey][]identity{}, failed: map[pushKey]bool{}, sent: map[bkey]map[int]bool{}, used: map[cellGen]map[uint32]bool{}, reused: map[bkey]bool{}, diskRaws: map[identity]time.Time{}, delivered: map[identity]time.Time{}, confirmed: map[identity]map[int]time.Time{}, acked: map[identity]map[int]time.Time{}, rollupLost: map[pushKey]bool{}, recordCleared: map[pushKey]bool{}, opDeleted: map[cellGen]time.Time{}, replicaLost: map[cellGen]time.Time{}, rules: map[string]int{}, example: map[string]string{},
		gaveUp: map[int]map[bkey]bool{}, seen: map[seenKey]time.Time{}, ended: map[int]time.Time{}}
	for i := 0; i < rollups; i++ {
		t.pushes = append(t.pushes, map[identity][]push{})
	}
	return t
}

func idsOf(rows []*Row) (out []identity) {
	for _, r := range rows {
		out = append(out, identity{r.Partition, r.Offset, r.Time})
	}
	return out
}

// pushed: rollup j took the rows under k. Caller holds f.mu, as for the next ones.
func (t *truth) pushed(j int, k bkey, rows []*Row) {
	for _, id := range idsOf(rows) {
		t.pushes[j-1][id] = append(t.pushes[j-1][id], push{token: k.token})
		if h := id.t / 3600; t.rebuilt[h] { // the rebuild itself does not come through here
			if t.pushAfterRebuild == nil {
				t.pushAfterRebuild = map[int64]bool{}
			}
			t.pushAfterRebuild[h] = true
			if tok, in := t.rebuiltTok[id]; !in {
				t.lateNotInRaw++
			} else {
				t.late = append(t.late, latePush{j, id, tok == k.token})
			}
		}
	}
}

// pushFailed: the INSERT under k ended before it reached the rollups from j on; has says which hold k already.
func (t *truth) pushFailed(j int, k bkey, has func(j int) bool) {
	for ; j <= len(t.pushes); j++ {
		if !has(j) {
			t.failed[pushKey{j, k}] = true
		}
	}
}

// deleted: the operator deleted the row from raw, and from the rollups too or not.
func (t *truth) deleted(id identity, rollups bool) {
	for _, m := range t.pushes {
		if rollups {
			delete(m, id)
			continue
		}
		for i := range m[id] {
			m[id][i].left = true
		}
	}
}

// diskRaw: raw lost the row with its only copy; the rollups keep it (or not: their own parts decide).
func (t *truth) diskRaw(id identity, at time.Time) {
	t.diskRaws[id] = at
	for _, m := range t.pushes {
		for i := range m[id] {
			m[id][i].left, m[id][i].disk = true, true
		}
	}
}

type lostRow struct {
	j  int
	id identity
}

// diskRollup: rollup j lost the part of the INSERT under k with its only copy.
func (t *truth) diskRollup(j int, id identity, k bkey, at time.Time) {
	t.lostRows = append(t.lostRows, lostRow{j, id})
	if t.rollupLostAt == nil {
		t.rollupLostAt = map[identity]time.Time{}
	}
	t.rollupLostAt[id] = at
	delete(t.pushes[j-1], id)
	t.rollupLost[pushKey{j, k}] = true
}

// outcome: process proc sent an INSERT under the token and got err.
func (f *fakeCH) outcome(proc int, req InsertRequest, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	k := bkey{req.Shard, req.Day, req.Token}
	if f.truth.sent[k] == nil {
		f.truth.sent[k] = map[int]bool{}
	}
	f.truth.sent[k][proc] = err != nil
	f.sendReturns(proc, k, err)
	if err == nil {
		f.gotOK(proc, req)
	}
	if err == nil {
		defer f.watchProc(proc)
	}
	if err != nil {
		if f.truth.lastFailed == nil {
			f.truth.lastFailed = map[int]bkey{}
		}
		f.truth.lastFailed[proc] = k
	}
	var ce *CHError
	if errors.As(err, &ce) && ce.Code == 117 {
		if f.truth.dataErr == nil {
			f.truth.dataErr = map[int]map[identity]bkey{}
		}
		if f.truth.dataErr[proc] == nil {
			f.truth.dataErr[proc] = map[identity]bkey{}
		}
		for _, r := range req.Rows {
			f.truth.dataErr[proc][identity{r.Partition, r.Offset, r.Time}] = k
		}
	}
}

// countLine: the sink's WARN line of a count (attribute verify_rollups) of process proc, for the token k. A counted heal
// (heal) is judged by truth.counted; every other count is filed under its token. A line without a token (reason no_log)
// falls back to the token of the process's last failed INSERT (not traced further, so it is counted apart too).
func (f *fakeCH) countLine(proc int, heal bool, k bkey) {
	f.mu.Lock()
	defer f.mu.Unlock()
	t := f.truth
	if t.unverLines == nil {
		t.unverLines = map[int]int{}
	}
	t.unverLines[proc]++
	if heal {
		return
	}
	if k.token == "" {
		if t.unverNoToken == nil {
			t.unverNoToken = map[int]int{}
		}
		t.unverNoToken[proc]++
		k = t.lastFailed[proc]
	}
	if t.unverTok == nil {
		t.unverTok = map[int]map[bkey]int{}
	}
	if t.unverTok[proc] == nil {
		t.unverTok[proc] = map[bkey]int{}
	}
	t.unverTok[proc][k]++
}

// countsWithoutLine: the metric rollups_unverified of a process must equal its lines: otherwise some place counts
// without saying for what.
func (f *fakeCH) countsWithoutLine(proc int, metric int64) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	if n := int64(f.truth.unverLines[proc]); n != metric {
		return fmt.Sprintf("COUNT WITHOUT A LINE: process %d counted rollups_unverified %d times and logged %d lines with verify_rollups", proc, metric, n)
	}
	return ""
}

// met: a detail query showed process proc rows of these parts. answeredAt: when the server ANSWERED it (the process
// receives the answer a moment later; what it confirmed was true when the server answered, whatever happened in between).
func (f *fakeCH) met(proc int, day int, partition int32, hits []PartHit, answeredAt time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	now := f.clock.Now()
	for _, h := range hits {
		if !h.InKeeper {
			continue
		}
		// a committed part of the row is shown to the process: it can confirm the row as stored (units.go confirm)
		id := identity{partition, h.Offset, h.Time}
		if f.truth.confirmed[id] == nil {
			f.truth.confirmed[id] = map[int]time.Time{}
		}
		f.truth.confirmed[id][proc] = answeredAt
	}
	for _, h := range hits {
		for _, p := range f.parts {
			if p.day == day && f.partName(p) == h.Part && contains(f.reps[p.shard], h.Replica) {
				if f.truth.meets == nil {
					f.truth.meets = map[int][]meeting{}
				}
				f.truth.meets[p.id] = append(f.truth.meets[p.id], meeting{proc, answeredAt})
			}
		}
	}
	for _, h := range hits {
		if h.Age >= 10*time.Minute-healMargin {
			continue
		}
		for _, p := range f.parts {
			if p.day == day && f.partName(p) == h.Part && contains(f.reps[p.shard], h.Replica) {
				k := seenKey{p.id, proc}
				if _, ok := f.truth.seen[k]; !ok {
					f.truth.seen[k] = now
					if f.truth.seenOrd == nil {
						f.truth.seenOrd = map[seenKey]int{}
					}
					f.truth.order++
					f.truth.seenOrd[k] = f.truth.order
				}
			}
		}
	}
}

// gone: the process is stopped.
func (f *fakeCH) gone(proc int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.truth.ended[proc]; !ok {
		f.truth.ended[proc] = f.clock.Now()
		if f.truth.endedOrd == nil {
			f.truth.endedOrd = map[int]int{}
		}
		f.truth.order++
		f.truth.endedOrd[proc] = f.truth.order
	}
}

// countLog collects the heals that were only counted from the sink's WARN, and passes every record on.
type countLog struct {
	t    *truth
	f    *fakeCH // with proc: the counts' lines are filed under the process (nil: no)
	proc int
	next slog.Handler // nil: none
}

func (c *countLog) Enabled(ctx context.Context, l slog.Level) bool {
	return l >= slog.LevelWarn || c.f != nil || c.next != nil && c.next.Enabled(ctx, l)
}

func (c *countLog) Handle(ctx context.Context, r slog.Record) error {
	if c.f != nil {
		c.f.sendLine(c.proc, r)
	}
	if strings.HasPrefix(r.Message, "rows found stored that this process did not send") {
		h := countedHeal{}
		r.Attrs(func(a slog.Attr) bool {
			switch a.Key {
			case "partition":
				h.partition = int32(a.Value.Int64())
			case "day":
				h.day = int(a.Value.Int64())
			case "token":
				h.token = a.Value.String()
			case "part":
				h.parts = strings.Split(a.Value.String(), ",")
			}
			return true
		})
		c.t.cmu.Lock()
		c.t.counted = append(c.t.counted, h)
		c.t.cmu.Unlock()
	}
	if c.f != nil && r.Level >= slog.LevelWarn {
		var token, part string
		var day, shard int
		verify := false
		r.Attrs(func(a slog.Attr) bool {
			switch a.Key {
			case "verify_rollups":
				verify = true
			case "token":
				token = a.Value.String()
			case "part":
				part = a.Value.String()
			case "day":
				day = int(a.Value.Int64())
			case "shard":
				shard = int(a.Value.Int64())
			}
			return true
		})
		if strings.HasPrefix(r.Message, "the server logs do not say whether") {
			if token == "" { // no log has the part's creation: the line names the part itself
				token = c.f.tokenOfPart(shard, day, part)
			}
			c.f.uncheckedLine(bkey{shard, day, token})
		}
		if verify { // every RollupsUnverified(1) has exactly one such line, with the token of the INSERT it belongs to
			c.f.countLine(c.proc, strings.HasPrefix(r.Message, "rows found stored that this process did not send"), bkey{shard, day, token})
		}
	}
	if c.next != nil && c.next.Enabled(ctx, r.Level) {
		return c.next.Handle(ctx, r)
	}
	return nil
}
func (c *countLog) WithAttrs([]slog.Attr) slog.Handler { return c }
func (c *countLog) WithGroup(string) slog.Handler      { return c }

// rollupVerdict judges what rollup j (1..) counts for a row whose raw part is p: the class of an allowed
// deviation ("" if the count is right), or why it is wrong. giveUps: per process, how many identical retries it
// counted as given up. Caller holds f.mu.
func (f *fakeCH) rollupVerdict(j int, id identity, p *fpart, giveUps map[int]int) (class, bad string) {
	class, bad = f.rollupVerdict0(j, id, p, giveUps)
	if f.truth.dupUnitRows[id] {
		return f.dupUnitVerdict(j, id, giveUps) // raw holds the row twice: the rollup is judged against raw
	}
	// an hour whose rollup rows were rebuilt from raw (the operator's step without a raise, Connect running): the rollup
	// must equal raw for it afterwards. No excuse that comes from a push, a race, a retry or a count is accepted.
	// The rebuild vouches only for the row under the token it had in raw then: a row that raw got again under another
	// token (a replay after a delete and a raise) is judged as if there had been no rebuild.
	if tok, ok := f.truth.rebuiltTok[id]; bad == "" && ok && p.token == tok && f.truth.rebuilt[id.t/3600] {
		if strings.HasPrefix(class, "rollup_short_unchecked_") {
			class = "rollup_short_unchecked"
		}
		switch class {
		case "rollup_short_counted", "rollup_short_unchecked", "rollup_short_race", "rollup_short_stale", "rollup_short_late_claim", "rollup_short_index_reused", "rollup_short_repair_cut_by_keeper_outage",
			"rollup_over_race", "rollup_over_index_reused", "rollup_over_disk_lost_record":
			return "", fmt.Sprintf("REBUILD: the hour of row (%d,%d) was rebuilt from raw, and rollup %d still differs from raw afterwards (%s)", id.p, id.o, j, class)
		}
	}
	return class, bad
}

func (f *fakeCH) rollupVerdict0(j int, id identity, p *fpart, giveUps map[int]int) (class, bad string) {
	t := f.truth
	ps := t.pushes[j-1][id]
	if len(ps) == 1 {
		return "", ""
	}
	blind := func(k bkey) bool { evidence, ok := t.reused[k]; return ok && !evidence }
	if len(ps) > 1 {
		left, race, reused, disk, diskRec := 0, 0, 0, 0, 0
		for _, x := range ps {
			k := bkey{p.shard, p.day, x.token}
			switch {
			case x.left:
				left++
				if x.disk {
					disk++
				}
			case x.token != p.token && blind(k):
				reused++ // raw still had the record of the deleted unit, the rollup did not
			case x.token != p.token && !slices.Contains(t.raw[k], id) && f.anyFailed(k):
				race++ // pushed under another INSERT's token, whose own push had failed
			case x.token != p.token && !slices.Contains(t.raw[k], id) && t.recordCleared[pushKey{j, k}]:
				diskRec++ // the rollup's record of that token was cleared by a disk loss; the push has other rows than the token's raw part
			}
		}
		if len(ps)-left-race-reused-diskRec > 1 {
			return "", fmt.Sprintf("DOUBLE: pushed under %v, raw holds it under %s", ps, p.token)
		}
		if left > 0 && left == disk {
			return "rollup_over_disk_lost_raw_part", "" // raw lost the part with its only copy, the rollup kept its rows, the rows came again
		}
		if left > 0 {
			return "rollup_over_rows_left", ""
		}
		if reused > 0 {
			return "rollup_over_index_reused", ""
		}
		if diskRec > 0 && race == 0 {
			return "rollup_over_disk_lost_record", "" // documented limit: after a power cut verify_rollups.sh finds it
		}
		return "rollup_over_race", ""
	}
	return f.shortVerdict(j, id, p, giveUps)
}

// provenBefore: the event at a, number an, certainly came before the one at b, number bn. A tie with a number missing
// proves nothing, and a tie that proves nothing never excuses.
func provenBefore(a time.Time, an int, b time.Time, bn int) bool {
	return a.Before(b) || a.Equal(b) && an > 0 && bn > 0 && an < bn
}

// shortVerdict judges a rollup that lacks a row which raw holds in part p. Caller holds f.mu.
func (f *fakeCH) shortVerdict(j int, id identity, p *fpart, giveUps map[int]int) (class, bad string) {
	t := f.truth
	own := bkey{p.shard, p.day, p.token}
	if evidence, ok := t.reused[own]; ok && !evidence {
		return "rollup_short_index_reused", ""
	}
	if t.rollupLost[pushKey{j, own}] {
		// the rollup's part was lost with its only copy and its record cleared: did the sink count it?
		if f.wasCounted(id, p, own, giveUps) {
			return "rollup_short_disk_lost_rollup_part_counted", ""
		}
		// neither healed nor counted: expected to be silent if no process still held the row in a claim when it was lost
		at := t.rollupLostAt[id]
		for _, a := range t.acked[id] {
			if !a.After(at) {
				return "rollup_short_disk_lost_rollup_part_neither", ""
			}
		}
		// no process had acknowledged the row when its rollup part was lost: a claim held it. The same limit as above, but
		// only if a process acknowledged the row after the loss (the claim ended normally on the raw part); a row that
		// nobody ever acknowledged must come again with a push of its own, so its absence is a failure.
		for _, a := range t.acked[id] {
			if a.After(at) {
				return "rollup_short_disk_lost_rollup_part_neither_open_claim", ""
			}
		}
		return "", fmt.Sprintf("SHORT: the rollup part of %s was lost with the disk while a claim held the row, nobody acknowledged it afterwards and nobody counted it", p.token)
	}
	if !t.failed[pushKey{j, own}] {
		return "", fmt.Sprintf("SHORT: raw holds it under %s, whose push did not fail", p.token)
	}
	if f.keeper[j].has[own] || f.states != nil && f.states.pushed[pushKey{j, own}] || f.otherRows(j, own) {
		return "rollup_short_race", ""
	}
	if f.wasCounted(id, p, own, giveUps) {
		return "rollup_short_counted", ""
	}
	if why, ok := t.unchecked[own]; ok && why == "" {
		return "", fmt.Sprintf("SHORT: only unchecked although the logs were whole (%s)", p.token)
	} else if ok {
		simUncheckedAdd(why)
		return "rollup_short_unchecked_" + why, ""
	}
	if f.repairCutByOutage(id, p, own) {
		return "rollup_short_repair_cut_by_keeper_outage", "" // documented limit
	}
	// The push of the token failed and nobody counted it. The part is met by claims of other processes while young
	// (t.seen: only meetings younger than identical_retry_timeout are kept: those can heal). A claim that FINISHED
	// after meeting it young (its process acknowledged a row of the part) must have healed or counted: that is a bug.
	// If every claim that met it young ended without finishing (the process lost the partition, was stopped, or the
	// claim was cancelled, however long the process lived), the first claim that finished met the part old, and the
	// sink has no way to know: the documented residual (delivery.md (i)).
	for k, at := range t.seen {
		if k.part != p.id {
			continue
		}
		for _, rid := range t.raw[own] {
			a, ok := t.acked[rid][k.proc]
			if !ok {
				continue
			}
			an, sn := t.ackOrd[rid][k.proc], t.seenOrd[k]
			before := provenBefore(a, an, at, sn) // the acknowledgement came before the meeting: it finished no claim that had met the part
			if a.Equal(at) {
				simAckTie(before)
			}
			if !before {
				return "", fmt.Sprintf("SHORT: the push of %s failed, a claim of process %d met its part %s after its commit, finished (it acknowledged row (%d,%d); event %d, the meeting %d) and nobody counted it", p.token, k.proc, at.Sub(p.created).Round(time.Second), rid.p, rid.o, an, sn)
			}
		}
	}
	for k := range t.seen {
		if k.part == p.id {
			return "rollup_short_stale", "" // every claim that met it young ended without finishing
		}
	}
	return "rollup_short_late_claim", "" // nobody met it young: the claim that finished first saw it older than identical_retry_timeout
}

// anyFailed: a rollup push of the token failed after raw committed.
func (f *fakeCH) anyFailed(k bkey) bool {
	for j := 1; j <= len(f.truth.pushes); j++ {
		if f.truth.failed[pushKey{j, k}] {
			return true
		}
	}
	return false
}

// otherRows: rollup j took rows under k that k's raw part does not hold.
func (f *fakeCH) otherRows(j int, k bkey) bool {
	for id, ps := range f.truth.pushes[j-1] {
		for _, x := range ps {
			if x.token == k.token && !slices.Contains(f.truth.raw[k], id) {
				return true
			}
		}
	}
	return false
}

// wasCounted: the sink counted the row's raw part as unverified (RollupsUnverified), by a heal that gave up (its log
// line names the token) or by a process that gave up its identical retries of the token or found its rejected INSERT's
// rows stored (the count belongs to the token of that process's last failed INSERT). A count excuses ITS token only.
func (f *fakeCH) wasCounted(id identity, p *fpart, own bkey, _ map[int]int) bool {
	t := f.truth
	t.cmu.Lock()
	defer t.cmu.Unlock()
	for _, c := range t.counted {
		if c.partition == id.p && c.day == p.day && (c.token == p.token || contains(c.parts, f.partName(p))) {
			return true
		}
	}
	for proc, failed := range t.sent[own] {
		if failed && t.unverTok[proc][own] > 0 {
			if t.gaveUp[proc] == nil {
				t.gaveUp[proc] = map[bkey]bool{}
			}
			t.gaveUp[proc][own] = true
			return true
		}
	}
	// a process whose own INSERT with this row was rejected with a data error, and that then found the row stored
	// (another process's unit: loop.go, case sendDataErr, RollupsUnverified(1)): its count of THAT INSERT's token, and at
	// most as many parts as it counted
	for proc, rows := range t.dataErr {
		tok, ok := rows[id]
		if _, met := t.seen[seenKey{p.id, proc}]; !ok || !met {
			continue
		}
		used := t.dataUsed[proc][tok]
		if used[p.id] {
			return true
		}
		if t.unverTok[proc][tok] > len(used) {
			if t.dataUsed == nil {
				t.dataUsed = map[int]map[bkey]map[int]bool{}
			}
			if t.dataUsed[proc] == nil {
				t.dataUsed[proc] = map[bkey]map[int]bool{}
			}
			if t.dataUsed[proc][tok] == nil {
				t.dataUsed[proc][tok] = map[int]bool{}
			}
			t.dataUsed[proc][tok][p.id] = true
			return true
		}
	}
	return false
}

// tokenOfPart: the token of the raw part that a line of the sink names ("": no such part).
func (f *fakeCH) tokenOfPart(shard, day int, name string) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, p := range f.parts {
		if name != "" && p.shard == shard && p.day == day && f.partName(p) == name {
			return p.token
		}
	}
	return ""
}

// uncheckedLine: the sink's WARN that the server logs do not say whether the rollups of the token k are right. One
// WARN with a reason is enough: several processes may name the token.
func (f *fakeCH) uncheckedLine(k bkey) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.truth.unchecked == nil {
		f.truth.unchecked = map[bkey]string{}
	}
	if f.truth.unchecked[k] == "" {
		f.truth.unchecked[k] = f.uncheckedReason(k)
	}
}

// simUnchecked: rollup rows judged rollup_short_unchecked in this test binary, by reason.
var (
	simUncheckedMu sync.Mutex
	simUnchecked   = map[string]int{}
)

func simAckTie(ackFirst bool) {
	if ackFirst {
		simUncheckedAdd("tie_ack_first")
	} else {
		simUncheckedAdd("tie_met_first")
	}
}

func simUncheckedAdd(why string) {
	simUncheckedMu.Lock()
	simUnchecked[why]++
	simUncheckedMu.Unlock()
}

// SimUnchecked: the numbers of rollup_short_unchecked by reason, for the sweeps' output.
func SimUnchecked() string {
	simUncheckedMu.Lock()
	defer simUncheckedMu.Unlock()
	return fmt.Sprintf("silent or restarted %d, not flushed %d, two sets of rows %d, log rows lost (only reason) %d, denied %d; an acknowledgement and a meeting at one instant: meeting first %d, acknowledgement first %d",
		simUnchecked["silent"], simUnchecked["not_flushed"], simUnchecked["two_sets"], simUnchecked["log_lost"], simUnchecked["denied"],
		simUnchecked["tie_met_first"], simUnchecked["tie_ack_first"])
}

// uncheckedReason: why the server logs cannot decide now about the INSERTs under k, by what the simulator knows and not
// by what the sink says; "" if they can. log_lost holds for the whole replica, whatever the token: it comes last, so that
// its number is the rows that nothing narrower excuses. Caller holds f.mu.
func (f *fakeCH) uncheckedReason(k bkey) string {
	now := f.clock.Now()
	if f.originsErr != nil || f.noQueryLog || f.mvLogLag > 0 {
		return "denied" // or empty, or late: only direct tests set these
	}
	period := now.Add(-2*10*time.Minute - time.Hour) // the longest the sink reads back (judgeTokens)
	first := period
	if l := f.truth.sends[k]; len(l) > 0 && l[0].start.After(first) {
		first = l[0].start
	}
	for _, r := range f.reps[k.shard] { // silent now, or restarted since the token's first INSERT
		if up, ok := f.down[r]; ok && up.After(first) {
			return "silent"
		}
	}
	ct, _ := parseClaimToken(k.token)
	qids := map[string]bool{}
	late := false
	for _, q := range f.logs.queries {
		if q.ct == ct && q.qid != "" {
			qids[q.qid] = true
			late = late || q.flushed.After(now)
		}
	}
	for _, m := range f.logs.mvParts {
		late = late || qids[m.qid] && m.flushed.After(now)
	}
	for _, m := range f.logs.parts {
		late = late || qids[m.qid] && m.flushed.After(now)
	}
	if late {
		return "not_flushed"
	}
	some := ""
	for q := range qids {
		if some == "" {
			some = q
		}
		if !sameRows(q, some) {
			return "two_sets"
		}
	}
	for _, r := range f.reps[k.shard] {
		if slices.ContainsFunc(f.logs.gone, func(g goneRow) bool { return g.replica == r && g.at.After(period) }) {
			return "log_lost"
		}
	}
	return ""
}

type failedRowCell struct {
	partition int32
	token     string
}

// failedRowRawNotExact: condition 3 of reuse_failed_row_present. Raw must be exact at the end: any row lost or
// stored twice in a partition where such a reuse was excused fails it (the partition, not just the cell: a stricter
// reading). v: the violations so far.
func (t *truth) failedRowRawNotExact(v []string) (out []string) {
	for _, fr := range t.failedRow {
		for _, s := range v {
			if (strings.HasPrefix(s, "DUP") || strings.HasPrefix(s, "LOSS")) && strings.Contains(s, fmt.Sprintf("(%d,", fr.partition)) {
				out = append(out, fmt.Sprintf("REUSE %s: reuse_failed_row_present is excused only if raw is exact afterwards, but %s", fr.token, s))
				break
			}
		}
	}
	return out
}
