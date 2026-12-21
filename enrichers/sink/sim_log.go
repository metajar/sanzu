package sink

import (
	"context"
	"math/rand"
	"slices"
	"time"
)

// The fake's server logs and sanzu.sink_generation.
//
//   - Every INSERT under a unit token is logged in the query_log of the replica that took it, and (states on)
//     of the replica it was sent to, which may belong to another shard: QueryFinish if the query ended
//     without an error, its answer lost or not; an exception otherwise.
//   - Every INSERT attempt with a query id that reached raw is logged in part_log: a part created, or not.
//   - An entry can be read once it is flushed (states on: up to 7.5 s later), from a replica that is up. A
//     replica that crashes loses what it had not flushed (crash); rows can be lost later too (loseLogs).
//   - Each replica shows a generation some time after the raise, one that is down after it is back.

// queryRow is a row of a replica's system.query_log.
type queryRow struct {
	ct       claimToken
	replica  string
	at       time.Time // event_time
	flushed  time.Time // readable from then on
	finished bool      // type = QueryFinish
	qid      string    // the INSERT attempt it belongs to (its QueryID)
}

// goneRow: a query_log row that was removed: "lost" (loseLogs) or "crash" (never flushed).
type goneRow struct {
	queryRow
	why string
}

// partRow is a NewPart row of a replica's system.part_log.
type partRow struct {
	qid     string
	replica string
	flushed time.Time
	created bool // false: error 389 (deduplicated), or a part that was not committed
	at      time.Time
	part    *fpart // with created: the part
	rows    int64  // its rows then
}

// mvRow is a NewPart row of a rollup target's part_log, as the server writes it: for each rollup the query id of the
// INSERT that CREATED its part; a push that the rollup dropped (its record existed) is an error 389 (dedup); a push
// that failed is neither.
type mvRow struct {
	qid     string
	replica string
	table   int // the rollup, 1..
	flushed time.Time
	created bool
	dedup   bool
}

// genRow: replica shows generation gen from `at` on.
type genRow struct {
	replica    string
	gen        uint32
	usable, at time.Time
}

type serverLogs struct {
	queries []queryRow
	parts   []partRow
	mvParts []mvRow              // the rollup targets' part_log
	ended   map[string]time.Time // per attempt: from when on its absence from the logs means something
	gens    []genRow
	gone    []goneRow // rows that left queries, and why: the proof of which rule excuses a reused index
	// countFailed (broken variant of R4): FinishedUnits also counts the INSERTs that failed
	countFailed bool
	// reach counters
	failed, forwarded, unflushed, lost, partialReads, oldGenShown, oldGenCommits int
	failedOnly                                                                   int // failed INSERTs whose unit no finished INSERT used and raw does not hold, as a read met them
}

// flushLag: the logs flush every 7.5 s. Caller holds f.mu.
func (f *fakeCH) flushLag() time.Duration {
	if f.states == nil {
		return 0
	}
	return time.Duration(f.states.rng.Int63n(int64(7500 * time.Millisecond)))
}

// initiator: the replica the INSERT is sent to: any that is up (states on), else the one that takes it.
// Caller holds f.mu.
func (f *fakeCH) initiator(rep string) string {
	if f.states == nil {
		return rep
	}
	var up []string
	for _, r := range f.allReplicas() {
		if !f.isDown(r) {
			up = append(up, r)
		}
	}
	if len(up) == 0 {
		return rep
	}
	return up[f.states.rng.Intn(len(up))]
}

// logQuery logs the end of an INSERT on the replica that took it and on the one it was sent to. Caller holds f.mu.
func (f *fakeCH) logQuery(req InsertRequest, rep, initiator string, finished bool) {
	ct, ok := parseClaimToken(req.Token)
	if !ok || !ct.units {
		return
	}
	now := f.clock.Now()
	if !finished {
		f.logs.failed++
	}
	reps := []string{rep}
	if initiator != rep {
		reps = append(reps, initiator)
		f.logs.forwarded++
	}
	for _, r := range reps {
		if f.isDown(r) {
			continue // it went down while it worked on the INSERT
		}
		f.logs.queries = append(f.logs.queries, queryRow{ct: ct, replica: r, at: now, flushed: now.Add(f.flushLag()), finished: finished, qid: req.QueryID})
	}
}

// logPart logs what an INSERT attempt did to raw, on the replica that took it: it created p, or nothing (nil). Caller
// holds f.mu.
func (f *fakeCH) logPart(qid, rep string, p *fpart) {
	if qid == "" {
		return
	}
	r := partRow{qid: qid, replica: rep, at: f.clock.Now(), flushed: f.clock.Now().Add(f.flushLag())}
	if p != nil {
		r.created, r.part, r.rows = true, p, int64(len(p.rows))
	}
	f.logs.parts = append(f.logs.parts, r)
}

// logMV logs what an INSERT attempt's push did to rollup j, on the replica that took it. Caller holds f.mu.
func (f *fakeCH) logMV(qid, rep string, j int, created, dedup bool) {
	if qid == "" || !created && !dedup {
		return // a push whose commit throws leaves no part_log row
	}
	f.logs.mvParts = append(f.logs.mvParts, mvRow{qid, rep, j, f.clock.Now().Add(f.flushLag()), created, dedup})
}

// mvFromLog (the strict form, for a check that looks at the INSERT that created each table's part): whether the part_log
// of every rollup says that the INSERT qid created its part there (readable now).
// Caller holds f.mu.
func (f *fakeCH) mvFromLog(qid string) bool {
	now := f.clock.Now()
	for j := 1; j <= f.cfg.rollups; j++ {
		ok := false
		for _, m := range f.logs.mvParts {
			if m.qid == qid && m.table == j && m.created && !m.flushed.After(now) && !f.isDown(m.replica) {
				ok = true
				break
			}
		}
		if !ok {
			return false
		}
	}
	return true
}

// mvFromLogSQL: the rule of PartOrigins (e95f656). Per rollup table only a NewPart row with error 0 shows that the part
// was created; a 389 (dropped push) or any other error does not. The creator may be any INSERT that carried the token
// (the INSERT's own id, or any query_log row of the token, also one that failed later), not only a finished one.
// (A1 will narrow it: the creator must also have carried the same rows, by the fingerprint of its query id.)
// Caller holds f.mu.
func (f *fakeCH) mvFromLogSQL(qid, token string) bool {
	now := f.clock.Now()
	ct, ok := parseClaimToken(token)
	qids := map[string]bool{qid: true}
	if ok {
		for _, q := range f.logs.queries {
			if q.ct == ct && q.qid != "" && !q.flushed.After(now) && !f.isDown(q.replica) {
				qids[q.qid] = true
			}
		}
	}
	for j := 1; j <= f.cfg.rollups; j++ {
		found := false
		for _, m := range f.logs.mvParts {
			if m.table == j && m.created && qids[m.qid] && !m.flushed.After(now) && !f.isDown(m.replica) {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

// attemptEnded: HTTPBackend.attemptEnded.
func (f *fakeCH) attemptEnded(qid string, err error) {
	if qid == "" || f.states == nil {
		return
	}
	at := f.clock.Now().Add(logFlushed)
	if err != nil {
		at = at.Add(30 * time.Second) // InsertTimeout
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.logs.ended == nil {
		f.logs.ended = map[string]time.Time{}
	}
	f.logs.ended[qid] = at
}

// crash: a replica that goes down loses the log entries it had not flushed. Caller holds f.mu.
func (f *fakeCH) crash(replica string) {
	now := f.clock.Now()
	n := len(f.logs.queries) + len(f.logs.parts)
	f.logs.queries = slices.DeleteFunc(f.logs.queries, func(q queryRow) bool {
		gone := q.replica == replica && q.flushed.After(now)
		if gone {
			f.logs.gone = append(f.logs.gone, goneRow{q, "crash"})
		}
		return gone
	})
	f.logs.parts = slices.DeleteFunc(f.logs.parts, func(p partRow) bool { return p.replica == replica && p.flushed.After(now) })
	f.logs.mvParts = slices.DeleteFunc(f.logs.mvParts, func(p mvRow) bool { return p.replica == replica && p.flushed.After(now) })
	f.logs.unflushed += n - len(f.logs.queries) - len(f.logs.parts)
}

// loseLogs removes the query_log rows of a replica with event_time in [from, to) (its TTL, a TRUNCATE, a lost disk).
func (f *fakeCH) loseLogs(replica string, from, to time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := len(f.logs.queries)
	f.logs.queries = slices.DeleteFunc(f.logs.queries, func(q queryRow) bool {
		gone := q.replica == replica && !q.at.Before(from) && q.at.Before(to)
		if gone {
			f.logs.gone = append(f.logs.gone, goneRow{q, "lost"})
		}
		return gone
	})
	f.logs.lost += n - len(f.logs.queries)
	f.note("LOSE query_log of %s: %d rows in [%s, %s)", replica, n-len(f.logs.queries), from.Format("15:04:05"), to.Format("15:04:05"))
}

// FinishedUnits (R4): the highest index per cell and generation among the finished INSERTs that name the shard.
func (f *fakeCH) FinishedUnits(ctx context.Context, q FinishedQuery) ([]FinishedUnit, []string, error) {
	return f.FinishedUnitsBy(-1, ctx, q)
}

// FinishedUnitsBy: FinishedUnits for process proc (-1: unknown); the fake remembers what each process read.
func (f *fakeCH) FinishedUnitsBy(proc int, ctx context.Context, q FinishedQuery) ([]FinishedUnit, []string, error) {
	f.tick()
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.unreachable(-1) {
		return nil, nil, errConn
	}
	var silent []string
	asked := map[string]bool{}
	for _, r := range f.allReplicas() { // every server's log counts
		asked[r] = !f.isDown(r)
		if !asked[r] && slices.Contains(q.Replicas, r) {
			silent = append(silent, r)
		}
	}
	if len(silent) > 0 {
		f.logs.partialReads++
	}
	now := f.clock.Now()
	f.reads = append(f.reads, historyRead{proc, q.Shard, q.Since, q.Until, now, asked})
	// system tables hold whole seconds: event_time >= toDateTime(since) AND event_time < toDateTime(until)
	since, until := q.Since.Unix(), q.Until.Unix()
	high := map[historyKey]int{} // 1 + the highest index that finished (0: none)
	low := map[historyKey]int{}  // the lowest index, failed INSERTs too
	for _, l := range f.logs.queries {
		if !asked[l.replica] || l.flushed.After(now) || l.at.Unix() < since || l.at.Unix() >= until ||
			l.ct.topic != q.Topic || l.ct.shard != q.Shard+1 || l.ct.shards != q.Shards {
			continue
		}
		k := historyKey{l.ct.day, l.ct.partition, l.ct.gen}
		if n, ok := low[k]; !ok || l.ct.n < n {
			low[k] = l.ct.n
		}
		high[k] = max(high[k], 0)
		if !l.finished {
			if f.unusedUnit(l.ct) {
				f.logs.failedOnly++
			}
			if !f.logs.countFailed {
				continue
			}
		}
		high[k] = max(high[k], l.ct.n+1)
	}
	var out []FinishedUnit
	for k, n := range high {
		out = append(out, FinishedUnit{Day: k.day, Partition: k.p, Gen: k.gen, Index: n - 1, Lowest: low[k]})
	}
	slices.SortFunc(out, func(a, b FinishedUnit) int {
		if a.Day != b.Day {
			return a.Day - b.Day
		}
		if a.Partition != b.Partition {
			return int(a.Partition - b.Partition)
		}
		return int(int64(a.Gen) - int64(b.Gen))
	})
	return out, silent, nil
}

// unusedUnit: no committed part holds the token's unit. Caller holds f.mu.
func (f *fakeCH) unusedUnit(ct claimToken) bool {
	for _, p := range f.parts {
		if p.inKeeper && p.shard == ct.shard-1 && p.day == ct.day && p.gen == ct.gen && p.unit == uint32(ct.n+1) && len(p.rows) > 0 && p.rows[0].p == ct.partition {
			return false
		}
	}
	return true
}

// InsertCreated: HTTPBackend.InsertCreated. "Not created" needs every attempt logged, or every replica of the
// shard to answer, one attempt logged, and the others ended long enough ago to have been flushed.
func (f *fakeCH) InsertCreated(ctx context.Context, day int, shard int, qids []string) (created, known bool, err error) {
	f.tick()
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.unreachable(-1) {
		return false, false, errConn
	}
	if f.noQueryLog {
		return false, false, nil
	}
	if f.originsErr != nil {
		return false, false, f.originsErr
	}
	now := f.clock.Now()
	logged := map[string]bool{}
	for _, p := range f.logs.parts {
		if f.isDown(p.replica) || p.flushed.After(now) || !contains(qids, p.qid) {
			continue
		}
		if p.created {
			return true, true, nil
		}
		logged[p.qid] = true
	}
	if len(logged) == 0 {
		return false, false, nil
	}
	missing := false
	for _, q := range qids {
		if logged[q] {
			continue
		}
		missing = true
		if now.Before(f.logs.ended[q]) {
			return false, false, nil
		}
	}
	return false, !missing || !f.anyDown(f.reps[shard]), nil
}

// raise is the operator's raise_generation.sh: gen = greatest(now, max(gen)+1), usable after wait. Each replica
// shows it after up to lag, one that is down when it is back.
func (f *fakeCH) raise(wait, lag time.Duration) uint32 {
	f.mu.Lock()
	defer f.mu.Unlock()
	now := f.clock.Now()
	g := uint32(now.Add(f.raiseAhead).Unix()) // raiseAhead: a clock that ran ahead of the real time
	f.raiseAhead = 0
	for _, r := range f.logs.gens {
		g = max(g, r.gen+1)
	}
	reps := f.allReplicas()
	first := -1 // the replica that took the INSERT (a live one: the operator's connection works) shows it at once
	if lag > 0 {
		var live []int
		for i, r := range reps {
			if !f.isDown(r) && !f.dropped[r] {
				live = append(live, i)
			}
		}
		if len(live) > 0 {
			first = live[f.lagRNG().Intn(len(live))]
		}
	}
	for i, r := range reps {
		at := now
		if lag > 0 && i != first {
			at = at.Add(time.Duration(f.lagRNG().Int63n(int64(lag))))
		}
		if u := f.down[r]; u.After(at) {
			at = u.Add(time.Second)
		}
		f.logs.gens = append(f.logs.gens, genRow{replica: r, gen: g, usable: now.Add(wait).Truncate(time.Second), at: at})
	}
	f.note("RAISE generation %d, usable from %s", g, now.Add(wait).Format("15:04:05"))
	return g
}

func (f *fakeCH) lagRNG() *rand.Rand {
	if f.states != nil {
		return f.states.rng
	}
	return f.rng
}

// genOf: what the replica shows of sanzu.sink_generation now. Caller holds f.mu.
func (f *fakeCH) genOf(replica string) ReplicaGen {
	now := f.clock.Now()
	g := ReplicaGen{Replica: replica, Now: now.Truncate(time.Second)}
	newest := uint32(0)
	for _, r := range f.logs.gens {
		newest = max(newest, r.gen)
		if r.replica == replica && !r.at.After(now) && r.gen > g.Gen {
			g.Gen, g.UsableFrom = r.gen, r.usable
		}
	}
	if g.Gen < newest {
		f.logs.oldGenShown++
	}
	return g
}

// historyRead: one read of the INSERT history by a process: what it could have seen.
type historyRead struct {
	proc         int
	shard        int // 0-based
	since, until time.Time
	at           time.Time
	asked        map[string]bool // the servers that answered
}

// readSince: process proc read the INSERT history of the shard on the row's server after the row was flushed and
// no later than by, and the row's time lay inside the span of that read: the sink had the row.
func (f *fakeCH) readSince(proc int, l queryRow, by time.Time) bool {
	for _, r := range f.reads {
		if r.proc == proc && r.shard+1 == l.ct.shard && r.asked[l.replica] && !r.at.Before(l.flushed) && !r.at.After(by) &&
			l.at.Unix() >= r.since.Unix() && l.at.Unix() < r.until.Unix() {
			return true
		}
	}
	return false
}
