package sink

import (
	"math/rand"
	"os"
	"time"
)

// Power loss: parts a replica committed or fetched shortly before it crashed are gone from ITS disk (ClickHouse
// does not fsync parts), raw and each rollup table drawn independently. Measured on 26.8.55.16 (sink-reuse-facts.md,
// "crash and parts lost from disk"; SIGKILL, then the part's files removed, then a restart; Keeper never harmed):
//
//   - a part the other replica holds too: the other shows it, the damaged one fetches it again (0.5 s). Until a
//     holder is up Keeper still lists the part, uncovered (setDown's rule for parts only a down replica holds);
//   - the only copy: the rows never come back and Keeper lists nothing uncovered. An EMPTY part of the same name
//     stands in for about 30 s after the restart: that table's deduplication record is alive and a same-token INSERT
//     is deduplicated with no row. Then the table's record is cleared. Tables that kept their part keep their record.
//   - the replica's query_log rows of the last seconds can go with it.
//
// noDiskLoss (SANZU_NO_DISK_LOSS=1): the crash stays, diskLoss takes no part and no log row.
var noDiskLoss = os.Getenv("SANZU_NO_DISK_LOSS") != ""

// rawSafe (SANZU_DISK_LOSS=rollups): a crash never takes a raw part (raw is fsynced); rollup parts and the last
// query_log rows are still lost. The same draws as without it.
var rawSafe = os.Getenv("SANZU_DISK_LOSS") == "rollups"

const diskLossWindow = 30 * time.Second
const emptyPartLife = 30 * time.Second

// clearAt: the record of the token in keeper table j is cleared at the time (the empty part is gone).
type clearAt struct {
	at time.Time
	j  int
	k  bkey
}

// forgetRecord removes one record of keeper table j. Caller holds f.mu.
func (f *fakeCH) forgetRecord(j int, k bkey) {
	t := f.keeper[j]
	if !t.has[k] {
		return
	}
	if j > 0 {
		f.truth.recordCleared[pushKey{j, k}] = true // a later push under the token is not deduplicated here
	}
	delete(t.has, k)
	delete(t.at, k)
	for i, x := range t.order {
		if x == k {
			t.order = append(t.order[:i:i], t.order[i+1:]...)
			break
		}
	}
}

// clearDue clears the records whose empty part has gone. Caller holds f.mu.
func (f *fakeCH) clearDue() {
	if f.keeperOut() {
		return
	}
	if f.states == nil || len(f.states.clears) == 0 {
		return
	}
	now := f.clock.Now()
	kept := f.states.clears[:0]
	for _, c := range f.states.clears {
		if c.at.After(now) {
			kept = append(kept, c)
			continue
		}
		f.forgetRecord(c.j, c.k)
	}
	f.states.clears = kept
}

// diskLoss: the replicas crash now (setDown has been called) and lose recent parts and log rows from disk. It
// returns the rows of raw parts whose only copy is gone.
func (f *fakeCH) diskLoss(reps []string, r *rand.Rand) map[identity]bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	now := f.clock.Now()
	gone := map[identity]bool{}
	since := func(p *fpart, rep string) (time.Time, bool) {
		if p.local == rep {
			return p.created, true
		}
		if t, ok := p.visibleAt[rep]; ok && !t.After(now) {
			return t, true
		}
		return time.Time{}, false
	}
	crashed := map[string]bool{}
	for _, rep := range reps {
		crashed[rep] = true
	}
	var kept []*fpart
	var lostToks []bkey // tokens of which this loss took a raw part's only copy
	for _, p := range f.parts {
		if !p.inKeeper || len(p.rows) == 0 {
			kept = append(kept, p)
			continue
		}
		// per table (0 raw, 1.. rollups): the crashed replicas that lose their copy
		lost := make([]map[string]bool, f.cfg.rollups+1)
		any := false
		for _, rep := range reps {
			if !contains(f.reps[p.shard], rep) {
				continue
			}
			at, ok := since(p, rep)
			if !ok || now.Sub(at) > diskLossWindow {
				continue
			}
			for j := range lost {
				if r.Intn(2) == 0 && !(j == 0 && (rawSafe || f.rawSafe)) {
					if lost[j] == nil {
						lost[j] = map[string]bool{}
					}
					lost[j][rep] = true
					any = true
				}
			}
		}
		if !any {
			kept = append(kept, p)
			continue
		}
		k := bkey{p.shard, p.day, p.token}
		evicted := r.Intn(3) == 0
		if noDiskLoss { // the same draws as with loss, no effect
			kept = append(kept, p)
			continue
		}
		// a copy survives on a replica that holds the part and did not lose it
		holderUp := func(j int) (time.Time, bool) {
			var first time.Time
			ok := false
			for _, rep := range f.reps[p.shard] {
				if lost[j][rep] || f.dropped[rep] {
					continue
				}
				if _, has := since(p, rep); !has {
					continue
				}
				up := laterOf(now, f.down[rep])
				if !ok || up.Before(first) {
					first, ok = up, true
				}
			}
			return first, ok
		}
		for j := range lost {
			if len(lost[j]) == 0 {
				continue
			}
			if up, ok := holderUp(j); ok && j == 0 {
				// fetched again from the other replica
				for rep := range lost[0] {
					p.visibleAt[rep] = laterOf(f.down[rep], up).Add(time.Second)
				}
				f.disk.refetched++
				continue
			} else if ok {
				f.disk.refetched++ // a rollup part: its rows are in the rollup already
				continue
			}
			// the only copy of table j is gone. The table's cleanup may have pushed the record out just before the
			// crash (a busy shard): the record goes with the rows. A table that refetches its part keeps its record.
			if evicted {
				f.forgetRecord(j, k)
			}
			alive := f.keeper[j].has[k]
			restart := now
			for rep := range lost[j] {
				restart = laterOf(restart, f.down[rep])
			}
			if alive {
				f.states.clears = append(f.states.clears, clearAt{restart.Add(emptyPartLife), j, k})
			} else {
				f.disk.expired++
			}
			if j == 0 {
				f.disk.onlyCopy++
				f.diskOnlyCopyLog(p)
				lostToks = append(lostToks, k)
				for _, row := range p.rows {
					id := identity{row.p, row.o, row.t}
					gone[id] = true
					f.truth.diskRaw(id, now)
				}
				p = nil
				break
			}
			for _, row := range p.rows {
				id := identity{row.p, row.o, row.t}
				f.truth.diskRollup(j, id, k, now)
				delete(f.rollup[j-1], id)
			}
			f.disk.rollupLost++
		}
		if p != nil {
			kept = append(kept, p)
		}
	}
	f.parts = kept
	f.markDiskLostUnits(lostToks)
	// the crashed replicas' query_log rows of the last seconds
	for _, rep := range reps {
		f.logs.queries = filterQueries(f.logs.queries, func(q queryRow) bool {
			if q.replica == rep && now.Sub(q.at) <= diskLossWindow && r.Intn(10) < 8 && !noDiskLoss {
				f.logs.gone = append(f.logs.gone, goneRow{q, "crash"})
				f.logs.lost++
				return true
			}
			return false
		})
	}
	f.note("DISK LOSS on %v: %d raw rows without a copy", reps, len(gone))
	return gone
}

func filterQueries(l []queryRow, drop func(queryRow) bool) []queryRow {
	out := l[:0:0]
	for _, q := range l {
		if !drop(q) {
			out = append(out, q)
		}
	}
	return out
}

// diskOnlyCopyLog counts whether a live server still has a finished log row of the lost part's unit. Caller holds f.mu.
func (f *fakeCH) diskOnlyCopyLog(p *fpart) {
	for _, q := range f.logs.queries {
		if q.finished && q.ct.shard == p.shard+1 && q.ct.day == p.day && q.ct.gen == p.gen && q.ct.n+1 >= int(p.unit) && q.ct.partition == p.rows[0].p {
			f.disk.logKept++
			return
		}
	}
	f.disk.logLost++
}

// diskStats are the reach counters of the state.
type diskStats struct {
	onlyCopy, rollupLost, refetched, expired, logKept, logLost, rebuilds int
}

func laterOf(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}
	return a
}

// delivered notes that a block of these rows, which a process read at readAt, was ACKNOWLEDGED (not a mere read: a
// zombie may read a row, never write it and be killed).
func (f *fakeCH) delivered(rows []Row, readAt time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, r := range rows {
		id := identity{r.Partition, r.Offset, r.Time}
		if readAt.After(f.truth.delivered[id]) {
			f.truth.delivered[id] = readAt
		}
	}
}

// ack: process proc acknowledged the block of these rows now.
func (f *fakeCH) ack(proc int, rows []Row) {
	f.watchProc(proc)
	f.mu.Lock()
	defer f.mu.Unlock()
	now := f.clock.Now()
	for _, r := range rows {
		id := identity{r.Partition, r.Offset, r.Time}
		if f.truth.acked[id] == nil {
			f.truth.acked[id] = map[int]time.Time{}
		}
		f.truth.acked[id][proc] = now
		if f.truth.ackOrd == nil {
			f.truth.ackOrd = map[identity]map[int]int{}
		}
		if f.truth.ackOrd[id] == nil {
			f.truth.ackOrd[id] = map[int]int{}
		}
		f.truth.order++
		f.truth.ackOrd[id][proc] = f.truth.order
	}
}

// diskLossConfirmed (disk_loss_confirmed): raw's only copy of the row was lost, and a process had confirmed the
// row as stored BEFORE that crash and acknowledged its block AFTER it, with no new read of the row from Kafka
// after the crash. A row that no process had confirmed stays a LOSS: its claim had to look it up again.
func (f *fakeCH) diskLossConfirmed(id identity) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	at, lost := f.truth.diskRaws[id]
	if !lost || !f.truth.delivered[id].Before(at) { // a block read in the instant of the loss is not known to be older
		return false
	}
	for proc, c := range f.truth.confirmed[id] {
		if c.Before(at) && f.truth.acked[id][proc].After(at) {
			return true
		}
	}
	return false
}

// rebuildRollups is runbook step 5 ("compare, then rebuild those hours from raw"): every rollup's rows are
// deleted and recomputed from the committed raw parts. Connect is stopped. The deduplication records of the
// rollups stay, so an identical re-send of an old token is still deduplicated there.
func (f *fakeCH) rebuildRollups() {
	f.mu.Lock()
	defer f.mu.Unlock()
	for j := range f.rollup {
		f.rollup[j] = map[identity]int{}
		f.truth.pushes[j] = map[identity][]push{}
	}
	for _, p := range f.parts {
		if !p.inKeeper {
			continue
		}
		for _, row := range p.rows {
			id := identity{row.p, row.o, row.t}
			for j := range f.rollup {
				f.rollup[j][id]++
				f.truth.pushes[j][id] = append(f.truth.pushes[j][id], push{token: p.token})
			}
		}
	}
	f.disk.rebuilds++
	f.note("REBUILD rollups from raw")
}

// rebuildHour is the operator's rebuild of one hour of every rollup from raw, without a raise and with Connect
// running: the hour's rows are deleted from the rollups and recomputed from the committed raw parts. Raw, the
// generation and the deduplication records of the rollups stay (an identical push of an old token is still dropped
// where its record exists, and pushes where it does not: that is what the hour's 60 minutes of quiet are for).
func (f *fakeCH) rebuildHour(hour int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for j := range f.rollup {
		for id := range f.rollup[j] {
			if id.t/3600 == hour {
				delete(f.rollup[j], id)
			}
		}
		for id := range f.truth.pushes[j] {
			if id.t/3600 == hour {
				delete(f.truth.pushes[j], id)
			}
		}
	}
	for _, p := range f.parts {
		if !p.inKeeper {
			continue
		}
		for _, row := range p.rows {
			if row.t/3600 != hour {
				continue
			}
			id := identity{row.p, row.o, row.t}
			for j := range f.rollup {
				f.rollup[j][id]++
				f.truth.pushes[j][id] = append(f.truth.pushes[j][id], push{token: p.token})
				if j == 0 {
					if f.truth.rebuiltTok == nil {
						f.truth.rebuiltTok = map[identity]string{}
					}
					f.truth.rebuiltTok[id] = p.token // what the rebuild vouches for: this row under this raw token
				}
			}
		}
	}
	for id, tok := range f.truth.rebuiltTok {
		if id.t/3600 == hour && tok != "" {
			if f.truth.rebuiltCopies == nil {
				f.truth.rebuiltCopies = map[identity]int{}
			}
			f.truth.rebuiltCopies[id] = int(f.rollup[0][id])
		}
	}
	if f.truth.rebuilt == nil {
		f.truth.rebuilt = map[int64]bool{}
	}
	f.truth.rebuilt[hour] = true
	f.note("REBUILD of the hour %s from raw (no raise)", time.Unix(hour*3600, 0).UTC().Format("2006-01-02 15:04"))
}

// rebuiltHour: the hour was rebuilt already.
func (f *fakeCH) rebuiltHour(hour int64) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.truth.rebuilt[hour]
}

// markDiskLostUnits: of the tokens that lost a raw part's only copy just now, those of which NO raw part is left: every
// raw row the unit had then is gone with the disk. A unit that still shows a row does not count (the sink can see that
// its number is used). Caller holds f.mu.
func (f *fakeCH) markDiskLostUnits(toks []bkey) {
next:
	for _, k := range toks {
		for _, p := range f.parts {
			if p.inKeeper && p.shard == k.shard && p.day == k.day && p.token == k.token && len(p.rows) > 0 {
				continue next
			}
		}
		if f.truth.diskLostTok == nil {
			f.truth.diskLostTok = map[bkey]bool{}
		}
		f.truth.diskLostTok[k] = true
	}
}
