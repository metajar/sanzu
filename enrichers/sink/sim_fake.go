package sink

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// vclock is a shared virtual clock: Sleep advances it instead of waiting, so
// timeouts of minutes elapse in microseconds and tests stay fast.
//
// wall: use package time instead (the states sweep runs in a testing/synctest bubble, whose time only
// moves when every goroutine waits: concurrent sleeps overlap, as on a real cluster, instead of adding up).
type vclock struct {
	ns   atomic.Int64
	wall bool
}

func newVClock() *vclock {
	c := &vclock{}
	c.ns.Store(time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC).UnixNano())
	return c
}
func (c *vclock) Now() time.Time {
	if c.wall {
		return time.Now().Round(0).UTC()
	}
	return time.Unix(0, c.ns.Load()).UTC()
}
func (c *vclock) Add(d time.Duration) {
	if c.wall {
		time.Sleep(d)
		return
	}
	c.ns.Add(int64(d))
}
func (c *vclock) Sleep(ctx context.Context, d time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if c.wall {
		return realSleep(ctx, d)
	}
	c.ns.Add(int64(d))
	runtime.Gosched()
	return ctx.Err()
}

type missKey struct {
	partition int32
	day       int
	first     int64
}

type faultCfg struct {
	liveOutage  bool    // Keeper outages shaped like the live one (see Insert)
	pErrBefore  float64 // INSERT fails before any effect
	pLostReply  float64 // INSERT applied, reply lost
	pMVFail     float64 // a rollup push fails after the raw commit
	pMVLong     float64 // ... and keeps failing for ~100 attempts
	p319        float64 // Keeper outcome unknown: local part, error 319
	pLookupErr  float64
	pDetailMiss float64 // a detail query finds nothing although every replica answers (a merge replaced the part between the lookup and the detail query); the next lookup sees it
	pLogLost    float64 // per rollup push: it commits, its part_log row is lost and the INSERT ends with 159 (own source logRNG)
	pOutage     float64 // per INSERT: Keeper goes away at its commit for 1 to 40 minutes (drawn from outRNG only, so seeds without it stay)
	pOvertake   float64 // per rollup push: other INSERTs run between the raw commit and the push (drawn from ovRNG only)
	pDown       float64 // per op: a replica goes down
	downMax     time.Duration
	lagMax      time.Duration // replication lag to the other replicas
	delayMax    time.Duration // time between an INSERT's pre-check and its commit (zombie lateness)
	pActivate   float64       // a commit whose part goes Active on its replica late (Keeper commit first)
	activateMax time.Duration
	window      int // dedup window in blocks (0 = 100000)
	rollups     int
}

type fpart struct {
	id          int
	seq         int // per-shard sequence: part names repeat across shards, like 20261209_0_0_0
	shard       int
	day         int
	token       string
	gen, unit   uint32 // sanzu_unit of its rows (one INSERT, one unit)
	rows        []frow
	qid         string // the INSERT that created it
	mvDropped   bool   // the INSERT that created it was cancelled after the raw commit (rollup pushes lost)
	local       string
	created     time.Time
	visibleAt   map[string]time.Time
	inKeeper    bool
	discardAt   time.Time // zero: never
	silentUntil time.Time // committed in Keeper, not Active anywhere and in no replica's queue yet
	// pushes: per rollup (1..) what became of the push of this copy's rows (notePush, sim_ops.go)
	pushes map[int]string
}

type frow struct {
	p    int32
	o    int64
	t    int64
	body string
}

type bkey struct {
	shard int
	day   int
	token string
}

type keeperTable struct {
	has     map[bkey]bool
	order   []bkey
	at      map[bkey]time.Time // creation time of each record (Keeper's ctime)
	created map[int]int64      // per shard: records ever created (Keeper's cversion, as DedupStats reads it)
}

type fakeCH struct {
	mu    sync.Mutex
	clock *vclock
	rng   *rand.Rand
	cfg   faultCfg
	S     int
	reps  [][]string

	// logs: system.query_log, system.part_log and sanzu.sink_generation (sim_log.go)
	logs serverLogs
	// truth: what happened to every rollup push (sim_truth.go)
	truth *truth
	// rawRecordLost: when a fault took raw's deduplication record of a token (not the table's own eviction); dupHealed:
	// the rows that dupRecordLostHealed excused (sim_ops.go)
	rawRecordLost map[bkey][]time.Time
	dupHealed     map[identity]string       // and the class
	sendLines     map[sendLineKey]*sendLine // the sink's line before it sends under a token: a claim or a heal
	// script (test hook): forces the outcome of an INSERT before the random faults are drawn
	script func(req InsertRequest) *scripted
	// mislabel (test hook): the identity a row is stored under (its JSON says another partition,
	// offset or time than its Kafka metadata)
	mislabel func(r *Row) (p int32, o, t int64)

	parts      []*fpart
	nextID     int
	shardSeq   map[int]int
	keeper     []*keeperTable // 0 raw, 1.. rollups
	disk       diskStats      // power-loss reach counters (sim_disk.go)
	rollup     []map[identity]int
	mvFail     map[bkey]int
	down       map[string]time.Time
	lookupSkip map[string]bool // replicas the row lookup does not read (they are up for everything else)
	dropped    map[string]bool // SYSTEM DROP REPLICA: Keeper forgets the replica and the parts only it listed
	// ghost: (p,o,0): another row (other time_received/exporter) holds this identity: lookups hit it. Detail lists it
	// only for the ghosts in ghostShow, and then only when the real query would return it: the real filter is one
	// time_received RANGE over the claim (smallest to largest of q.Times), so the foreign row (own time +- 1 s) is
	// listed if one of the two lies inside that range. It has a part of its own ("foreign-<p>-<o>"), Gen 0, Unit 0,
	// is old and in Keeper, and shows on every replica that answers.
	ghost     map[identity]bool
	ghostShow map[identity]bool // the ghosts that detail may list
	bad       map[identity]bool // rows whose INSERT fails with a data error (key: p,o only, t=0)
	onTick    func()
	ops       int

	insertCalls, lookupCalls int
	committedQ               map[string]bool                // QueryIDs of the attempts that committed their rows to raw
	raiseAhead               time.Duration                  // the next raise takes now+this as its number (a clock that ran ahead)
	reads                    []historyRead                  // every read of the INSERT history (FinishedUnitsBy)
	claimProc                map[string]int                 // QueryID -> the process that sent it
	lookedAt                 map[lookKey]time.Time          // the last lookup of each claim by each process (states sim)
	sawHigh                  map[lookKey]map[cellGen]uint32 // the higher units the last lookup showed (R3)
	claimSaw                 map[string]map[cellGen]uint32  // QueryID -> sawHigh at its send
	lookFirst                map[lookKey]int64              // the first offset of the newest lookup that contains the offset
	lookNotFirst             int                            // INSERTs whose first row was not their lookup's first
	okSeen                   map[okCell]*okUnits            // R5: what each process got OK for
	claimOwn                 map[string]uint32              // QueryID -> the own unit at or above the chosen one
	claimLook                map[string]time.Time           // QueryID -> the last lookup of its claim before that send
	missed                   map[missKey]bool
	// Keeper outage (faultCfg.pOutage): INSERTs fail with 242 and everything that reads system.zookeeper fails, row
	// lookups work, uncommitted local parts are not dropped and deduplication records do not expire. After it the
	// table restarts 0 to 10 s later, and the part check detaches an unlisted part some minutes after that.
	outRNG            *rand.Rand
	logRNG            *rand.Rand      // the draws of pLogLost
	sentTok           map[string]bool // day and token of every INSERT sent
	resentHour        map[int64]time.Time
	logLostPushes     int // rollup pushes whose part_log row was lost
	recordGoneResends int // INSERTs under a token whose record was gone while a committed part holds it
	// Overtaking (SANZU_OVERTAKE=1): the raw commit and the pushes of the views are not one step. Before each push
	// other INSERTs run for a drawn time; one with the same token and other rows can push first, and the rollup then
	// drops this push (its record exists). pushRows: the rows that registered the token's record on a rollup.
	ovRNG     *rand.Rand
	rawSafe   bool         // this run: a crash never takes a raw part (SANZU_DISK_LOSS=rollups, for one run)
	watch     *watch       // unseen holds (sim_watch.go): nil when off
	oldSeen   map[int]bool // parts older than 10 min and unlisted that a detail answer showed (counted once each)
	pushRows  map[pushKey]string
	inGap     func() // test hook: runs (f.mu not held) in the gap before a push
	overtakes int    // pushes dropped because an INSERT with the same token and OTHER rows registered the record in between

	outUntil     time.Time // Keeper is back
	outRestart   time.Time // the table accepts INSERTs again
	outages      int
	outIv        []interval // every outage from its start to 6 min after its restart (the part check): what can hold a claim by itself
	outCutPushes int        // INSERTs whose rollup pushes an outage cut off after the raw commit
	// a claim's answers showed rows in a part Keeper did not list (unlistedShows, parts in shownUnlisted), and such a
	// part was detached later
	unlistedShows, shownThenDetached int
	oldShownThenDetached             int // of those, shown when older than ConfirmAge
	shownUnlisted                    map[int]bool
	outageParts                      int // INSERTs cut off in their commit that left an unlisted part on one replica
	detailForeignKept                int // one-part misses that dropped the part of the claim's own row while a foreign hit of that offset stayed
	detailPartMisses                 int // detail misses that left out one part only
	detailMisses                     int // detail queries that found nothing (pDetailMiss)
	silentLookups                    int // lookups answered while every replica of some shard was silent
	insertSizes                      []int
	dataErrCalls                     int
	trace                            map[identity][]string
	evlog                            []string
	logOn                            bool
	extraInsert                      func(req InsertRequest) error // test hook, may fail an INSERT before any effect
	afterInsert                      func(req InsertRequest)       // test hook, after an INSERT's effect (f.mu held)
	dropMV                           func(req InsertRequest) bool  // test hook: the raw part commits, the rollup pushes die with the query (a cancelled INSERT)
	noQueryLog                       bool                          // part_log/query_log have no entry (PartOrigins incomplete)
	originsErr                       error                         // PartOrigins fails with this (a missing grant)
	blockReused                      bool                          // PartRows: the block number now holds another partition's rows
	recPart                          map[bkey]int                  // raw's deduplication records: the part (seq) that each names
	// what PartOrigins answered from the logs (sim_origins.go): unlogged parts, and incomplete answers by cause
	originsUnlogged, originsNoEvent, originsNoToken int
	originsSince                                    []time.Duration // sinceSeen of every PartOrigins call
	mvLogLag                                        int             // PartOrigins reports no rollup parts for this many calls (part_log not flushed yet)
	preBlock                                        bool            // PartRows answers nothing: parts merged before migration 0205
	mergedNames                                     bool            // Detail reports a hit's part under a merged name ("m<id>")
	// the time window of the deduplication records (window guard tests; 0: only the count window): table j
	// drops a record older than now - winSec - evictLag[j] (steady traffic on the shard: its newest record
	// is about now; evictLag: the table's cleanup runs late, or its window is longer)
	winSec   time.Duration
	evictLag []time.Duration
	// evictByNewest: the time window is relative to each table's newest record (ClickHouse's rule: a shard
	// without INSERTs keeps its records), not to now
	evictByNewest bool
	otherSeq      int // otherWriters calls
	// the owner check (sim_owner.go)
	unitRNG   *rand.Rand              // its errors and partial answers (its own source: no other draw moves)
	unitAsked map[unitAsk]unitAnswer  // the last answer to each process about a unit
	unitCalls int                     // UnitRows queries
	unitHook  func(q UnitQuery) error // test hook, before the answer
	// states (sim_states.go; nil: off): each table evicts on its own cleanup schedule, whole shards go
	// down, a query loses a replica part way
	states *simStates
}

// scripted is a forced INSERT outcome (fakeCH.script).
type scripted struct {
	replica string        // the replica that takes the INSERT ("" : drawn)
	unk319  bool          // Keeper outcome unknown and not committed: a local part on replica, error 319 (kept 1 h)
	silent  time.Duration // committed in Keeper, but Active nowhere and queued nowhere for this long
	lag     time.Duration // the other replicas fetch the part this long after it is Active (0: at once)
}

func newFake(clock *vclock, seed int64, S int, cfg faultCfg) *fakeCH {
	return newFakeR(clock, seed, S, 2, cfg)
}

// newFakeR: R replicas per shard.
func newFakeR(clock *vclock, seed int64, S, R int, cfg faultCfg) *fakeCH {
	f := &fakeCH{clock: clock, rng: rand.New(rand.NewSource(seed)), cfg: cfg, S: S,
		mvFail: map[bkey]int{}, down: map[string]time.Time{}, bad: map[identity]bool{}}
	if cfg.window == 0 {
		f.cfg.window = 100000
	}
	for s := 0; s < S; s++ {
		var reps []string
		for r := 0; r < R; r++ {
			reps = append(reps, fmt.Sprintf("ch-%d-%d", s+1, r+1))
		}
		f.reps = append(f.reps, reps)
	}
	if cfg.pOvertake > 0 {
		f.ovRNG = rand.New(rand.NewSource(seed*104723 + 9)) // its own source
		f.pushRows = map[pushKey]string{}
	}
	f.unitRNG = rand.New(rand.NewSource(seed*15731 + 13))
	if cfg.pLogLost > 0 {
		f.logRNG = rand.New(rand.NewSource(seed*6151 + 11))
	}
	if cfg.pOutage > 0 {
		f.outRNG = rand.New(rand.NewSource(seed*7919 + 3)) // its own source: seeds without the fault keep their draws
	}
	if os.Getenv("SANZU_NO_WATCH") == "" {
		f.watch = &watch{} // SANZU_NO_WATCH=1 switches the unseen-hold check off
	}
	f.truth = newTruth(cfg.rollups)
	for i := 0; i <= cfg.rollups; i++ {
		f.keeper = append(f.keeper, &keeperTable{has: map[bkey]bool{}, at: map[bkey]time.Time{}, created: map[int]int64{}})
		if i > 0 {
			f.rollup = append(f.rollup, map[identity]int{})
		}
	}
	return f
}

func (f *fakeCH) markBad(p int32, o int64) { f.bad[identity{p, o, 0}] = true }

// ghostToken registers a deduplication record without rows (its part was removed by TRUNCATE or
// DROP PARTITION while the record stays in the window): in raw and in every rollup, as the INSERT that
// wrote it did (TestGhostProbeAssumesRawAndRollupsHoldTheSameRecords).
func (f *fakeCH) ghostToken(shard, day int, token string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for j := 0; j <= f.cfg.rollups; j++ {
		f.register(j, bkey{shard, day, token})
	}
}

// forget drops table j's record of k (a table that evicted it on its own).
func (f *fakeCH) forget(j int, k bkey) {
	f.mu.Lock()
	defer f.mu.Unlock()
	t := f.keeper[j]
	delete(t.has, k)
	delete(t.at, k)
	for i, o := range t.order {
		if o == k {
			t.order = append(t.order[:i:i], t.order[i+1:]...)
			break
		}
	}
}

// expireKeeper drops every deduplication record (the cell was idle longer than the window).
func (f *fakeCH) expireKeeper() {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, t := range f.keeper {
		t.has, t.order, t.at = map[bkey]bool{}, nil, map[bkey]time.Time{}
	}
}

// hideOn makes the parts holding unit u of partition p invisible on replica r (rebuilt, not fetched
// yet) and returns the function that shows them again (fetched).
func (f *fakeCH) hideOn(p int32, u uint32, r string) (show func()) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var hidden []*fpart
	for _, fp := range f.parts {
		if fp.unit == u && len(fp.rows) > 0 && fp.rows[0].p == p {
			if _, ok := fp.visibleAt[r]; ok {
				delete(fp.visibleAt, r)
				hidden = append(hidden, fp)
			}
		}
	}
	return func() {
		f.mu.Lock()
		defer f.mu.Unlock()
		for _, fp := range hidden {
			fp.visibleAt[r] = f.clock.Now()
		}
	}
}

func (f *fakeCH) allReplicas() []string {
	var out []string
	for _, r := range f.reps {
		out = append(out, r...)
	}
	return out
}

// tick advances time a little, maybe takes a replica down, and runs the test hook.
func (f *fakeCH) tick() {
	f.clock.Add(time.Millisecond)
	f.mu.Lock()
	f.ops++
	f.clearDue()
	if f.cfg.pDown > 0 && f.rng.Float64() < f.cfg.pDown {
		reps := f.allReplicas()
		r := reps[f.rng.Intn(len(reps))]
		now := f.clock.Now()
		// at most one replica down per shard
		busy := false
		for _, s := range f.reps {
			n := 0
			for _, x := range s {
				if t, ok := f.down[x]; ok && t.After(now) {
					n++
				}
			}
			for _, x := range s {
				if x == r && n > 0 {
					busy = true
				}
			}
		}
		if !busy {
			f.down[r] = now.Add(time.Duration(1 + f.rng.Int63n(int64(f.cfg.downMax))))
			if f.logOn {
				f.evlog = append(f.evlog, fmt.Sprintf("%s DOWN %s until %s", now.Format("15:04:05.000"), r, f.down[r].Format("15:04:05.000")))
			}
		}
	}
	hook := f.onTick
	f.mu.Unlock()
	f.watchTick()
	if hook != nil {
		hook()
	}
}

// errKeeperGone: what everything that reads system.zookeeper answers during an outage.
var errKeeperGone = NewCHError(500, 999, "Code: 999. Coordination::Exception: Connection loss (KEEPER_EXCEPTION)")

func (f *fakeCH) keeperOut() bool { return f.clock.Now().Before(f.outUntil) }
func (f *fakeCH) tableRO() bool   { return f.clock.Now().Before(f.outRestart) }

// noOutage (SANZU_NO_OUTAGE=1) switches the Keeper outage off in both sweeps.
var noOutage = os.Getenv("SANZU_NO_OUTAGE") != ""

// overtake (SANZU_OVERTAKE=1, default off): the raw commit and the pushes of the views are not one step (panel A, A1).
var overtake = os.Getenv("SANZU_OVERTAKE") != ""

// SimOldUnlistedSeen counts the parts older than ConfirmAge that Keeper does not list and that a detail answer showed:
// the claims that waited for such a part (a green sweep with 0 never reached that branch).
var SimOldUnlistedSeen atomic.Int64

// SimOutageCutPushes counts the INSERTs whose rollup pushes a Keeper outage cut off after the raw commit (must be above 0
// in a sweep: they are what the heal and the count of 5f59b28 repair).
var SimOutageCutPushes atomic.Int64

// SimPartLogLost counts the rollup pushes that committed without a part_log row (the INSERT's time limit struck in between).
var SimPartLogLost atomic.Int64

// SimOvertakes counts the pushes of the sweeps that an INSERT with the same token and other rows overtook.
var SimOvertakes atomic.Int64

var errReadOnly = NewCHError(500, 242, "Code: 242. DB::Exception: Table is in readonly mode (TABLE_IS_READ_ONLY)")

// startOutage: Keeper goes away now for 1 to 40 minutes. Local parts that were to vanish stay until the part check of
// the restarted table, which comes 0 to 5 minutes after it. The draws are from outRNG only. Caller holds f.mu.
func (f *fakeCH) startOutage() (detachAt time.Time) {
	o := f.outRNG
	now := f.clock.Now()
	f.outUntil = now.Add(time.Duration(60+o.Int63n(39*60)) * time.Second)
	f.outRestart = f.outUntil.Add(time.Duration(o.Int63n(10000)) * time.Millisecond)
	f.outages++
	f.outIv = append(f.outIv, interval{now, f.outRestart.Add(6 * time.Minute)}) // the outage and the part check after it (up to 5 min + 10 s)
	for _, p := range f.parts {
		if !p.discardAt.IsZero() && p.discardAt.After(now) && p.discardAt.Before(f.outRestart) && p.visibleAt != nil { // a check that falls before the restart waits for it; one after it stays
			p.discardAt = f.outRestart.Add(time.Duration(o.Int63n(int64(5 * time.Minute))))
		}
	}
	if f.logOn {
		f.evlog = append(f.evlog, fmt.Sprintf("%s KEEPER OUT until %s", now.Format("15:04:05.000"), f.outUntil.Format("15:04:05.000")))
	}
	return f.outRestart.Add(time.Duration(o.Int63n(int64(5 * time.Minute))))
}

func (f *fakeCH) isDown(r string) bool {
	t, ok := f.down[r]
	return ok && t.After(f.clock.Now())
}

func (f *fakeCH) sweep() {
	now := f.clock.Now()
	for _, p := range f.parts {
		if !p.discardAt.IsZero() && !p.discardAt.After(now) {
			if p.visibleAt != nil && f.shownUnlisted[p.id] {
				f.shownThenDetached++
				if f.oldSeen[p.id] {
					f.oldShownThenDetached++ // only this is the live loss: a young part is never taken for stored
				}
			}
			p.visibleAt = nil
		}
	}
}

func (p *fpart) visibleOn(r string, now time.Time) bool {
	if p.visibleAt == nil {
		return false
	}
	t, ok := p.visibleAt[r]
	return ok && !t.After(now)
}

func (f *fakeCH) Check(ctx context.Context) (Topology, error) {
	return Topology{Shards: f.S, Replicas: f.reps, Timezone: "UTC"}, nil
}

var errConn = errors.New("connection reset by peer")

func dataErr() error {
	return NewCHError(400, 0, "Code: 117. DB::Exception: Cannot parse input: expected ',' (INCORRECT_DATA)")
}

func (f *fakeCH) pickReplica(shard int) (string, bool) {
	var up []string
	for _, r := range f.reps[shard] {
		if !f.isDown(r) {
			up = append(up, r)
		}
	}
	if len(up) == 0 {
		return "", false
	}
	return up[f.rng.Intn(len(up))], true
}

func (f *fakeCH) register(table int, k bkey) {
	t := f.keeper[table]
	t.has[k] = true
	t.at[k] = f.clock.Now()
	if f.states != nil {
		t.at[k] = f.states.ctime(t, t.at[k], table)
	}
	t.order = append(t.order, k)
	t.created[k.shard]++
	if f.states != nil {
		return // the count window is applied by the cleanup too
	}
	for len(t.order) > f.cfg.window {
		delete(t.has, t.order[0])
		delete(t.at, t.order[0])
		t.order = t.order[1:]
	}
}

// evict applies the time window (winSec), each table with its own lag. Caller holds f.mu.
func (f *fakeCH) evict() {
	if f.keeperOut() {
		return // records do not expire while Keeper is away
	}
	if f.states != nil {
		f.cleanups()
		return
	}
	if f.winSec == 0 {
		return
	}
	now := f.clock.Now()
	for j, t := range f.keeper {
		var lag time.Duration
		if j < len(f.evictLag) {
			lag = f.evictLag[j]
		}
		ref := now
		if f.evictByNewest {
			if len(t.order) == 0 {
				continue
			}
			ref = t.at[t.order[len(t.order)-1]]
		}
		cut := ref.Add(-f.winSec - lag)
		for len(t.order) > 0 && t.at[t.order[0]].Before(cut) {
			delete(t.has, t.order[0])
			delete(t.at, t.order[0])
			t.order = t.order[1:]
		}
	}
}

// deleteRows removes the rows of partition p with offsets lo..hi from raw (every replica) and every
// rollup: an operator's DELETE. Deduplication records are untouched (ghosts).
func (f *fakeCH) deleteRows(p int32, lo, hi int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, fp := range f.parts {
		var kept []frow
		for _, r := range fp.rows {
			if !(r.p == p && r.o >= lo && r.o <= hi) {
				kept = append(kept, r)
			}
		}
		fp.rows = kept
	}
	for _, m := range f.rollup {
		for id := range m {
			if id.p == p && id.o >= lo && id.o <= hi {
				delete(m, id)
				f.truth.deleted(id, true)
			}
		}
	}
}

func (f *fakeCH) DedupEdges(ctx context.Context, shard int) ([]DedupEdge, error) {
	f.tick()
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.keeperOut() {
		return nil, errKeeperGone
	}
	if f.unreachable(shard) {
		return nil, errConn // no replica of the shard names the tables' Keeper paths
	}
	f.evict()
	var out []DedupEdge
	for j, t := range f.keeper {
		e := DedupEdge{Table: fmt.Sprintf("table%d", j)}
		var ats []time.Time
		for _, k := range t.order {
			if k.shard == shard {
				ats = append(ats, t.at[k])
			}
		}
		if e.Count = len(ats); e.Count > 0 {
			e.Oldest, e.Newest = ats[0], ats[len(ats)-1]
			if len(ats) >= f.cfg.window {
				e.NthNewest = ats[len(ats)-f.cfg.window]
			}
			if f.states != nil { // system.zookeeper's ctime, read in whole seconds
				e.Oldest, e.Newest = e.Oldest.Truncate(time.Second), e.Newest.Truncate(time.Second)
				if !e.NthNewest.IsZero() {
					e.NthNewest = e.NthNewest.Truncate(time.Second)
				}
			}
		}
		out = append(out, e)
	}
	return out, nil
}

func (f *fakeCH) DedupStats(ctx context.Context, shard int) ([]DedupStat, error) {
	f.tick()
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.keeperOut() {
		return nil, errKeeperGone
	}
	if f.unreachable(shard) {
		return nil, errConn // no replica of the shard names the tables' Keeper paths
	}
	f.evict()
	var out []DedupStat
	for j, t := range f.keeper {
		d := DedupStat{Table: fmt.Sprintf("table%d", j), Created: t.created[shard], Window: f.cfg.window}
		for _, k := range t.order {
			if k.shard == shard {
				d.Records++
			}
		}
		out = append(out, d)
	}
	return out, nil
}

// otherWriters registers n INSERTs of another writer on the shard in every table, now (their rows do not
// matter here): they move the count window.
func (f *fakeCH) otherWriters(shard, n int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.otherWritersLocked(shard, n)
}

// otherWritersLocked: otherWriters with f.mu held (from a hook).
func (f *fakeCH) otherWritersLocked(shard, n int) {
	if f.states != nil {
		f.evict() // the cleanups due before these records
	}
	f.otherSeq++
	for i := 0; i < n; i++ {
		k := bkey{shard, 0, fmt.Sprintf("other:%d:%d", f.otherSeq, i)}
		if f.states != nil {
			k.day = f.states.otherDay()
		}
		for j := range f.keeper {
			f.register(j, k)
		}
	}
}

// anyDown: a replica of the list is down (its system.query_log does not answer). Caller holds f.mu.
func (f *fakeCH) anyDown(replicas []string) bool {
	for _, r := range replicas {
		if f.isDown(r) {
			return true
		}
	}
	return false
}

func (f *fakeCH) shardOf(replicas []string) int {
	for s, reps := range f.reps {
		for _, r := range reps {
			for _, q := range replicas {
				if r == q {
					return s
				}
			}
		}
	}
	return 0
}

func (f *fakeCH) Insert(ctx context.Context, req InsertRequest) error {
	err := f.insert(ctx, req)
	f.attemptEnded(req.QueryID, err)
	return err
}

func (f *fakeCH) insert(ctx context.Context, req InsertRequest) (err error) {
	f.tick()
	if err := ctx.Err(); err != nil {
		return err
	}
	f.mu.Lock()
	if f.tableRO() {
		f.mu.Unlock()
		return errReadOnly
	}
	f.insertCalls++
	f.evict()
	f.insertSizes = append(f.insertSizes, len(req.Rows))
	if f.extraInsert != nil {
		if err := f.extraInsert(req); err != nil {
			f.mu.Unlock()
			return err
		}
	}
	rep, ok := f.pickReplica(req.Shard)
	if !ok {
		f.mu.Unlock()
		return errConn
	}
	var sc *scripted
	if f.script != nil {
		sc = f.script(req)
	}
	if sc != nil && sc.replica != "" {
		rep = sc.replica
	}
	r := f.rng
	errBefore := r.Float64() < f.cfg.pErrBefore
	lost := r.Float64() < f.cfg.pLostReply
	unk := r.Float64() < f.cfg.p319
	mvf := r.Float64() < f.cfg.pMVFail
	mvLong := r.Float64() < f.cfg.pMVLong
	mvIdx := 0
	if f.cfg.rollups > 0 {
		mvIdx = 1 + r.Intn(f.cfg.rollups)
	}
	committed319 := r.Intn(2) == 0
	var delay time.Duration
	if f.cfg.delayMax > 0 {
		delay = time.Duration(r.Int63n(int64(f.cfg.delayMax)))
	}
	lag := time.Duration(0)
	if f.cfg.lagMax > 0 {
		lag = time.Duration(r.Int63n(int64(f.cfg.lagMax)))
	}
	bad := false
	for _, row := range req.Rows {
		if f.bad[identity{row.Partition, row.Offset, 0}] {
			bad = true
		}
	}
	var forceSilent time.Duration
	if sc != nil {
		errBefore, lost, unk, committed319, delay = false, false, sc.unk319, false, 0
		forceSilent = sc.silent
		lag = sc.lag
	}
	var outDetach time.Time // set: this INSERT is in its Keeper commit when Keeper goes away
	outPushOK := 0          // of the INSERT that starts an outage: how many rollup pushes commit before Keeper is gone
	if f.cfg.pOutage > 0 && sc == nil && !errBefore && !bad && !f.tableRO() && f.outRNG.Float64() < f.cfg.pOutage {
		outDetach = f.startOutage()
		outPushOK = f.outRNG.Intn(f.cfg.rollups + 1) // the pushes 1..outPushOK commit before Keeper is gone, the rest fail
		if f.cfg.liveOutage {
			// the live outage (721 s, the parts detached 9.3 s after Keeper's return): 2 to 20 minutes, around
			// ConfirmAge, the unlisted part detached 1 to 60 s after the return
			f.outUntil = f.clock.Now().Add(2*time.Minute + time.Duration(f.outRNG.Int63n(int64(18*time.Minute))))
			f.outRestart = f.outUntil.Add(time.Duration(f.outRNG.Int63n(int64(2 * time.Second))))
			outDetach = f.outRestart.Add(time.Second + time.Duration(f.outRNG.Int63n(int64(59*time.Second))))
		}
		if f.outRNG.Intn(2) == 0 && (!f.cfg.liveOutage || f.outRNG.Intn(3) == 0) {
			lost, unk = true, false // committed, the reply lost
		} else {
			unk, committed319 = true, false // not committed: an Active part on one replica
		}
	}
	f.mu.Unlock()
	if delay > 0 {
		f.clock.Add(delay)
		runtime.Gosched()
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if outDetach.IsZero() && f.tableRO() {
		return errReadOnly // Keeper went away while it was on its way
	}
	if f.afterInsert != nil {
		defer f.afterInsert(req) // runs before the unlock
	}
	finished := false // without an error in the server: what its query_log says (the answer may be lost)
	initiator := f.initiator(rep)
	defer func() { f.logQuery(req, rep, initiator, finished) }()
	if errBefore {
		return errConn
	}
	if bad {
		f.dataErrCalls++
		return dataErr()
	}
	f.sweep()
	if f.states != nil {
		if f.isDown(rep) {
			return errConn // the replica went down while it worked on the INSERT
		}
		f.evict()
	}
	if f.logOn {
		defer func() {
			lo, hi := int64(1<<62), int64(-1)
			for _, r := range req.Rows {
				if r.Offset < lo {
					lo = r.Offset
				}
				if r.Offset > hi {
					hi = r.Offset
				}
			}
			f.evlog = append(f.evlog, fmt.Sprintf("%s INSERT p%d [%d..%d] n=%d tok=%s rep=%s unk=%v c319=%v lost=%v mvf=%v lag=%v", f.clock.Now().Format("15:04:05.000"), req.Partition, lo, hi, len(req.Rows), req.Token, rep, unk, committed319, lost, mvf, lag))
		}()
	}
	// group rows by day (one part per (INSERT, day partition)), as stored (a mislabelled row's JSON wins)
	var days []int
	byDay := map[int][]*Row{}
	for _, row := range req.Rows {
		if f.mislabel != nil {
			cp := *row
			cp.Partition, cp.Offset, cp.Time = f.mislabel(row)
			row = &cp
		}
		d := Day(row.Time, time.UTC)
		if _, ok := byDay[d]; !ok {
			days = append(days, d)
		}
		byDay[d] = append(byDay[d], row)
	}
	now := f.clock.Now()
	for _, d := range days {
		k := bkey{req.Shard, d, req.Token}
		rows := byDay[d]
		if f.states != nil && req.Token != "" {
			if !f.keeper[0].has[k] {
				f.newLife(k)
			}
			var held []int // the tables that deduplicate it: all or none, or a rollup goes wrong
			for j := range f.keeper {
				if f.keeper[j].has[k] {
					held = append(held, j)
				}
			}
			f.note("VERDICT %s: %d of %d tables hold its record %v", req.Token, len(held), len(f.keeper), held)
		}
		if req.Token != "" {
			f.noteUse(k, req.Partition, req.Gen, req.Unit, req.QueryID)
		}
		if req.Token == "" || !f.keeper[0].has[k] {
			if f.shardSeq == nil {
				f.shardSeq = map[int]int{}
			}
			f.shardSeq[req.Shard]++
			p := &fpart{id: f.nextID, seq: f.shardSeq[req.Shard], shard: req.Shard, day: d, token: req.Token, gen: req.Gen, unit: req.Unit, qid: req.QueryID, local: rep, created: now,
				visibleAt: map[string]time.Time{}}
			f.nextID++
			for _, row := range rows {
				p.rows = append(p.rows, frow{row.Partition, row.Offset, row.Time, string(row.Body)})
				if f.trace != nil {
					id := identity{row.Partition, row.Offset, row.Time}
					f.trace[id] = append(f.trace[id], fmt.Sprintf("rawpart%d tok=%s nrows=%d unk=%v c319=%v", p.id, req.Token, len(req.Rows), unk, committed319))
				}
			}
			var act time.Duration
			if f.cfg.activateMax > 0 && r.Float64() < f.cfg.pActivate {
				act = time.Duration(r.Int63n(int64(f.cfg.activateMax)))
				p.silentUntil = now.Add(act)
			}
			if forceSilent > 0 {
				act = forceSilent
				p.silentUntil = now.Add(act)
			}
			for _, rr := range f.reps[req.Shard] {
				if rr == rep {
					p.visibleAt[rr] = now.Add(act)
				} else {
					p.visibleAt[rr] = now.Add(act + lag)
					if u, ok := f.down[rr]; ok && f.states != nil && u.After(now) {
						p.visibleAt[rr] = u.Add(act + lag) // fetched once the replica is back
					}
				}
			}
			if unk && !committed319 {
				// Keeper outcome unknown and it did not commit: a local part that vanishes later
				p.visibleAt = map[string]time.Time{rep: now}
				p.discardAt = now.Add(time.Duration(1+f.rng.Intn(300)) * time.Second)
				if amplify {
					p.discardAt = now.Add(time.Duration(1+f.rng.Intn(8000)) * time.Millisecond) // the draw above stays: only the value changes
				}
				if sc != nil {
					p.discardAt = now.Add(time.Hour)
				}
				if !outDetach.IsZero() {
					p.discardAt = outDetach
					f.outageParts++
				}
				f.parts = append(f.parts, p)
				f.logPart(req.QueryID, rep, nil)
				continue
			}
			p.inKeeper = true
			f.parts = append(f.parts, p)
			f.logPart(req.QueryID, rep, p)
			if req.Token != "" {
				f.register(0, k)
				if f.recPart == nil {
					f.recPart = map[bkey]int{}
				}
				f.recPart[k] = p.seq
				f.truth.raw[k] = idsOf(rows)
				f.truth.commit(k, req.Partition, req.Gen, req.Unit)
				if req.Unit > 0 && req.Gen < f.maxGen() {
					f.logs.oldGenCommits++
				}
			}
		}
		if req.Token != "" && f.keeper[0].has[k] {
			if req.QueryID != "" { // this attempt stored its rows in raw, or the record existed and it was deduplicated: its index counted
				if f.committedQ == nil {
					f.committedQ = map[string]bool{}
				}
				f.committedQ[req.QueryID] = true
			}
			f.logPart(req.QueryID, rep, nil) // deduplicated (part_log error 389), unless an earlier day created
		}
		if unk && !committed319 {
			continue
		}
		if req.dropMV || f.dropMV != nil && f.dropMV(req) {
			for _, pp := range f.parts {
				if pp.token == req.Token && pp.day == d && pp.shard == req.Shard {
					pp.mvDropped = true
				}
			}
			// the query died after the raw commit: its rollup pushes are lost, nothing is registered.
			f.truth.pushFailed(1, k, func(j int) bool { return f.keeper[j].has[k] })
			return context.Canceled
		}
		// materialized views push to the rollups, each deduplicated by the same token
		sig := fmt.Sprintf("%d-%d-%d", rows[0].Offset, rows[len(rows)-1].Offset, len(rows))
		logLost := false
		for j := 1; j <= f.cfg.rollups; j++ {
			if f.keeperOut() && j > outPushOK {
				// every rollup commit needs Keeper: the push (or its dedup check) fails, nothing is logged, the
				// query does not finish. outPushOK is 0 for an INSERT that did not start the outage itself.
				f.outCutPushes++
				SimOutageCutPushes.Add(1)
				f.note("OUTAGE CUT the push of %s to rollup %d (pushes before it: %d)", req.Token, j, outPushOK)
				f.truth.pushFailed(j, k, func(j int) bool { return f.keeper[j].has[k] })
				f.notePushCut(j, k, pushCutOutage)
				return errKeeperGone
			}
			if f.keeper[j].has[k] {
				f.logMV(req.QueryID, rep, j, false, true) // error 389: the rollup dropped the push
				continue
			}
			if f.ovRNG != nil && f.ovRNG.Float64() < f.cfg.pOvertake {
				// the view's own commit comes later: other INSERTs run in between
				gap := time.Duration(1+f.ovRNG.Int63n(3000)) * time.Millisecond
				f.mu.Unlock()
				if h := f.inGap; h != nil {
					h()
				}
				f.clock.Add(gap)
				runtime.Gosched()
				f.mu.Lock()
				if f.keeperOut() && j > outPushOK { // an outage started by another INSERT while this push waited
					f.outCutPushes++
					SimOutageCutPushes.Add(1)
					f.truth.pushFailed(j, k, func(j int) bool { return f.keeper[j].has[k] })
					f.notePushCut(j, k, pushCutOutage)
					return errKeeperGone
				}
				if f.keeper[j].has[k] {
					if f.pushRows[pushKey{j, k}] != sig {
						f.overtakes++
						SimOvertakes.Add(1)
					}
					f.logMV(req.QueryID, rep, j, false, true)
					continue // the record exists: the rollup drops this push
				}
			}
			if mvf && j == mvIdx {
				if _, ok := f.mvFail[k]; !ok {
					n := 1 + f.rng.Intn(3)
					if mvLong {
						n = 100
					}
					f.mvFail[k] = n
				}
			}
			if n := f.mvFail[k]; n > 0 && j == mvIdx {
				f.mvFail[k] = n - 1
				f.logMV(req.QueryID, rep, j, false, false)
				f.truth.pushFailed(j, k, func(j int) bool { return f.keeper[j].has[k] })
				f.notePushCut(j, k, pushCutMVFail)
				return NewCHError(500, 0, "Code: 999. DB::Exception: Keeper hiccup in materialized view")
			}
			for _, row := range rows {
				f.rollup[j-1][identity{row.Partition, row.Offset, row.Time}]++
				if f.trace != nil {
					id := identity{row.Partition, row.Offset, row.Time}
					f.trace[id] = append(f.trace[id], fmt.Sprintf("rollup%d tok=%s nrows=%d first=%d", j, req.Token, len(req.Rows), req.Rows[0].Offset))
				}
			}
			f.truth.pushed(j, k, rows)
			f.notePush(j, k, pushLanded)
			f.register(j, k)
			if f.logRNG != nil && f.logRNG.Float64() < f.cfg.pLogLost {
				// the INSERT's time limit (159) struck between the commit and the log row: the part exists, system.part_log
				// has no row for it on any server, and the INSERT ends with an error. Later INSERTs under the token get 389.
				logLost = true
				f.note("PART_LOG ROW LOST for the push of %s to rollup %d", req.Token, j)
				f.logLostPushes++
				SimPartLogLost.Add(1)
			} else {
				f.logMV(req.QueryID, rep, j, true, false)
			}
			if f.pushRows != nil {
				f.pushRows[pushKey{j, k}] = sig
			}
			if f.states != nil {
				f.states.pushed[pushKey{j, k}] = true
			}
		}
		if logLost {
			return NewCHError(500, 159, "Code: 159. DB::Exception: Timeout exceeded: elapsed seconds (TIMEOUT_EXCEEDED)")
		}
	}
	if unk {
		return NewCHError(500, 319, "Code: 319. DB::Exception: Unknown status, client must retry (UNKNOWN_STATUS_OF_INSERT)")
	}
	finished = true
	if lost {
		return errors.New("read: timeout awaiting response headers")
	}
	return nil
}

func (f *fakeCH) Lookup(ctx context.Context, q LookupQuery) (LookupResult, error) {
	f.tick()
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lookupCalls++
	if f.unreachable(-1) {
		return LookupResult{}, errConn
	}
	lost, lostParts := f.loseReplica()
	if f.rng.Float64() < f.cfg.pLookupErr {
		return LookupResult{}, errConn
	}
	f.sweep()
	now := f.clock.Now()
	if f.wholeShardDown() {
		f.silentLookups++
	}
	want := map[int64]bool{}
	for _, o := range q.Offsets {
		want[o] = true
	}
	hits := map[int64]bool{}
	var answered []string
	var units []UnitPart
	for _, reps := range f.reps {
		for _, r := range reps {
			if f.isDown(r) || f.lookupSkip[r] {
				continue
			}
			if r != lost {
				answered = append(answered, r)
			}
			read := 0
			for _, p := range f.parts {
				if p.day != q.Day || !p.visibleOn(r, now) {
					continue
				}
				if read++; r == lost && read > lostParts {
					break // the replica went away part way: what it sent so far is in the answer
				}
				inCell := false
				for _, row := range p.rows {
					if row.p == q.Partition {
						inCell = true
						if want[row.o] {
							hits[row.o] = true
						}
					}
				}
				if inCell && p.unit > 0 {
					units = append(units, UnitPart{Gen: p.gen, Lo: p.unit, Hi: p.unit, Part: f.partName(p), Replica: r})
				}
			}
		}
	}
	if len(answered) > 0 {
		for o := range want {
			if f.ghost[identity{q.Partition, o, 0}] {
				hits[o] = true
			}
		}
	}
	res := LookupResult{Answered: answered, Units: units}
	for _, r := range answered {
		res.Gens = append(res.Gens, f.genOf(r))
	}
	for o := range hits {
		res.Hits = append(res.Hits, o)
	}
	if f.logOn {
		f.evlog = append(f.evlog, fmt.Sprintf("%s LOOKUP p%d day%d offs=%v hits=%d answered=%v", f.clock.Now().Format("15:04:05.000"), q.Partition, q.Day, q.Offsets, len(res.Hits), answered))
	}
	res.RowsRead = int64(len(res.Hits))
	return res, nil
}

func (f *fakeCH) Detail(ctx context.Context, q LookupQuery) ([]PartHit, []string, error) {
	f.tick()
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.keeperOut() {
		return nil, nil, errKeeperGone
	}
	if f.unreachable(-1) {
		return nil, nil, errConn
	}
	f.sweep()
	now := f.clock.Now()
	want := map[int64]bool{}
	for _, o := range q.Offsets {
		want[o] = true
	}
	var out []PartHit
	var answered []string
	lost, lostParts := f.loseReplica()
	for _, reps := range f.reps {
		for _, r := range reps {
			if f.isDown(r) {
				continue
			}
			if r != lost {
				answered = append(answered, r)
			}
			read := 0
			for _, p := range f.parts {
				if p.day != q.Day || !p.visibleOn(r, now) {
					continue
				}
				if read++; r == lost && read > lostParts {
					break
				}
				for _, row := range p.rows {
					if row.p == q.Partition && want[row.o] {
						name := f.partName(p)
						if !p.inKeeper {
							f.unlistedShows++
							if f.shownUnlisted == nil {
								f.shownUnlisted = map[int]bool{}
							}
							f.shownUnlisted[p.id] = true
						}
						if !p.inKeeper && now.Sub(p.created) >= 10*time.Minute && !f.oldSeen[p.id] {
							if f.oldSeen == nil {
								f.oldSeen = map[int]bool{}
							}
							f.oldSeen[p.id] = true // a part older than ConfirmAge that Keeper does not list is shown to a claim
							SimOldUnlistedSeen.Add(1)
						}
						out = append(out, PartHit{Offset: row.o, Time: row.t, Part: name, Replica: r,
							Age: now.Sub(p.created), InKeeper: p.inKeeper, Gen: p.gen, Unit: p.unit})
					}
				}
			}
		}
	}
	if len(f.ghostShow) > 0 && len(q.Times) == len(q.Offsets) && len(q.Times) > 0 {
		tmin, tmax := q.Times[0], q.Times[0]
		for _, t := range q.Times {
			tmin, tmax = min(tmin, t), max(tmax, t)
		}
		for i, o := range q.Offsets {
			if !f.ghostShow[identity{q.Partition, o, 0}] {
				continue
			}
			ft := q.Times[i] + 1
			if ft > tmax {
				ft = q.Times[i] - 1
			}
			if ft < tmin || ft > tmax {
				continue // the real query would not return it
			}
			for _, r := range answered {
				out = append(out, PartHit{Offset: o, Time: ft, Part: fmt.Sprintf("foreign-%d-%d", q.Partition, o), Replica: r,
					Age: time.Hour, InKeeper: true})
			}
		}
	}
	if f.cfg.pDetailMiss > 0 && len(out) > 0 && len(q.Offsets) > 0 && !f.missed[missKey{q.Partition, q.Day, q.Offsets[0]}] && f.lagRNG().Float64() < f.cfg.pDetailMiss {
		mk := missKey{q.Partition, q.Day, q.Offsets[0]}
		// once per claim: the next detail answer has the hits
		if f.missed == nil {
			f.missed = map[missKey]bool{}
		}
		f.missed[mk] = true
		f.detailMisses++
		SimDetailMisses.Add(1)
		// half of the misses leave out everything; the other half only the rows of ONE part (a merge replaced it
		// between the rows and the part list): the hits of the other parts, and of foreign rows, still show.
		// The extra draw happens only when a miss hits, so seeds without a miss are unchanged.
		if r := f.lagRNG(); r.Intn(2) == 0 {
			var names []string
			for _, h := range out {
				if !slices.Contains(names, h.Part) {
					names = append(names, h.Part)
				}
			}
			gone := names[r.Intn(len(names))]
			if !strings.HasPrefix(gone, "foreign-") {
				for _, h := range out {
					if h.Part == gone && slices.ContainsFunc(out, func(x PartHit) bool { return x.Offset == h.Offset && strings.HasPrefix(x.Part, "foreign-") }) {
						f.detailForeignKept++
						SimDetailForeignKept.Add(1)
						break
					}
				}
			}
			out = slices.DeleteFunc(out, func(h PartHit) bool { return h.Part == gone })
			f.detailPartMisses++
			SimDetailPartMisses.Add(1)
		} else {
			out = nil
		}
	}
	return out, answered, nil
}

func (f *fakeCH) FetchesPending(ctx context.Context, day, shard int) (bool, error) {
	f.tick()
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.unreachable(-1) {
		return false, errConn
	}
	f.sweep()
	now := f.clock.Now()
	if f.logOn {
		f.evlog = append(f.evlog, fmt.Sprintf("%s PENDING? day%d", now.Format("15:04:05.000"), day))
	}
	for _, p := range f.parts {
		if p.day != day || p.shard != shard || !p.inKeeper || p.visibleAt == nil || now.Before(p.silentUntil) {
			continue
		}
		if f.lostWithDropped(p, now) {
			continue // no replica can send it: ClickHouse gives the fetch up (part lost) and the queue empties
		}
		for _, r := range f.reps[shard] {
			if f.isDown(r) {
				continue
			}
			if !p.visibleOn(r, now) {
				return true, nil
			}
		}
	}
	return false, nil
}

// settle heals everything: all replicas up, all lag over, all unknown outcomes resolved.
func (f *fakeCH) settle() {
	f.clock.Add(24 * time.Hour) // not under the lock: a goroutine that waits for it would stop a synctest bubble's time
	f.mu.Lock()
	defer f.mu.Unlock()
	f.down = map[string]time.Time{}
	f.sweep()
}

// rawCount returns, per replica, how many times each identity is stored.
func (f *fakeCH) rawCount(replica string) map[identity]int {
	f.mu.Lock()
	defer f.mu.Unlock()
	now := f.clock.Now()
	out := map[identity]int{}
	for _, p := range f.parts {
		if p.visibleOn(replica, now) {
			for _, row := range p.rows {
				out[identity{row.p, row.o, row.t}]++
			}
		}
	}
	return out
}

// PartOrigins: with the states on it answers from the logs (sim_origins.go). Without them the fake knows every part's
// token, row count and creation time.
func (f *fakeCH) PartOrigins(ctx context.Context, day int, names []string, hosts []string, sinceSeen time.Duration) ([]PartOrigin, string, error) {
	f.tick()
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.unreachable(-1) {
		return nil, "", errConn
	}
	f.originsSince = append(f.originsSince, sinceSeen)
	defer func() {
		if f.mvLogLag > 0 {
			f.mvLogLag--
		}
	}()
	if f.originsErr != nil {
		return nil, "", f.originsErr
	}
	if f.states != nil && !f.noQueryLog {
		return f.originsFromLogs(day, names, hosts, sinceSeen)
	}
	var out []PartOrigin
	incomplete := ""
	seen := map[int]bool{}
	for _, n := range names {
		id := -1
		if len(n) > 1 {
			if v, err := strconv.Atoi(n[1:]); err == nil {
				id = v
			}
		}
		var ps []*fpart
		for _, q := range f.parts {
			if q.seq == id {
				ps = append(ps, q)
			}
		}
		if len(ps) == 0 || f.noQueryLog {
			incomplete = fmt.Sprintf("leaf without token: INSERT %d has no token in query_log (fake: logs off)", id)
			continue
		}
		for _, p := range ps {
			if seen[p.id] {
				continue
			}
			seen[p.id] = true
			if len(hosts) > 0 && !contains(hosts, p.local) {
				continue
			}
			out = append(out, PartOrigin{Part: fmt.Sprintf("p%d", p.seq), Block: int64(p.seq), ViaMerge: f.mergedNames, MVOK: f.mvOK(p) && f.mvLogLag <= 0, Host: p.local, Rows: int64(len(p.rows)), Token: p.token, At: p.created})
		}
	}
	return out, incomplete, nil
}

// mvOK: whether the part's rollup pushes are complete. With the overtake on it is what the part_log says, read as the
// sink's SQL reads it (mvFromLogSQL); otherwise the truth (mvPushed).
func (f *fakeCH) mvOK(p *fpart) bool {
	if f.pushRows != nil && p.qid != "" {
		return f.mvFromLogSQL(p.qid, p.token) && p.token != ""
	}
	return f.mvPushed(p)
}

// mvPushed: every rollup holds the part's token (its materialized views pushed completely).
func (f *fakeCH) mvPushed(p *fpart) bool {
	k := bkey{p.shard, p.day, p.token}
	for j := 1; j <= f.cfg.rollups; j++ {
		if f.states != nil {
			if !f.states.pushed[pushKey{j, k}] { // part_log knows, whatever happened to the record since
				return false
			}
			continue
		}
		if !f.keeper[j].has[k] {
			return false
		}
	}
	return p.token != ""
}

// PartRows: the rows of the INSERT with this block number (the fake's per-shard sequence); with
// preBlock (merged before migration 0205) a merged part cannot say, and answers nothing.
func (f *fakeCH) PartRows(ctx context.Context, day int, partition int32, block int64, replicas []string) ([]RawRow, []string, error) {
	f.tick()
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.unreachable(-1) {
		return nil, nil, errConn
	}
	f.sweep()
	var answered []string
	for _, reps := range f.reps {
		for _, r := range reps {
			if !f.isDown(r) && contains(replicas, r) {
				answered = append(answered, r)
			}
		}
	}
	if f.blockReused {
		return nil, answered, ErrBlockReused
	}
	if f.preBlock {
		return nil, answered, nil
	}
	now := f.clock.Now()
	var out []RawRow
	for _, p := range f.parts {
		if int64(p.seq) != block || p.day != day || !contains(replicas, p.local) {
			continue
		}
		on := false
		for _, r := range answered {
			if p.visibleOn(r, now) {
				on = true
			}
		}
		if !on {
			continue
		}
		for _, row := range p.rows {
			if row.p == partition {
				out = append(out, RawRow{Offset: row.o, Time: row.t, Gen: p.gen, Unit: p.unit})
			}
		}
	}
	return out, answered, nil
}

func (f *fakeCH) partName(p *fpart) string {
	if f.mergedNames {
		return fmt.Sprintf("m%d", p.seq)
	}
	return fmt.Sprintf("p%d", p.seq)
}

// PartStates: age and Keeper listing of the named parts on the shard's live replicas.
func (f *fakeCH) PartStates(ctx context.Context, day int, shard int, names []string) ([]PartState, []string, error) {
	f.tick()
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.keeperOut() {
		return nil, nil, errKeeperGone
	}
	if f.unreachable(-1) {
		return nil, nil, errConn
	}
	f.sweep()
	now := f.clock.Now()
	want := map[string]bool{}
	for _, n := range names {
		want[n] = true
	}
	var out []PartState
	var answered []string
	for _, r := range f.reps[shard] {
		if f.isDown(r) {
			continue
		}
		answered = append(answered, r)
		for _, p := range f.parts {
			if p.day != day || p.shard != shard || !p.visibleOn(r, now) || !want[f.partName(p)] {
				continue
			}
			out = append(out, PartState{Part: f.partName(p), Replica: r, Age: now.Sub(p.created), InKeeper: p.inKeeper})
		}
	}
	return out, answered, nil
}

// KeeperParts: the committed parts of the day partition on the shard, each covered on the up replicas
// where it is visible.
func (f *fakeCH) KeeperParts(ctx context.Context, day int, shard int) (KeeperView, bool, error) {
	f.tick()
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.keeperOut() {
		return KeeperView{}, false, errKeeperGone
	}
	if f.unreachable(-1) {
		return KeeperView{}, false, errConn
	}
	if f.unreachable(shard) {
		return KeeperView{}, false, nil // no replica of the shard names the table's Keeper path: no evidence
	}
	f.sweep()
	now := f.clock.Now()
	var out KeeperView
	for _, r := range f.reps[shard] {
		if f.dropped[r] {
			continue
		}
		kr := KeeperReplica{Name: r}
		if !f.isDown(r) && !f.lookupSkip[r] {
			kr.Host = r
		}
		out.Replicas = append(out.Replicas, kr)
	}
	for _, p := range f.parts {
		if p.day != day || p.shard != shard || !p.inKeeper {
			continue
		}
		k := KeeperPart{Name: f.partName(p)}
		for _, r := range f.reps[shard] {
			if p.visibleOn(r, now) && !f.dropped[r] {
				k.ListedBy = append(k.ListedBy, r)
				if !f.isDown(r) {
					k.CoveredOn = append(k.CoveredOn, r)
				}
			}
		}
		if len(k.ListedBy) == 0 {
			onDropped := false
			for r := range f.dropped {
				onDropped = onDropped || p.visibleOn(r, now)
			}
			if onDropped {
				continue // its only replicas were dropped: Keeper no longer lists it (one not visible yet stays)
			}
		}
		out.Parts = append(out.Parts, k)
	}
	return out, true, nil
}

// lostWithDropped: the part was only on replicas since dropped (SYSTEM DROP REPLICA): lost.
func (f *fakeCH) lostWithDropped(p *fpart, now time.Time) bool {
	on := false
	for _, r := range f.reps[p.shard] {
		if p.visibleOn(r, now) {
			if !f.dropped[r] {
				return false
			}
			on = true
		}
	}
	return on
}

// wholeShardDown: every replica of some shard is silent. Caller holds f.mu.
func (f *fakeCH) wholeShardDown() bool {
	for _, reps := range f.reps {
		all := len(reps) > 0
		for _, r := range reps {
			all = all && (f.isDown(r) || f.dropped[r])
		}
		if all {
			return true
		}
	}
	return false
}

// unequalShards counts the (partition, day, generation) cells whose shards used different numbers of units.
func (f *fakeCH) unequalShards() (n int) {
	type cell struct {
		p   int32
		day int
		gen uint32
	}
	units := map[cell]map[int]map[uint32]bool{}
	for _, p := range f.parts {
		if !p.inKeeper || p.unit == 0 || len(p.rows) == 0 {
			continue
		}
		c := cell{p.rows[0].p, p.day, p.gen}
		if units[c] == nil {
			units[c] = map[int]map[uint32]bool{}
		}
		if units[c][p.shard] == nil {
			units[c][p.shard] = map[uint32]bool{}
		}
		units[c][p.shard][p.unit] = true
	}
	for _, by := range units {
		sizes := map[int]bool{}
		for _, u := range by {
			sizes[len(u)] = true
		}
		if len(by) > 1 && len(sizes) > 1 {
			n++
		}
	}
	return n
}

type interval struct{ from, to time.Time }

// outageCredit: the real time in [from, to] that Keeper outages (each with the 6 minutes of the part check after it) cover:
// the union of the intervals, cut off at the end of the run, so a credit can never exceed the run and the intervals of
// outages that follow each other are not counted twice.
func outageCredit(iv []interval, from, to time.Time) time.Duration {
	s := slices.Clone(iv)
	slices.SortFunc(s, func(a, b interval) int { return a.from.Compare(b.from) })
	var total time.Duration
	var curEnd time.Time
	for _, x := range s {
		a, b := x.from, x.to
		if a.Before(from) {
			a = from
		}
		if b.After(to) {
			b = to
		}
		if !b.After(a) {
			continue
		}
		if a.Before(curEnd) {
			a = curEnd // already counted
		}
		if b.After(a) {
			total += b.Sub(a)
			curEnd = b
		}
	}
	return total
}

// wedged: a foreign identity is held (ghosts) and the run took more than 6 hours of virtual time outside Keeper outages.
func wedged(ghosts bool, run, outage time.Duration) string {
	if ghosts && run-outage > 6*time.Hour {
		return fmt.Sprintf("WEDGED: the run took %v of virtual time, %v of it Keeper outage, with a foreign identity held", run.Round(time.Minute), outage.Round(time.Minute))
	}
	return ""
}
