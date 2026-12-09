package sdk

// The typed running enricher: the per-flow path and the fetching of cold keys.

import (
	"context"
	"errors"
	"math"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"
)

// runner is a running enricher as the Runtime and the tools see it.
type runner interface {
	base() *instance
	process(ctx context.Context, rows []Row, now int64)
	start(ctx context.Context, wg *sync.WaitGroup)
	stop()
	ready() <-chan struct{} // closed once a listed table exists; nil if not listed
	observe(now int64)
	toolbox
}

type job[K comparable] struct {
	k K
	f *flight
}

type enricher[K comparable] struct {
	*instance
	src    source[K]
	listed bool

	tbl       atomic.Pointer[table[K]]
	readyCh   chan struct{}
	readyOnce sync.Once
	syncMu    sync.Mutex

	cache *cache[K]
	queue chan job[K]
	// beforeFetch, set by tests only, runs between a caller's cache read and its
	// fetchAsync: the gap in which another fetch of the key can finish.
	beforeFetch func()
	br          breaker
	lim         *limiter
	allow       allowance

	// Oldest fetch time served from the lookup cache in the current and in the
	// previous minute (data age of a lookup-only enricher).
	observeMu  sync.Mutex // guards oldestPrev, rotated, missesLogged
	oldest     atomic.Int64
	oldestPrev int64
	rotated    int64

	misses       missTracker[K]
	missesLogged int64
	errLog       every
	degradedLog  every
	started      int64
}

const (
	queueLen       = 1024
	errorHold      = 5 * time.Second // no new call for a key that just failed
	maxInterned    = 100_000
	noOldest       = math.MaxInt64
	missReportEach = 5 * time.Minute
)

func newEnricher[K comparable](in *instance, src source[K]) *enricher[K] {
	now := in.clock()
	e := &enricher[K]{
		instance: in,
		src:      src,
		listed:   src.list != nil || src.prefixes != nil,
		lim:      newLimiter(in.settings.SourceRPS, now),
		allow:    allowance{perSecond: in.settings.WaitAllowance, avail: in.settings.WaitAllowance, last: now},
		started:  now.UnixNano(),
	}
	e.br = breaker{threshold: in.settings.BreakerFailures, base: in.settings.BreakerCooldown}
	e.oldest.Store(noOldest)
	e.oldestPrev, e.rotated, e.missesLogged = noOldest, e.started, e.started
	if e.listed {
		e.readyCh = make(chan struct{})
	}
	if e.usesCache() {
		e.cache = newCache[K](in.settings.MaxBytes)
		e.queue = make(chan job[K], queueLen)
	}
	return e
}

// usesCache: flows can trigger per-key lookups.
func (e *enricher[K]) usesCache() bool {
	return e.src.lookup != nil && (!e.listed || (e.settings.LookupUnlisted && e.src.prefixes == nil))
}

func (e *enricher[K]) base() *instance        { return e.instance }
func (e *enricher[K]) ready() <-chan struct{} { return e.readyCh }

func (e *enricher[K]) start(ctx context.Context, wg *sync.WaitGroup) {
	e.m.declare(e.name)
	if e.degraded != "" {
		return
	}
	if e.cache != nil {
		in := &interner{max: maxInterned}
		for range e.settings.MaxInFlight {
			wg.Add(1)
			go func() {
				defer wg.Done()
				e.worker(ctx, in)
			}()
		}
	}
	if e.listed {
		wg.Add(1)
		go func() {
			defer wg.Done()
			e.syncLoop(ctx)
		}()
	}
}

func (e *enricher[K]) stop() {
	if e.src.close != nil {
		if _, err := safeCall(func() (struct{}, error) { return struct{}{}, e.src.close() }); err != nil {
			e.log.Warnf("enricher %s: closing the source: %v", e.name, err)
		}
	}
}

// ---------------------------------------------------------------------------
// Per flow.

type pending[K comparable] struct {
	row      Row
	k        K
	b        *boundBinding
	f        *flight
	fallback *centry // an expired found value, served if the fetch gives none
}

type batch[K comparable] struct {
	now   int64
	tbl   *table[K]
	stale bool // the listed table is older than stale_after
	fault reason
	st    batchStats
	pend  []pending[K]
}

func (e *enricher[K]) process(ctx context.Context, rows []Row, now int64) {
	var bt batch[K]
	bt.now = now
	switch {
	case e.degraded != "":
		bt.fault = rDegraded
		if e.degradedLog.ok(now, time.Minute) {
			e.log.Warnf("enricher %s is degraded, flows are flagged %s: %s", e.name, e.flagUn, e.degraded)
		}
	case e.schemaMissing.Load():
		bt.fault = rSchema
	case e.listed:
		if bt.tbl = e.tbl.Load(); bt.tbl != nil {
			bt.stale = now-bt.tbl.fetched > int64(e.listedStaleAfter())
		}
	}
	for _, row := range rows {
		if row != nil {
			e.row(row, &bt)
		}
	}
	if len(bt.pend) > 0 {
		e.await(ctx, &bt)
	}
	e.m.flush(e.labels, &bt.st)
}

// contain turns a panic while handling one flow into a flag on that flow.
func (e *enricher[K]) contain(row Row, bt *batch[K]) {
	if r := recover(); r != nil {
		bt.st.errors++
		if e.errLog.ok(bt.now, 10*time.Second) {
			e.log.Errorf("enricher %s: recovered from a panic on a flow: %v", e.name, r)
		}
		e.flagUnavailable(row, rError, &bt.st)
	}
}

func (e *enricher[K]) row(row Row, bt *batch[K]) {
	defer e.contain(row, bt)
	looked := false
	for i := range e.bound {
		b := &e.bound[i]
		var k K
		status := e.extract(row, b, unsafe.Pointer(&k))
		if status == keySkip {
			bt.st.skipped++
			if bt.fault != rSchema {
				e.write(row, b, e.defaults)
			}
			continue
		}
		if !looked {
			looked = true
			bt.st.lookups++
			if bt.fault == rDegraded {
				bt.st.errors++
			}
		}
		switch {
		case bt.fault == rSchema:
			// The columns do not exist: writing them would lose data silently.
			e.flagUnavailable(row, rSchema, &bt.st)
		case bt.fault != rNone:
			e.write(row, b, e.defaults)
			e.flagUnavailable(row, bt.fault, &bt.st)
		case status == keyDependency:
			e.write(row, b, e.defaults)
			e.flagUnavailable(row, rDependency, &bt.st)
		case status == keyBad:
			e.write(row, b, e.defaults)
			e.flagUnavailable(row, rError, &bt.st)
		case e.listed:
			e.fromTable(row, b, k, bt)
		default:
			e.fromCache(row, b, k, bt)
		}
	}
}

func (e *enricher[K]) fromTable(row Row, b *boundBinding, k K, bt *batch[K]) {
	t := bt.tbl
	if t != nil {
		var idx uint32
		var ok bool
		if e.src.prefixes != nil {
			ip := (*IP)(unsafe.Add(unsafe.Pointer(&k), e.def.keys[0].offset))
			idx, ok = t.lpm(ip.Addr)
		} else {
			idx, ok = t.keys[k]
		}
		if ok {
			bt.st.hits++
			switch idx {
			case idxAmbiguous:
				e.write(row, b, e.defaults)
				e.flagUnavailable(row, rAmbiguous, &bt.st)
			case idxInvalid:
				e.write(row, b, e.defaults)
				e.flagUnavailable(row, rError, &bt.st)
			default:
				e.write(row, b, t.at(idx))
				if bt.stale {
					e.flagStaleValue(row, &bt.st)
				}
			}
			return
		}
	}
	if e.cache != nil { // lookup_unlisted
		e.fromCache(row, b, k, bt)
		return
	}
	e.write(row, b, e.defaults)
	if t == nil {
		e.flagUnavailable(row, rIncomplete, &bt.st)
		return
	}
	// Absent from a complete table: authoritative, as of the table's age.
	bt.st.hits++
	if e.notFound(row, k, bt) && bt.stale {
		e.flagStaleValue(row, &bt.st)
	}
}

// expected reports that the source says absence is normal for this key.
func (e *enricher[K]) expected(k K) bool { return e.src.flagMiss != nil && !e.src.flagMiss(k) }

// notFound records an authoritative miss and reports whether it was flagged.
func (e *enricher[K]) notFound(row Row, k K, bt *batch[K]) bool {
	if e.expected(k) {
		return false
	}
	e.flagNotFound(row, &bt.st)
	e.misses.add(k)
	return true
}

func (e *enricher[K]) fromCache(row Row, b *boundBinding, k K, bt *batch[K]) {
	c := e.cache.get(k)
	var fallback *centry
	if c != nil {
		if c.used.Load() != bt.now {
			c.used.Store(bt.now)
		}
		if c.state == stError {
			if bt.now < c.retryAt.Load() && !e.br.blocked(bt.now) {
				e.write(row, b, e.defaults)
				e.flagUnavailable(row, rError, &bt.st)
				return
			}
		} else {
			// An answer: found, not found or ambiguous.
			ttl := e.settings.TTL
			if c.state != stFound {
				ttl = e.settings.NegativeTTL
			}
			if age := time.Duration(bt.now - c.fetched); age < ttl {
				bt.st.hits++
				e.serve(row, b, k, c, bt)
				// Refresh ahead of expiry so that hot keys never miss.
				if age >= ttl*4/5 {
					e.refresh(k, c, bt.now)
				}
				return
			}
			// Expired. After a recent failure do not wait for it again.
			if bt.now < c.retryAt.Load() || e.br.blocked(bt.now) {
				e.serve(row, b, k, c, bt)
				return
			}
			fallback = c // serve it if the refetch gives no answer in time
		}
	}
	if fallback == nil && e.br.blocked(bt.now) {
		e.write(row, b, e.defaults)
		e.flagUnavailable(row, rBreaker, &bt.st)
		return
	}
	f := e.fetchAsync(k, c, bt.now)
	if f == nil { // the queue is full
		if fallback != nil {
			e.serve(row, b, k, fallback, bt)
			return
		}
		e.write(row, b, e.defaults)
		e.flagUnavailable(row, rBudget, &bt.st)
		return
	}
	bt.pend = append(bt.pend, pending[K]{row: row, k: k, b: b, f: f, fallback: fallback})
}

// serve writes a cache entry's verdict. An answer older than stale_after (its
// refetches have been failing) says so.
func (e *enricher[K]) serve(row Row, b *boundBinding, k K, c *centry, bt *batch[K]) {
	stale := bt.now-c.fetched > int64(e.lookupStaleAfter())
	switch c.state {
	case stFound:
		e.write(row, b, c.vals)
		if stale {
			e.flagStaleValue(row, &bt.st)
		}
		for o := e.oldest.Load(); c.fetched < o && !e.oldest.CompareAndSwap(o, c.fetched); o = e.oldest.Load() {
		}
	case stNotFound:
		e.write(row, b, e.defaults)
		if e.notFound(row, k, bt) && stale {
			e.flagStaleValue(row, &bt.st)
		}
	case stAmbiguous:
		e.write(row, b, e.defaults)
		e.flagUnavailable(row, rAmbiguous, &bt.st)
	default:
		e.write(row, b, e.defaults)
		e.flagUnavailable(row, rError, &bt.st)
	}
}

// await gives the batch's fetches one shared wait of at most wait_budget, if the
// allowance has time left, then settles every waiting flow.
func (e *enricher[K]) await(ctx context.Context, bt *batch[K]) {
	late := rAllowance
	if e.allow.open(e.clock()) {
		late = rBudget
		start := time.Now()
		timer := time.NewTimer(e.settings.WaitBudget)
	wait:
		for i := range bt.pend {
			select {
			case <-bt.pend[i].f.done:
			case <-timer.C:
				break wait
			case <-ctx.Done():
				break wait
			}
		}
		timer.Stop()
		e.allow.charge(time.Since(start))
	}
	bt.now = e.now()
	for i := range bt.pend {
		e.settle(&bt.pend[i], late, bt)
	}
}

func (e *enricher[K]) settle(p *pending[K], late reason, bt *batch[K]) {
	defer e.contain(p.row, bt)
	why := late
	var res *centry
	select {
	case <-p.f.done:
		res, why = p.f.res, p.f.why
	default:
	}
	switch {
	case res != nil && res.state != stError:
		e.serve(p.row, p.b, p.k, res, bt)
	case p.fallback != nil:
		e.serve(p.row, p.b, p.k, p.fallback, bt)
	default:
		if res != nil {
			why = rError
		}
		e.write(p.row, p.b, e.defaults)
		e.flagUnavailable(p.row, why, &bt.st)
	}
}

// ---------------------------------------------------------------------------
// Fetching.

// fetchAsync returns the in-progress fetch of k, starting one if needed; nil if
// there is no room to queue it. seen is the entry the caller read: a fetch may
// have finished since, and then its outcome is returned as a completed flight.
func (e *enricher[K]) fetchAsync(k K, seen *centry, now int64) *flight {
	if e.beforeFetch != nil {
		e.beforeFetch()
	}
	s := &e.cache.shards[e.cache.index(k)]
	s.mu.Lock()
	defer s.mu.Unlock()
	if f := s.flights[k]; f != nil {
		return f
	}
	if cur := s.m[k]; cur != nil {
		if cur != seen {
			return finished(cur, 0)
		}
		// It failed and kept the old value, holding the key for a while.
		if now < cur.retryAt.Load() {
			return finished(nil, rError)
		}
	}
	f := &flight{done: make(chan struct{})}
	select {
	case e.queue <- job[K]{k, f}:
		s.flights[k] = f
		return f
	default:
		return nil
	}
}

func (e *enricher[K]) refresh(k K, c *centry, now int64) {
	if now < c.retryAt.Load() || e.br.blocked(now) || !c.refreshing.CompareAndSwap(false, true) {
		return
	}
	// If nothing is in progress, nothing else will clear the mark.
	if f := e.fetchAsync(k, c, now); f == nil || f.isDone() {
		c.refreshing.Store(false)
	}
}

func (e *enricher[K]) worker(ctx context.Context, strs *interner) {
	for {
		select {
		case <-ctx.Done():
			return
		case j := <-e.queue:
			e.guard("fetching", func() { e.fetch(ctx, j, strs) })
		}
	}
}

// fetch runs one queued lookup. The flight is completed on every path.
func (e *enricher[K]) fetch(ctx context.Context, j job[K], strs *interner) {
	j.f.why = rError
	defer func() {
		if old := e.cache.get(j.k); old != nil {
			old.refreshing.Store(false)
		}
		s := &e.cache.shards[e.cache.index(j.k)]
		s.mu.Lock()
		delete(s.flights, j.k)
		s.mu.Unlock()
		close(j.f.done)
	}()

	ok, probe := e.br.allow(e.now())
	if !ok {
		j.f.why = rBreaker
		return
	}
	if !e.lim.wait(ctx, e.clock) {
		e.br.abort(probe)
		return
	}
	vals, err := e.call(ctx, j.k)
	now := e.now()
	c := &centry{fetched: now}
	c.used.Store(now)
	switch {
	case err == nil:
		c.vals = vals
		c.size = compact(vals, e.def.outs, strs)
	case errors.Is(err, ErrNotFound):
		c.state = stNotFound
	case errors.Is(err, ErrAmbiguous):
		c.state = stAmbiguous
	default:
		if ctx.Err() != nil { // shutting down
			e.br.abort(probe)
			return
		}
		e.failed(err, now, probe)
		hold := int64(min(errorHold, e.settings.NegativeTTL))
		if old := e.cache.get(j.k); old != nil && old.state != stError {
			old.retryAt.Store(now + hold) // keep serving it
			return
		}
		c.state = stError
		c.retryAt.Store(now + hold)
	}
	if c.state != stError {
		e.br.success()
	}
	e.cache.put(j.k, e.def.keys, c)
	j.f.res = c
}

func (e *enricher[K]) failed(err error, now int64, probe bool) {
	e.m.errors(1, e.name)
	if e.br.failure(now, probe) {
		e.log.Warnf("enricher %s: %d consecutive source errors, not calling it for %s: %v", e.name, e.settings.BreakerFailures, e.settings.BreakerCooldown, err)
	} else if e.errLog.ok(now, 10*time.Second) {
		e.log.Warnf("enricher %s: source error: %v", e.name, err)
	}
}

// call makes one Lookup under the call timeout, containing panics.
func (e *enricher[K]) call(ctx context.Context, k K) ([]any, error) {
	ctx, cancel := context.WithTimeout(ctx, e.settings.Timeout)
	defer cancel()
	e.m.sourceRequests(1, e.name)
	start := time.Now()
	defer func() { e.m.latency(time.Since(start), e.name) }()
	return safeCall(func() ([]any, error) { return e.src.lookup(ctx, k) })
}

// ---------------------------------------------------------------------------
// Periodic bookkeeping.

// observe publishes the gauges and the missed-key report.
func (e *enricher[K]) observe(now int64) {
	e.observeMu.Lock()
	defer e.observeMu.Unlock()
	var entries, size int64
	age := time.Duration(0)
	if t := e.tbl.Load(); t != nil {
		entries, size = int64(t.size()), t.bytes
		age = time.Duration(now - t.fetched)
	} else if e.listed && e.degraded == "" {
		age = time.Duration(now - e.started) // nothing loaded yet
	}
	if e.cache != nil {
		entries += e.cache.n.Load()
		size += e.cache.bytes.Load()
		if !e.listed {
			if now-e.rotated >= int64(time.Minute) {
				e.oldestPrev, e.rotated = e.oldest.Swap(noOldest), now
			}
			if o := min(e.oldest.Load(), e.oldestPrev); o != noOldest {
				age = time.Duration(now - o)
			}
		}
	}
	e.m.dataAge(max(0, age.Seconds()), e.name)
	e.m.entries(float64(entries), e.name)
	e.m.bytes(float64(size), e.name)
	open := 0.0
	if e.br.open() {
		open = 1
	}
	e.m.breakerOpen(open, e.name)
	if e.listed {
		// Lets one rule alert on data_age_seconds for every listed enricher.
		e.m.syncInterval(e.settings.SyncInterval.Seconds(), e.name)
	}

	if now-e.missesLogged >= int64(missReportEach) {
		e.missesLogged = now
		if top := e.misses.top(10, func(k K) string { return keyText(unsafe.Pointer(&k), e.def.keys) }); len(top) > 0 {
			e.log.Infof("enricher %s: most missed keys: %v", e.name, top)
		}
	}
}
