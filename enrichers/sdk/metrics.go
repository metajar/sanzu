package sdk

import (
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"
)

type reason uint8

const (
	rNone reason = iota
	rError
	rBudget
	rAllowance
	rBreaker
	rDegraded
	rIncomplete
	rAmbiguous
	rSchema
	rDependency
	nReasons
)

var reasonNames = [nReasons]string{"", "error", "budget", "allowance", "breaker", "degraded", "incomplete", "ambiguous", "schema", "dependency"}

// batchStats aggregates one enricher's counters over one batch.
type batchStats struct {
	lookups, misses, errors, hits, stale, skipped int64
	unavailable                                   [nReasons]int64
}

type counter = func(int64, ...string)
type gauge = func(float64, ...string)

type metricSet struct {
	lookups, misses, errors, hits, stale, skipped counter
	sourceRequests, syncRejected, mismatch        counter
	unavailable                                   counter
	dataAge, entries, bytes, breakerOpen          gauge
	syncInterval                                  gauge // listed enrichers only
	latency                                       func(time.Duration, ...string)
}

func newMetricSet(m Metrics) *metricSet {
	if m == nil {
		m = nopMetrics{}
	}
	c := func(name string) counter { return m.Counter("sanzu_enrich_"+name, "processor") }
	g := func(name string) gauge { return m.Gauge("sanzu_enrich_"+name, "processor") }
	return &metricSet{
		lookups: c("lookups_total"), misses: c("misses_total"), errors: c("errors_total"),
		hits: c("cache_hits_total"), stale: c("stale_total"), skipped: c("skipped_total"),
		sourceRequests: c("source_requests_total"), syncRejected: c("sync_rejected_total"),
		mismatch:    c("list_lookup_mismatch_total"),
		unavailable: m.Counter("sanzu_enrich_unavailable_total", "processor", "reason"),
		dataAge:     g("data_age_seconds"), entries: g("entries"), bytes: g("bytes"),
		breakerOpen: g("breaker_open"), syncInterval: g("sync_interval_seconds"),
		latency: m.Timer("sanzu_enrich_source_latency_seconds", "processor"),
	}
}

// declare creates every series at zero, so that rates and alerts work from the start.
func (m *metricSet) declare(name string) {
	for _, c := range []counter{m.lookups, m.misses, m.errors, m.hits, m.stale, m.skipped, m.sourceRequests, m.syncRejected, m.mismatch} {
		c(0, name)
	}
}

// flush reports one batch. labels is the enricher's label values, reused so that
// a batch of one flow does not allocate for them.
func (m *metricSet) flush(labels []string, s *batchStats) {
	add := func(c counter, v int64) {
		if v != 0 {
			c(v, labels...)
		}
	}
	add(m.lookups, s.lookups)
	add(m.misses, s.misses)
	add(m.errors, s.errors)
	add(m.hits, s.hits)
	add(m.stale, s.stale)
	add(m.skipped, s.skipped)
	for r, v := range s.unavailable {
		if v != 0 {
			m.unavailable(v, labels[0], reasonNames[r])
		}
	}
}

type nopMetrics struct{}

func (nopMetrics) Counter(string, ...string) func(int64, ...string) { return func(int64, ...string) {} }
func (nopMetrics) Gauge(string, ...string) func(float64, ...string) {
	return func(float64, ...string) {}
}
func (nopMetrics) Timer(string, ...string) func(time.Duration, ...string) {
	return func(time.Duration, ...string) {}
}

type nopLogger struct{}

func (nopLogger) Debugf(string, ...any) {}
func (nopLogger) Infof(string, ...any)  {}
func (nopLogger) Warnf(string, ...any)  {}
func (nopLogger) Errorf(string, ...any) {}

// redactingLogger removes secret values from every message, including those
// inside source errors (a URL carrying a token, an echoed request).
type redactingLogger struct {
	l       Logger
	secrets []string
}

func (r redactingLogger) clean(format string, args []any) string {
	s := fmt.Sprintf(format, args...)
	for _, v := range r.secrets {
		if v != "" {
			s = strings.ReplaceAll(s, v, "[redacted]")
		}
	}
	return s
}

func (r redactingLogger) Debugf(f string, a ...any) { r.l.Debugf("%s", r.clean(f, a)) }
func (r redactingLogger) Infof(f string, a ...any)  { r.l.Infof("%s", r.clean(f, a)) }
func (r redactingLogger) Warnf(f string, a ...any)  { r.l.Warnf("%s", r.clean(f, a)) }
func (r redactingLogger) Errorf(f string, a ...any) { r.l.Errorf("%s", r.clean(f, a)) }

// every lets one event through per interval.
type every struct {
	mu   sync.Mutex
	last int64
}

func (e *every) ok(now int64, d time.Duration) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.last != 0 && now-e.last < int64(d) {
		return false
	}
	e.last = now
	return true
}

// missTracker keeps the not-found keys of the current reporting period.
type missTracker[K comparable] struct {
	mu sync.Mutex
	m  map[K]uint64
}

const missTracked = 1000

// add counts a miss. It never queues the flow path: under contention the miss is
// not counted, which only samples the report.
func (t *missTracker[K]) add(k K) {
	if !t.mu.TryLock() {
		return
	}
	defer t.mu.Unlock()
	if t.m == nil {
		t.m = map[K]uint64{}
	}
	if n, ok := t.m[k]; ok || len(t.m) < missTracked {
		t.m[k] = n + 1
	}
}

// top removes and returns the n most missed keys.
func (t *missTracker[K]) top(n int, text func(K) string) []string {
	t.mu.Lock()
	m := t.m
	t.m = nil
	t.mu.Unlock()
	type kv struct {
		k K
		n uint64
	}
	all := make([]kv, 0, len(m))
	for k, c := range m {
		all = append(all, kv{k, c})
	}
	slices.SortFunc(all, func(a, b kv) int { return int(b.n) - int(a.n) })
	var out []string
	for _, e := range all[:min(n, len(all))] {
		out = append(out, fmt.Sprintf("{%s} x%d", text(e.k), e.n))
	}
	return out
}
