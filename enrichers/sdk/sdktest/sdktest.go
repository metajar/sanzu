// Package sdktest helps test enrichers: a fake clock, a recording metrics
// registry and logger, row helpers, and the conformance suite every enricher's
// tests should run (see Conformance).
package sdktest

import (
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/metajar/sanzu/enrichers/sdk"
)

// Clock is a settable clock for sdk.RuntimeOptions.Now.
type Clock struct {
	mu  sync.Mutex
	now time.Time
}

// NewClock starts at a fixed instant.
func NewClock() *Clock { return &Clock{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)} }

// Now is the current fake time.
func (c *Clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

// Advance moves the clock forward.
func (c *Clock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// Row builds a flow row from column/value pairs, with an empty enrich_missing.
func Row(pairs ...any) sdk.Row {
	r := sdk.Row{"enrich_missing": []any{}}
	for i := 0; i+1 < len(pairs); i += 2 {
		r[pairs[i].(string)] = pairs[i+1]
	}
	return r
}

// Flags returns enrich_missing as strings.
func Flags(r sdk.Row) []string {
	var out []string
	if l, ok := r["enrich_missing"].([]any); ok {
		for _, e := range l {
			out = append(out, fmt.Sprint(e))
		}
	}
	return out
}

// Metrics records what a Runtime reports. Series are named
// "metric{label,values}", e.g. "sanzu_enrich_unavailable_total{netbox,error}".
type Metrics struct {
	mu     sync.Mutex
	values map[string]float64
}

func (m *Metrics) add(name string, labels []string, v float64, set bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.values == nil {
		m.values = map[string]float64{}
	}
	k := name + "{" + strings.Join(labels, ",") + "}"
	if !set {
		v += m.values[k]
	}
	m.values[k] = v
}

// Get returns a series' value (0 if never reported). A timer series holds the
// number of observations.
func (m *Metrics) Get(name string, labelValues ...string) float64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.values[name+"{"+strings.Join(labelValues, ",")+"}"]
}

// Counter implements sdk.Metrics.
func (m *Metrics) Counter(name string, _ ...string) func(int64, ...string) {
	return func(d int64, l ...string) { m.add(name, l, float64(d), false) }
}

// Gauge implements sdk.Metrics.
func (m *Metrics) Gauge(name string, _ ...string) func(float64, ...string) {
	return func(v float64, l ...string) { m.add(name, l, v, true) }
}

// Timer implements sdk.Metrics.
func (m *Metrics) Timer(name string, _ ...string) func(time.Duration, ...string) {
	return func(_ time.Duration, l ...string) { m.add(name, l, 1, false) }
}

// Logger records every message.
type Logger struct {
	mu    sync.Mutex
	lines []string
}

func (l *Logger) log(level, f string, a []any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lines = append(l.lines, level+" "+fmt.Sprintf(f, a...))
}

// Debugf implements sdk.Logger.
func (l *Logger) Debugf(f string, a ...any) { l.log("DEBUG", f, a) }

// Infof implements sdk.Logger.
func (l *Logger) Infof(f string, a ...any) { l.log("INFO", f, a) }

// Warnf implements sdk.Logger.
func (l *Logger) Warnf(f string, a ...any) { l.log("WARN", f, a) }

// Errorf implements sdk.Logger.
func (l *Logger) Errorf(f string, a ...any) { l.log("ERROR", f, a) }

// Lines returns the messages so far.
func (l *Logger) Lines() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.lines)
}

// Contains reports whether any message contains s.
func (l *Logger) Contains(s string) bool {
	return slices.ContainsFunc(l.Lines(), func(line string) bool { return strings.Contains(line, s) })
}
