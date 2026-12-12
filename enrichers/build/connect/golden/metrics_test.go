package golden

import (
	"context"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/redpanda-data/benthos/v4/public/service"
)

// capture is a metrics exporter that records every call on the sanzu_enrich_*, sanzu_flow_* and
// sanzu_protobuf_* series, so the two pipeline forms can be compared call for call (an Incr(0) creates a series
// in Prometheus, so it counts as a call).
type capture struct {
	mu     sync.Mutex
	series map[string]*seriesRec
	buf    []byte
}

type seriesRec struct {
	Gauge bool    // a gauge (else a counter)
	Calls int     // Incr/Set calls
	Sum   float64 // counters: total
	// gauges (data ages): the build epoch each set implies (clock at the set - value), so two
	// runs compare however long each took
	Last     float64 // of the last set
	Min, Max float64 // over all sets
	// gauges: the values themselves (a constant age, e.g. 0 when the epoch is missing, implies a
	// moving epoch)
	LastV, MinV, MaxV float64
}

// Each pipeline names its capture (metrics config `golden_capture: {id: N}`), so pipelines can be
// built in parallel.
var (
	captureMu sync.Mutex
	captures  = map[string]*capture{}
	captureN  int
)

func init() {
	err := service.RegisterMetricsExporter("golden_capture", service.NewConfigSpec().Field(service.NewStringField("id")),
		func(conf *service.ParsedConfig, _ *service.Logger) (service.MetricsExporter, error) {
			id, err := conf.FieldString("id")
			if err != nil {
				return nil, err
			}
			c := &capture{series: map[string]*seriesRec{}}
			captureMu.Lock()
			captures[id] = c
			captureMu.Unlock()
			return c, nil
		})
	if err != nil {
		panic(err)
	}
}

// newCaptureID is the id of the next pipeline's capture.
func newCaptureID() string {
	captureMu.Lock()
	defer captureMu.Unlock()
	captureN++
	return strconv.Itoa(captureN)
}

func takeCapture(id string) *capture {
	captureMu.Lock()
	defer captureMu.Unlock()
	c := captures[id]
	delete(captures, id)
	return c
}

func tracked(name string) bool {
	return strings.HasPrefix(name, "sanzu_enrich_") || strings.HasPrefix(name, "sanzu_flow_") || strings.HasPrefix(name, "sanzu_protobuf_")
}

func (c *capture) rec(k string) *seriesRec {
	r := c.series[k]
	if r == nil {
		r = &seriesRec{}
		c.series[k] = r
	}
	return r
}

type counterFn func(int64)

func (f counterFn) Incr(n int64) { f(n) }

type gaugeFn func(float64)

func (f gaugeFn) Set(v int64)          { f(float64(v)) }
func (f gaugeFn) SetFloat64(v float64) { f(v) }

type nopTimer struct{}

func (nopTimer) Timing(int64) {}

var nopCounter = counterFn(func(int64) {})

func (c *capture) NewCounterCtor(name string, keys ...string) service.MetricsExporterCounterCtor {
	if !tracked(name) {
		return func(...string) service.MetricsExporterCounter { return nopCounter }
	}
	return func(vals ...string) service.MetricsExporterCounter {
		return counterFn(func(n int64) {
			c.mu.Lock()
			r := c.recFor(name, keys, vals)
			r.Calls++
			r.Sum += float64(n)
			c.mu.Unlock()
		})
	}
}

// recFor finds the series under c.mu without allocating once it exists.
func (c *capture) recFor(name string, keys, vals []string) *seriesRec {
	c.buf = append(c.buf[:0], name...)
	c.buf = append(c.buf, '{')
	for i, k := range keys {
		if i > 0 {
			c.buf = append(c.buf, ',')
		}
		c.buf = append(append(append(c.buf, k...), '='), vals[i]...)
	}
	c.buf = append(c.buf, '}')
	if r := c.series[string(c.buf)]; r != nil {
		return r
	}
	return c.rec(string(c.buf))
}

func (c *capture) NewTimerCtor(string, ...string) service.MetricsExporterTimerCtor {
	return func(...string) service.MetricsExporterTimer { return nopTimer{} }
}

func (c *capture) NewGaugeCtor(name string, keys ...string) service.MetricsExporterGaugeCtor {
	if !tracked(name) {
		return func(...string) service.MetricsExporterGauge { return gaugeFn(func(float64) {}) }
	}
	return func(vals ...string) service.MetricsExporterGauge {
		return gaugeFn(func(v float64) {
			c.mu.Lock()
			r := c.recFor(name, keys, vals)
			ep := float64(time.Now().UnixNano())/1e9 - v
			if r.Calls == 0 || ep < r.Min {
				r.Min, r.MinV = ep, v
			}
			if r.Calls == 0 || ep > r.Max {
				r.Max, r.MaxV = ep, v
			}
			r.Calls++
			r.Gauge = true
			r.Last, r.LastV = ep, v
			c.mu.Unlock()
		})
	}
}

func (c *capture) Close(context.Context) error { return nil }

// snapshot returns a copy of the series, keyed by name{labels}.
func (c *capture) snapshot() map[string]seriesRec {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make(map[string]seriesRec, len(c.series))
	for k, v := range c.series {
		out[k] = *v
	}
	return out
}

// fallbacks returns sanzu_flow_fallback_total by reason.
func fallbacks(m map[string]seriesRec) map[string]int {
	return byReason(m, "sanzu_flow_fallback_total")
}

// byReason returns the counter name by its reason label.
func byReason(m map[string]seriesRec, name string) map[string]int {
	out := map[string]int{}
	for k, v := range byProcessor(m) {
		if r, ok := strings.CutPrefix(k, name+"{reason="); ok {
			out[strings.TrimSuffix(r, "}")] += int(v.Sum)
		}
	}
	return out
}

// byProcessor merges the series that differ only in the `label` and `path` labels Benthos adds
// (one per metric processor of a resource in the Bloblang form, one per sanzu_flow): dashboards
// and alerts read these metrics `by (processor)`.
func byProcessor(m map[string]seriesRec) map[string]seriesRec {
	out := map[string]seriesRec{}
	for k, v := range m {
		name, labels, _ := strings.Cut(strings.TrimSuffix(k, "}"), "{")
		var keep []string
		for _, l := range strings.Split(labels, ",") {
			if !strings.HasPrefix(l, "label=") && !strings.HasPrefix(l, "path=") {
				keep = append(keep, l)
			}
		}
		key := name + "{" + strings.Join(keep, ",") + "}"
		a, seen := out[key]
		if !seen || v.Min < a.Min {
			a.Min, a.MinV = v.Min, v.MinV
		}
		if !seen || v.Max > a.Max {
			a.Max, a.MaxV = v.Max, v.MaxV
		}
		a.LastV = v.LastV
		a.Gauge = a.Gauge || v.Gauge
		a.Calls += v.Calls
		a.Sum += v.Sum
		a.Last = v.Last
		out[key] = a
	}
	return out
}

// diffMetrics compares the enrich metrics of two runs by processor: every series present in one
// is present in the other (an Incr(0) creates a series), counters by total (sanzu_flow sums a
// batch's increments), gauges by the build epoch their sets imply (within slack seconds: the age
// is taken from the clock) and by number of sets. The native form may set a gauge once more: its
// handed-over flows run through flow_bloblang, whose counter() starts at 1 too (an age refresh,
// the same value; the refreshes of N flows split over two counters exceed those of one by at
// most one).
func diffMetrics(want, got map[string]seriesRec, slack float64) []string {
	want, got = byProcessor(want), byProcessor(got)
	var d []string
	keys := map[string]bool{}
	for k := range want {
		keys[k] = true
	}
	for k := range got {
		keys[k] = true
	}
	sorted := make([]string, 0, len(keys))
	for k := range keys {
		if !strings.HasPrefix(k, "sanzu_flow_") {
			sorted = append(sorted, k)
		}
	}
	sort.Strings(sorted)
	for _, k := range sorted {
		w, g := want[k], got[k]
		gauge := strings.HasPrefix(k, "sanzu_enrich_data_age_seconds")
		// An enricher (not one of the four processors) sets its age gauge on a clock, in code both
		// forms share: how often depends on run time, not on the form.
		core := strings.Contains(k, "processor=exporter") || strings.Contains(k, "processor=interface") ||
			strings.Contains(k, "processor=geoip") || strings.Contains(k, "processor=prefix")
		// An enricher's other gauges (entries, bytes, breaker_open, sync_interval_seconds) are set
		// on its own clock too: a window may hold a set in one run and none in the other.
		clock := (w.Gauge || g.Gauge) && !core
		switch {
		case clock && (w.Calls == 0 || g.Calls == 0):
		case (w.Calls > 0) != (g.Calls > 0):
			d = append(d, fmt.Sprintf("%s: %d calls (bloblang) vs %d (native)", k, w.Calls, g.Calls))
		case gauge && core && (g.Calls < w.Calls || g.Calls > w.Calls+1):
			d = append(d, fmt.Sprintf("%s: set %d times (bloblang) vs %d (native)", k, w.Calls, g.Calls))
		case !gauge && w.Sum != g.Sum:
			d = append(d, fmt.Sprintf("%s: %v (bloblang) vs %v (native)", k, w.Sum, g.Sum))
		case gauge && (math.Abs(g.Last-w.Last) > slack || math.Abs(g.Min-w.Min) > slack || math.Abs(g.Max-w.Max) > slack) &&
			(g.LastV != w.LastV || g.MinV != w.MinV || g.MaxV != w.MaxV):
			d = append(d, fmt.Sprintf("%s: implied epoch last %.0f min %.0f max %.0f (bloblang) vs %.0f %.0f %.0f (native)",
				k, w.Last, w.Min, w.Max, g.Last, g.Min, g.Max))
		case clock && !gauge && w.LastV != g.LastV:
			d = append(d, fmt.Sprintf("%s: last set to %v (bloblang) vs %v (native)", k, w.LastV, g.LastV))
		}
	}
	return d
}
