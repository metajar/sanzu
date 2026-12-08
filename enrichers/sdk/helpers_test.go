package sdk_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metajar/sanzu/enrichers/sdk"
	"github.com/metajar/sanzu/enrichers/sdk/sdktest"
)

type tcfg struct {
	URL   string     `sanzu:"url"`
	Token sdk.Secret `sanzu:"token"`
	Limit int        `sanzu:"limit"`
}

type tkey struct {
	Host sdk.IP `sanzu:"host"`
}

type tout struct {
	Site  string   `sanzu:"site"`
	Role  string   `sanzu:"role"`
	Speed uint64   `sanzu:"speed"`
	Tags  []string `sanzu:"tags"`
}

func ip(s string) sdk.IP {
	a, err := sdk.ParseIP(s)
	if err != nil {
		panic(err)
	}
	return a
}

// fake is a counting source whose behaviour a test changes at will.
type fake struct {
	mu      sync.Mutex
	data    map[tkey]tout
	err     error         // returned by Lookup and List
	delay   time.Duration // before answering
	gate    chan struct{} // if set, Lookup and List block until it closes
	panics  bool
	partial int // List emits this many entries, then fails

	lookups atomic.Int64
	lists   atomic.Int64
}

func newFake(hosts ...string) *fake {
	f := &fake{data: map[tkey]tout{}}
	for _, h := range hosts {
		f.data[tkey{ip(h)}] = tout{Site: "site-" + h, Role: "edge", Speed: 10, Tags: []string{"a", "b"}}
	}
	return f
}

func (f *fake) set(change func()) {
	f.mu.Lock()
	defer f.mu.Unlock()
	change()
}

func (f *fake) wait(ctx context.Context) error {
	f.mu.Lock()
	delay, gate, panics, err := f.delay, f.gate, f.panics, f.err
	f.mu.Unlock()
	if gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	select {
	case <-time.After(delay):
	case <-ctx.Done():
		return ctx.Err()
	}
	if panics {
		panic("boom in the source")
	}
	return err
}

func (f *fake) lookup(ctx context.Context, k tkey) (tout, error) {
	f.lookups.Add(1)
	if err := f.wait(ctx); err != nil {
		return tout{}, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	o, ok := f.data[k]
	if !ok {
		return tout{}, sdk.ErrNotFound
	}
	return o, nil
}

func (f *fake) list(ctx context.Context, emit func(tkey, tout)) error {
	f.lists.Add(1)
	if err := f.wait(ctx); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for k, o := range f.data {
		if f.partial > 0 && n == f.partial {
			return errors.New("connection reset mid-list")
		}
		emit(k, o)
		n++
	}
	return nil
}

type looker struct{ f *fake }

func (s looker) Lookup(ctx context.Context, k tkey) (tout, error) { return s.f.lookup(ctx, k) }

type lister struct{ f *fake }

func (s lister) List(ctx context.Context, emit func(tkey, tout)) error { return s.f.list(ctx, emit) }

type both struct {
	looker
	lister
}

type harness struct {
	t     *testing.T
	rt    sdk.Runtime
	clock *sdktest.Clock
	m     *sdktest.Metrics
	log   *sdktest.Logger
	dir   string
	name  string
}

var testBindings = []sdk.Binding{
	{Prefix: "t_src_", Key: map[string]string{"host": "src_addr"}},
	{Prefix: "t_dst_", Key: map[string]string{"host": "dst_addr"}},
}

// register adds enricher "t" for the duration of the test.
func register(t *testing.T, source any) {
	t.Helper()
	registerDef(t, sdk.Def[tcfg, tkey, tout]{
		Name: "t", Doc: "test", Bindings: testBindings,
		New: func(tcfg) (any, error) { return source, nil },
	})
}

func registerDef[C any, K comparable, O any](t *testing.T, d sdk.Def[C, K, O]) {
	t.Helper()
	sdk.Register(d)
	t.Cleanup(func() { sdk.Unregister(d.Name) })
}

// Settings that make waits generous and the rate limit irrelevant, so that a
// test controls exactly the knob it is about.
const quiet = "  wait_budget: 30s\n  wait_allowance: 1h\n  source_rps: 100000\n"

func writeDir(t *testing.T, files map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	for n, body := range files {
		if err := os.WriteFile(filepath.Join(dir, n), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

// start runs the enricher "t" with extra YAML settings (two-space indented).
func start(t *testing.T, settings string) *harness {
	t.Helper()
	return startFiles(t, map[string]string{"t.yaml": "t:\n  enabled: true\n" + settings}, sdk.RuntimeOptions{})
}

func startFiles(t *testing.T, files map[string]string, opts sdk.RuntimeOptions) *harness {
	t.Helper()
	h := &harness{t: t, clock: sdktest.NewClock(), m: &sdktest.Metrics{}, log: &sdktest.Logger{}, name: "t"}
	h.dir = writeDir(t, files)
	opts.Dir, opts.Logger, opts.Metrics, opts.Now = h.dir, h.log, h.m, h.clock.Now
	rt, err := sdk.NewRuntime(opts)
	if err != nil {
		t.Fatal(err)
	}
	h.rt = rt
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if err := rt.Close(ctx); err != nil {
			t.Errorf("Close: %v", err)
		}
	})
	return h
}

func (h *harness) process(rows ...sdk.Row) { h.rt.ProcessBatch(context.Background(), rows) }

// one processes a flow from src to nowhere.
func (h *harness) one(src string) sdk.Row {
	r := sdktest.Row("src_addr", src, "dst_addr", "::")
	h.process(r)
	return r
}

func (h *harness) metric(name string, extra ...string) float64 {
	return h.m.Get("sanzu_enrich_"+name, append([]string{h.name}, extra...)...)
}

// expect checks the source-side site column and the flags of a row.
func (h *harness) expect(r sdk.Row, site string, flags ...string) {
	h.t.Helper()
	if got := r["t_src_site"]; got != site {
		h.t.Errorf("t_src_site = %#v, want %q (flags %v)", got, site, sdktest.Flags(r))
	}
	if got := sdktest.Flags(r); !slices.Equal(got, flags) {
		h.t.Errorf("flags = %v, want %v\n%s", got, flags, strings.Join(h.log.Lines(), "\n"))
	}
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(30 * time.Second); !cond(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

// logged waits for a background event to reach the log. Never assume that it
// happened within some preload_wait.
func (h *harness) logged(what string) {
	h.t.Helper()
	eventually(h.t, "the log line "+what, func() bool { return h.log.Contains(what) })
}

// settle gives background work a chance to make a call it should not make.
func settle() { time.Sleep(50 * time.Millisecond) }

func writeDirB(b *testing.B, yaml string) string {
	dir := b.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "b.yaml"), []byte(yaml), 0o600); err != nil {
		b.Fatal(err)
	}
	return dir
}
