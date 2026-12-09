package sdk_test

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/metajar/sanzu/enrichers/sdk"
	"github.com/metajar/sanzu/enrichers/sdk/sdktest"
)

func hosts(n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprintf("10.0.%d.%d", i/250, i%250+1)
	}
	return out
}

func listedSource(f *fake) any { return both{looker{f}, lister{f}} }

func TestPreloadGate(t *testing.T) {
	f := newFake("192.0.2.1")
	gate := make(chan struct{})
	f.gate = gate
	register(t, lister{f})
	h := start(t, "  preload_wait: 30s\n")

	r := sdktest.Row("src_addr", "192.0.2.1", "dst_addr", "::")
	done := make(chan struct{})
	go func() { h.process(r); close(done) }()
	select {
	case <-done:
		t.Fatal("the first batch did not wait for the first list")
	case <-time.After(100 * time.Millisecond):
	}
	close(gate)
	select {
	case <-done:
	case <-time.After(30 * time.Second):
		t.Fatal("the first batch did not resume after the list")
	}
	h.expect(r, "site-192.0.2.1")
}

// The deadline is shared: several slow sources do not add up.
func TestPreloadDeadlineShared(t *testing.T) {
	slow := newFake()
	slow.delay = time.Hour
	for _, n := range []string{"a", "b", "c"} {
		registerDef(t, sdk.Def[tcfg, tkey, tout]{
			Name: n, Bindings: []sdk.Binding{{Prefix: n + "_", Key: map[string]string{"host": "src_addr"}}},
			New: func(tcfg) (any, error) { return lister{slow}, nil },
		})
	}
	h := startFiles(t, map[string]string{"x.yaml": "a: {enabled: true, preload_wait: 2s}\nb: {enabled: true, preload_wait: 2s}\nc: {enabled: true, preload_wait: 2s}\n"}, sdk.RuntimeOptions{})
	r := sdktest.Row("src_addr", "192.0.2.1")
	at := time.Now()
	h.process(r)
	if d := time.Since(at); d < 1500*time.Millisecond || d > 5*time.Second {
		t.Fatalf("first batch waited %s, want about 2s once (not 6s)", d)
	}
	if got := sdktest.Flags(r); strings.Join(got, " ") != "a:unavailable b:unavailable c:unavailable" {
		t.Fatalf("flags %v", got)
	}
}

func TestAbsentIsNotFoundWithoutCalls(t *testing.T) {
	f := newFake("192.0.2.1")
	register(t, listedSource(f))
	h := start(t, "")
	h.expect(h.one("192.0.2.1"), "site-192.0.2.1") // also makes the first list's agreement sample happen
	eventually(t, "the agreement sample", func() bool { return f.lookups.Load() == 1 })
	for i := range 100 {
		h.expect(h.one(fmt.Sprintf("198.51.100.%d", i)), "", "t")
	}
	settle()
	if f.lookups.Load() != 1 || f.lists.Load() != 1 {
		t.Fatalf("lookups %d lists %d: flows must not reach a complete listed source", f.lookups.Load(), f.lists.Load())
	}
	if h.metric("misses_total") != 100 || h.metric("lookups_total") != 101 || h.metric("list_lookup_mismatch_total") != 0 {
		t.Errorf("misses %v lookups %v", h.metric("misses_total"), h.metric("lookups_total"))
	}
}

func TestPeriodicSync(t *testing.T) {
	f := newFake("192.0.2.1")
	register(t, lister{f})
	h := start(t, "  sync_interval: 10m\n")
	h.one("192.0.2.1")
	f.set(func() { f.data[tkey{ip("192.0.2.2")}] = tout{Site: "added"} })
	h.clock.Advance(8 * time.Minute)
	time.Sleep(250 * time.Millisecond)
	if n := f.lists.Load(); n != 1 {
		t.Fatalf("lists = %d before the interval (less 10 %% jitter)", n)
	}
	// The next run is scheduled from the end of the previous one, which may be
	// after the advance above: keep time moving.
	eventually(t, "the second sync", func() bool {
		h.clock.Advance(time.Minute)
		return h.one("192.0.2.2")["t_src_site"] == "added"
	})
}

func TestTruncationGuard(t *testing.T) {
	all := hosts(100)
	f := newFake(all...)
	register(t, lister{f})
	h := start(t, "  list_timeout: 3s\n")
	h.one(all[0])

	full := map[tkey]tout{}
	for k, v := range f.data {
		full[k] = v
	}
	keep := func(n int) {
		f.data = map[tkey]tout{}
		for _, a := range all[:n] {
			f.data[tkey{ip(a)}] = full[tkey{ip(a)}]
		}
	}
	check := func(what string, change func(), want string) {
		t.Helper()
		f.set(func() { keep(len(all)); f.err, f.partial, f.delay = nil, 0, 0; change() })
		before := h.metric("sync_rejected_total")
		if got := sdk.SyncNow(h.rt, "t"); got != want {
			t.Fatalf("%s: sync %s, want %s", what, got, want)
		}
		if h.metric("sync_rejected_total") != before+1 {
			t.Errorf("%s: not counted in sync_rejected_total", what)
		}
		h.expect(h.one(all[99]), "site-"+all[99]) // the old table stays
	}
	check("empty list", func() { keep(0) }, "rejected")
	check("11 % deleted", func() { keep(89) }, "rejected")
	check("same size, 11 keys replaced", func() {
		keep(89)
		for i := range 11 {
			f.data[tkey{ip(fmt.Sprintf("172.16.0.%d", i+1))}] = tout{}
		}
	}, "rejected")
	check("list error", func() { f.err = errors.New("500") }, "failed")
	check("error mid-list", func() { f.partial = 50 }, "failed")
	check("list timeout", func() { f.delay = time.Hour }, "failed")
	check("panic in List", func() { f.panics = true }, "failed")
	f.set(func() { f.panics = false })
	if !h.log.Contains("boom in the source") {
		t.Error("panic not logged")
	}

	f.set(func() { keep(90); f.err, f.partial, f.delay = nil, 0, 0 }) // exactly 10 % is allowed
	if got := sdk.SyncNow(h.rt, "t"); got != "accepted" {
		t.Fatalf("10 %% deletion: %s", got)
	}
	h.expect(h.one(all[99]), "", "t")
}

// A list that returns nil although its context ended is not complete.
type ignoresCancel struct{ f *fake }

func (s ignoresCancel) List(ctx context.Context, emit func(tkey, tout)) error {
	emit(tkey{ip("192.0.2.1")}, tout{Site: "partial"})
	<-ctx.Done()
	return nil
}

func TestListCutShortByContextNotApplied(t *testing.T) {
	register(t, ignoresCancel{})
	h := start(t, "  list_timeout: 50ms\n  preload_wait: 1ms\n")
	h.logged("sync failed")
	h.expect(h.one("192.0.2.1"), "", "t:unavailable")
}

func TestIncompleteTableThenRecovers(t *testing.T) {
	f := newFake("192.0.2.1")
	f.err = errors.New("503")
	register(t, listedSource(f))
	h := start(t, "  preload_wait: 100ms\n")
	h.logged("sync failed")
	h.expect(h.one("192.0.2.1"), "", "t:unavailable")
	h.expect(h.one("198.51.100.1"), "", "t:unavailable") // never "t": we do not know
	if h.metric("unavailable_total", "incomplete") != 2 || f.lookups.Load() != 0 {
		t.Errorf("incomplete %v lookups %d", h.metric("unavailable_total", "incomplete"), f.lookups.Load())
	}
	f.set(func() { f.err = nil })
	eventually(t, "the retried list", func() bool {
		h.clock.Advance(time.Minute) // past the retry backoff
		return h.one("192.0.2.1")["t_src_site"] == "site-192.0.2.1"
	})
	h.expect(h.one("198.51.100.1"), "", "t")
}

// The gauge an alert compares data_age_seconds with: there from the start, also
// before any list succeeded, and only for listed enrichers.
func TestSyncIntervalGauge(t *testing.T) {
	for _, c := range []struct {
		name, settings string
		source         func(*fake) any
		want           float64
	}{
		{"listed", "  sync_interval: 7m\n", func(f *fake) any { return lister{f} }, 7 * 60},
		{"listed, default", "", func(f *fake) any { return lister{f} }, 10 * 60},
		{"listed with lookups", "  sync_interval: 1h\n", listedSource, 60 * 60},
		{"lookup only", "", func(f *fake) any { return looker{f} }, 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newFake()
			f.err = errors.New("down")
			register(t, c.source(f))
			h := start(t, c.settings)
			if got := h.metric("sync_interval_seconds"); got != c.want {
				t.Errorf("sync_interval_seconds = %v, want %v", got, c.want)
			}
		})
	}
}

func TestListedStale(t *testing.T) {
	f := newFake("192.0.2.1")
	register(t, lister{f})
	h := start(t, "  sync_interval: 10m\n")
	h.one("192.0.2.1")
	f.set(func() { f.err = errors.New("down") })
	h.clock.Advance(19 * time.Minute)
	h.expect(h.one("192.0.2.1"), "site-192.0.2.1")
	h.clock.Advance(2 * time.Minute) // beyond 2 x sync_interval
	h.expect(h.one("192.0.2.1"), "site-192.0.2.1", "t:stale")
	h.expect(h.one("198.51.100.1"), "", "t", "t:stale")
	sdk.Observe(h.rt)
	if h.metric("data_age_seconds") != 21*60 {
		t.Errorf("age %v", h.metric("data_age_seconds"))
	}
}

func TestLookupUnlisted(t *testing.T) {
	f := newFake("192.0.2.1")
	register(t, listedSource(f))
	h := start(t, quiet+"  lookup_unlisted: true\n")
	h.expect(h.one("192.0.2.1"), "site-192.0.2.1")
	eventually(t, "the agreement sample", func() bool { return f.lookups.Load() == 1 })
	f.set(func() { f.data[tkey{ip("192.0.2.2")}] = tout{Site: "new"} })
	h.expect(h.one("192.0.2.2"), "new")
	h.expect(h.one("192.0.2.3"), "", "t")
	h.expect(h.one("192.0.2.3"), "", "t")
	if n := f.lookups.Load(); n != 3 {
		t.Fatalf("lookups %d, want 3", n)
	}
}

// Lookup answers differently from List.
type disagrees struct{ lister }

func (disagrees) Lookup(context.Context, tkey) (tout, error) { return tout{Site: "other"}, nil }

func TestListLookupMismatchCounted(t *testing.T) {
	f := newFake("192.0.2.1")
	register(t, disagrees{lister{f}})
	h := start(t, "")
	h.expect(h.one("192.0.2.1"), "site-192.0.2.1")
	eventually(t, "the mismatch", func() bool { return h.metric("list_lookup_mismatch_total") == 1 })
}

type dupKey struct {
	Name string `sanzu:"name,norm=shorthost"`
}

type dupOut struct {
	ID string `sanzu:"id"`
}

type dupSource struct{}

func (dupSource) List(_ context.Context, emit func(dupKey, dupOut)) error {
	emit(dupKey{"SW1.a.example"}, dupOut{"1"})
	emit(dupKey{"sw1.b.example"}, dupOut{"2"}) // collides after normalization
	emit(dupKey{"sw2.a.example"}, dupOut{"3"})
	emit(dupKey{"SW2"}, dupOut{"3"}) // the same value twice is ambiguous too
	emit(dupKey{"sw3"}, dupOut{"5"})
	emit(dupKey{""}, dupOut{"4"}) // no row can match it
	return nil
}

func TestListedDuplicateKeysAreAmbiguous(t *testing.T) {
	registerDef(t, sdk.Def[struct{}, dupKey, dupOut]{
		Name: "t", Bindings: []sdk.Binding{{Prefix: "t_", Key: map[string]string{"name": "exporter_name"}}},
		New: func(struct{}) (any, error) { return dupSource{}, nil },
	})
	h := start(t, "")
	a, b := sdktest.Row("exporter_name", "sw1"), sdktest.Row("exporter_name", "Sw2.other")
	c := sdktest.Row("exporter_name", "SW3.x")
	h.process(a, b, c)
	for _, r := range []sdk.Row{a, b} {
		if r["t_id"] != "" || strings.Join(sdktest.Flags(r), " ") != "t:unavailable" {
			t.Errorf("ambiguous: id %v flags %v", r["t_id"], sdktest.Flags(r))
		}
	}
	if c["t_id"] != "5" || len(sdktest.Flags(c)) != 0 {
		t.Errorf("c: id %v flags %v", c["t_id"], sdktest.Flags(c))
	}
	sdk.Observe(h.rt)
	if h.metric("entries") != 3 || h.metric("unavailable_total", "ambiguous") != 2 {
		t.Errorf("entries %v", h.metric("entries"))
	}
}

type prefixes struct{}

func (prefixes) ListPrefixes(_ context.Context, emit func(netip.Prefix, dupOut)) error {
	for p, v := range map[string]string{
		"10.0.0.0/8": "eight", "10.1.0.0/16": "sixteen", "10.1.2.3/32": "host",
		"2001:db8::/32": "v6", "2001:db8:1::/48": "v6-48", "::ffff:192.0.2.0/120": "mapped",
		"10.9.9.9/24": "unmasked",
	} {
		emit(netip.MustParsePrefix(p), dupOut{v})
	}
	emit(netip.MustParsePrefix("172.16.0.0/12"), dupOut{"x"})
	emit(netip.MustParsePrefix("172.16.0.0/12"), dupOut{"y"})
	return nil
}

func TestPrefixLongestMatch(t *testing.T) {
	registerDef(t, sdk.Def[struct{}, tkey, dupOut]{
		Name: "t", Bindings: []sdk.Binding{{Prefix: "t_", Key: map[string]string{"host": "src_addr"}}},
		New: func(struct{}) (any, error) { return prefixes{}, nil },
	})
	snap := t.TempDir()
	for pass, extra := range []string{"", "  preload_wait: 5s\n"} {
		h := start(t, "  snapshot_dir: "+snap+"\n"+extra)
		for src, want := range map[string]string{
			"::ffff:10.2.0.1": "eight", "10.1.9.9": "sixteen", "10.1.2.3": "host", "10.1.2.4": "sixteen",
			"2001:db8:2::1": "v6", "2001:0db8:0001:0000:0000:0000:0000:0001": "v6-48",
			"::ffff:192.0.2.200": "mapped", "10.9.9.200": "unmasked",
		} {
			r := sdktest.Row("src_addr", src)
			h.process(r)
			if r["t_id"] != want || len(sdktest.Flags(r)) != 0 {
				t.Errorf("pass %d %s: %v %v, want %s", pass, src, r["t_id"], sdktest.Flags(r), want)
			}
		}
		miss, amb := sdktest.Row("src_addr", "198.51.100.1"), sdktest.Row("src_addr", "172.16.5.5")
		h.process(miss, amb)
		if strings.Join(sdktest.Flags(miss), " ") != "t" || strings.Join(sdktest.Flags(amb), " ") != "t:unavailable" {
			t.Errorf("pass %d: miss %v ambiguous %v", pass, sdktest.Flags(miss), sdktest.Flags(amb))
		}
	}
}

func TestSnapshotWarmStart(t *testing.T) {
	snap := t.TempDir()
	f := newFake("192.0.2.1", "192.0.2.2")
	register(t, lister{f})
	cfg := "  snapshot_dir: " + snap + "\n  sync_interval: 10m\n"
	h := start(t, cfg)
	h.one("192.0.2.1")
	eventually(t, "the snapshot", func() bool { _, err := os.Stat(filepath.Join(snap, "t.snap")); return err == nil })
	h.rt.Close(context.Background())

	// Restart with the source down: the snapshot serves, and says how old it is.
	f.set(func() { f.err = errors.New("down") })
	h2 := start(t, cfg+"  preload_wait: 1h\n")
	at := time.Now()
	r := h2.one("192.0.2.2")
	if time.Since(at) > 30*time.Second {
		t.Fatal("waited for the list although a snapshot was loaded")
	}
	h2.expect(r, "site-192.0.2.2")
	if r["t_src_speed"] != uint64(10) || fmt.Sprint(r["t_src_tags"]) != "[a b]" {
		t.Errorf("types lost: %#v %#v", r["t_src_speed"], r["t_src_tags"])
	}
	h2.expect(h2.one("198.51.100.1"), "", "t")
	h2.clock.Advance(21 * time.Minute) // entries keep their fetched-at
	h2.expect(h2.one("192.0.2.1"), "site-192.0.2.1", "t:stale")

	// The truncation guard also protects a snapshot-loaded table.
	f.set(func() { f.err, f.data = nil, map[tkey]tout{} })
	if got := sdk.SyncNow(h2.rt, "t"); got != "rejected" {
		t.Fatalf("empty list over a snapshot table: %s", got)
	}
}

func TestSnapshotIgnoredWhenSchemaOrConfigDiffers(t *testing.T) {
	snap := t.TempDir()
	f := newFake("192.0.2.1")
	register(t, lister{f})
	h := start(t, "  snapshot_dir: "+snap+"\n")
	h.one("192.0.2.1")
	eventually(t, "the snapshot", func() bool { _, err := os.Stat(filepath.Join(snap, "t.snap")); return err == nil })
	h.rt.Close(context.Background())
	good, err := os.ReadFile(filepath.Join(snap, "t.snap"))
	if err != nil {
		t.Fatal(err)
	}
	f.set(func() { f.err = errors.New("down") })

	ignored := func(what, extra, why string) {
		t.Helper()
		h := start(t, "  snapshot_dir: "+snap+"\n  preload_wait: 50ms\n"+extra)
		eventually(t, what+": log line "+why, func() bool { return h.log.Contains(why) })
		h.expect(h.one("192.0.2.1"), "", "t:unavailable")
		h.rt.Close(context.Background())
	}
	ignored("other config", "  config: {url: http://elsewhere}\n", "changed since it was written")
	os.WriteFile(filepath.Join(snap, "t.snap"), good[:len(good)-12], 0o600)
	ignored("truncated file", "", "snapshot ignored")
	os.WriteFile(filepath.Join(snap, "t.snap"), good, 0o600)
	ignored("over max_bytes", "  max_bytes: 10\n", "max_bytes")

	// Another Out type under the same name.
	sdk.Unregister("t")
	registerDef(t, sdk.Def[tcfg, tkey, dupOut]{Name: "t", Bindings: testBindings[:1],
		New: func(tcfg) (any, error) { return prefixlessLister{}, nil }})
	h3 := start(t, "  snapshot_dir: "+snap+"\n  preload_wait: 50ms\n")
	h3.logged("changed since it was written") // the schema hash differs
	h3.one("192.0.2.1")
}

type prefixlessLister struct{}

func (prefixlessLister) List(context.Context, func(tkey, dupOut)) error { return errors.New("down") }

func TestMaxBytesRejectsList(t *testing.T) {
	f := newFake(hosts(10)...)
	register(t, lister{f})
	h := start(t, "  max_bytes: 20KiB\n")
	h.one("10.0.0.1")
	f.set(func() {
		for _, a := range hosts(1000) {
			f.data[tkey{ip(a)}] = tout{Site: "big"}
		}
	})
	if got := sdk.SyncNow(h.rt, "t"); got != "rejected" {
		t.Fatalf("over budget: %s", got)
	}
	h.expect(h.one("10.0.0.1"), "site-10.0.0.1")
	h.expect(h.one("10.0.2.1"), "", "t")
	if h.metric("sync_rejected_total") != 1 || !h.log.Contains("max_bytes") {
		t.Error("not counted or explained")
	}

	// A first list over budget leaves the table incomplete, not partial.
	h2 := start(t, "  max_bytes: 20KiB\n  preload_wait: 100ms\n")
	h2.logged("max_bytes")
	h2.expect(h2.one("10.0.0.1"), "", "t:unavailable")
}

// An unwritable value makes that key unavailable, not "not found".
type nanOut struct {
	V float64 `sanzu:"v"`
}

type nanSource struct{}

func (nanSource) List(_ context.Context, emit func(tkey, nanOut)) error {
	var zero float64
	emit(tkey{ip("192.0.2.1")}, nanOut{zero / zero})
	emit(tkey{ip("192.0.2.2")}, nanOut{1.5})
	return nil
}

func TestUnwritableValue(t *testing.T) {
	registerDef(t, sdk.Def[struct{}, tkey, nanOut]{Name: "t", Bindings: testBindings[:1],
		New: func(struct{}) (any, error) { return nanSource{}, nil }})
	h := start(t, "")
	r := h.one("192.0.2.1")
	if r["t_src_v"] != float64(0) || strings.Join(sdktest.Flags(r), " ") != "t:unavailable" {
		t.Errorf("%v %v", r["t_src_v"], sdktest.Flags(r))
	}
	if r := h.one("192.0.2.2"); r["t_src_v"] != 1.5 {
		t.Errorf("%v", r["t_src_v"])
	}
}
