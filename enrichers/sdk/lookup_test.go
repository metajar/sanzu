package sdk_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/metajar/sanzu/enrichers/sdk"
	"github.com/metajar/sanzu/enrichers/sdk/sdktest"
)

func TestTTLExpiry(t *testing.T) {
	f := newFake("192.0.2.1")
	register(t, looker{f})
	h := start(t, quiet+"  ttl: 10m\n")

	h.expect(h.one("::ffff:192.0.2.1"), "site-192.0.2.1")
	h.clock.Advance(7 * time.Minute) // before refresh-ahead
	f.set(func() { f.data[tkey{ip("192.0.2.1")}] = tout{Site: "moved"} })
	h.expect(h.one("192.0.2.1"), "site-192.0.2.1")
	if n := f.lookups.Load(); n != 1 {
		t.Fatalf("calls within TTL = %d, want 1", n)
	}
	h.clock.Advance(3 * time.Minute) // expired: must fetch, not serve the old value
	h.expect(h.one("192.0.2.1"), "moved")
	if n := f.lookups.Load(); n != 2 {
		t.Fatalf("calls = %d, want 2", n)
	}
	if h.metric("cache_hits_total") != 1 || h.metric("source_requests_total") != 2 || h.metric("lookups_total") != 3 {
		t.Errorf("hits %v requests %v lookups %v", h.metric("cache_hits_total"), h.metric("source_requests_total"), h.metric("lookups_total"))
	}
}

func TestNegativeTTL(t *testing.T) {
	f := newFake()
	register(t, looker{f})
	h := start(t, quiet+"  negative_ttl: 1m\n")

	h.expect(h.one("192.0.2.9"), "", "t")
	h.clock.Advance(47 * time.Second) // before refresh-ahead at 80 %
	h.expect(h.one("192.0.2.9"), "", "t")
	if n := f.lookups.Load(); n != 1 {
		t.Fatalf("calls within negative TTL = %d, want 1", n)
	}
	f.set(func() { f.data[tkey{ip("192.0.2.9")}] = tout{Site: "new"} })
	h.clock.Advance(14 * time.Second)
	h.expect(h.one("192.0.2.9"), "new")
}

func TestRefreshAheadSingleCall(t *testing.T) {
	f := newFake("192.0.2.1")
	register(t, looker{f})
	h := start(t, quiet+"  ttl: 10m\n")
	h.one("192.0.2.1")

	gate := make(chan struct{})
	f.set(func() { f.gate = gate; f.data[tkey{ip("192.0.2.1")}] = tout{Site: "fresh"} })
	h.clock.Advance(8*time.Minute + time.Second) // past 80 % of TTL
	start := time.Now()
	for range 200 {
		h.expect(h.one("192.0.2.1"), "site-192.0.2.1") // served at once while refreshing
	}
	if d := time.Since(start); d > 20*time.Second {
		t.Fatalf("refresh-ahead made flows wait: %s", d)
	}
	eventually(t, "the refresh call", func() bool { return f.lookups.Load() == 2 })
	settle()
	if n := f.lookups.Load(); n != 2 {
		t.Fatalf("calls = %d, want exactly one refresh", n)
	}
	close(gate)
	eventually(t, "the refreshed value", func() bool { return h.one("192.0.2.1")["t_src_site"] == "fresh" })
}

func TestStampedeOneCall(t *testing.T) {
	f := newFake("192.0.2.1")
	f.delay = 100 * time.Millisecond
	register(t, looker{f})
	h := start(t, quiet)

	var wg sync.WaitGroup
	rows := make([]sdk.Row, 100)
	for i := range rows {
		rows[i] = sdktest.Row("src_addr", "192.0.2.1", "dst_addr", "192.0.2.1")
		wg.Add(1)
		go func() {
			defer wg.Done()
			h.process(rows[i])
		}()
	}
	wg.Wait()
	if n := f.lookups.Load(); n != 1 {
		t.Fatalf("100 concurrent flows made %d source calls, want 1", n)
	}
	for _, r := range rows {
		h.expect(r, "site-192.0.2.1")
	}
}

func TestSourceDownBreaker(t *testing.T) {
	f := newFake("192.0.2.1")
	f.err = errors.New("connection refused")
	register(t, looker{f})
	h := start(t, quiet+"  breaker_failures: 5\n  breaker_cooldown: 30s\n")

	key := func(i int) string { return fmt.Sprintf("198.51.100.%d", i) }
	for i := range 5 {
		h.expect(h.one(key(i)), "", "t:unavailable")
	}
	if n := f.lookups.Load(); n != 5 {
		t.Fatalf("calls = %d, want 5", n)
	}
	for i := range 50 { // open: no calls, flagged at once
		h.expect(h.one(key(10+i)), "", "t:unavailable")
	}
	h.expect(h.one(key(0)), "", "t:unavailable")
	settle()
	if n := f.lookups.Load(); n != 5 {
		t.Fatalf("calls while the breaker is open = %d, want 0 more", n-5)
	}
	sdk.Observe(h.rt)
	if h.metric("unavailable_total", "breaker") != 51 || h.metric("breaker_open") != 1 || h.metric("errors_total") != 5 {
		t.Errorf("breaker %v open %v errors %v", h.metric("unavailable_total", "breaker"), h.metric("breaker_open"), h.metric("errors_total"))
	}

	// A failed probe doubles the cooldown.
	h.clock.Advance(31 * time.Second)
	h.expect(h.one(key(70)), "", "t:unavailable")
	h.clock.Advance(31 * time.Second)
	h.expect(h.one(key(71)), "", "t:unavailable")
	settle()
	if n := f.lookups.Load(); n != 6 {
		t.Fatalf("calls = %d, want 6 (one probe, then still open for 60s)", n)
	}

	// A successful probe closes it.
	f.set(func() { f.err = nil })
	h.clock.Advance(30 * time.Second)
	h.expect(h.one("192.0.2.1"), "site-192.0.2.1")
	sdk.Observe(h.rt)
	if h.metric("breaker_open") != 0 {
		t.Error("breaker still open after a successful probe")
	}
	h.expect(h.one(key(1)), "", "t") // errors were not cached as not-found
}

func TestErrorsNeverCachedAsNotFound(t *testing.T) {
	f := newFake("192.0.2.1")
	f.err = errors.New("403 forbidden")
	register(t, looker{f})
	h := start(t, quiet+"  breaker_failures: 100\n")

	h.expect(h.one("192.0.2.1"), "", "t:unavailable")
	h.expect(h.one("192.0.2.1"), "", "t:unavailable")
	if n := f.lookups.Load(); n != 1 {
		t.Fatalf("calls = %d: a failing key must be held briefly, not retried by every flow", n)
	}
	f.set(func() { f.err = nil })
	h.clock.Advance(6 * time.Second)
	h.expect(h.one("192.0.2.1"), "site-192.0.2.1")
}

func TestAmbiguousIsUnavailable(t *testing.T) {
	f := newFake()
	f.err = sdk.ErrAmbiguous
	register(t, looker{f})
	h := start(t, quiet+"  breaker_failures: 1\n")
	h.expect(h.one("192.0.2.1"), "", "t:unavailable")
	h.expect(h.one("192.0.2.2"), "", "t:unavailable") // an ambiguity never opens the breaker
	if f.lookups.Load() != 2 || h.metric("unavailable_total", "ambiguous") != 2 {
		t.Errorf("calls %d, ambiguous %v", f.lookups.Load(), h.metric("unavailable_total", "ambiguous"))
	}
}

func TestStaleOnError(t *testing.T) {
	f := newFake("192.0.2.1")
	register(t, looker{f})
	h := start(t, quiet+"  ttl: 10m\n  stale_after: 30m\n")
	h.expect(h.one("192.0.2.1"), "site-192.0.2.1")

	f.set(func() { f.err = errors.New("502") })
	h.clock.Advance(11 * time.Minute) // expired, not yet stale
	h.expect(h.one("192.0.2.1"), "site-192.0.2.1")
	h.clock.Advance(20 * time.Minute) // older than stale_after
	h.expect(h.one("192.0.2.1"), "site-192.0.2.1", "t:stale")
	sdk.Observe(h.rt)
	if h.metric("stale_total") != 1 || h.metric("data_age_seconds") != 31*60 {
		t.Errorf("stale %v age %v", h.metric("stale_total"), h.metric("data_age_seconds"))
	}
	f.set(func() { f.err = nil })
	h.clock.Advance(time.Minute)
	h.expect(h.one("192.0.2.1"), "site-192.0.2.1")
}

func TestSlowSourceWaitBudgetAndAllowance(t *testing.T) {
	f := newFake("192.0.2.1", "192.0.2.2", "192.0.2.3", "192.0.2.4")
	gate := make(chan struct{})
	f.gate = gate
	register(t, looker{f})
	h := start(t, "  wait_budget: 500ms\n  wait_allowance: 1250ms\n  source_rps: 100000\n")

	timed := func(src string) (sdk.Row, time.Duration) {
		at := time.Now()
		r := h.one(src)
		return r, time.Since(at)
	}
	for _, src := range []string{"192.0.2.1", "192.0.2.2"} { // 1000 of 1250 ms
		r, d := timed(src)
		h.expect(r, "", "t:unavailable")
		if d < 500*time.Millisecond || d > 10*time.Second {
			t.Fatalf("waited %s, want about the 500ms budget", d)
		}
	}
	timed("192.0.2.3") // some is left: a full budget, overdrawing
	r, d := timed("192.0.2.4")
	h.expect(r, "", "t:unavailable")
	if d > 400*time.Millisecond {
		t.Fatalf("allowance spent but the flow still waited %s", d)
	}
	if h.metric("unavailable_total", "budget") != 3 || h.metric("unavailable_total", "allowance") != 1 {
		t.Errorf("budget %v allowance %v", h.metric("unavailable_total", "budget"), h.metric("unavailable_total", "allowance"))
	}
	// The fetches continue in the background and fill the table.
	close(gate)
	eventually(t, "all four fetched", func() bool { return f.lookups.Load() == 4 })
	for _, src := range []string{"192.0.2.1", "192.0.2.4"} {
		eventually(t, "background fill", func() bool { return h.one(src)["t_src_site"] == "site-"+src })
	}
	if n := f.lookups.Load(); n != 4 {
		t.Fatalf("calls = %d, want one per key", n)
	}
}

// A batch of cold keys shares one wait, so each flow waits at most the budget.
func TestBatchSharesOneWait(t *testing.T) {
	f := newFake()
	f.delay = time.Hour
	register(t, looker{f})
	h := start(t, "  wait_budget: 200ms\n  wait_allowance: 1h\n")
	rows := make([]sdk.Row, 100)
	for i := range rows {
		rows[i] = sdktest.Row("src_addr", fmt.Sprintf("198.51.100.%d", i), "dst_addr", "::")
	}
	at := time.Now()
	h.process(rows...)
	if d := time.Since(at); d > 10*time.Second {
		t.Fatalf("batch waited %s", d)
	}
}

func TestSourceRPSAndMaxInFlight(t *testing.T) {
	f := newFake()
	register(t, looker{f})
	h := start(t, "  wait_budget: 20ms\n  wait_allowance: 10s\n  source_rps: 3\n  max_in_flight: 2\n")
	rows := make([]sdk.Row, 20)
	for i := range rows {
		rows[i] = sdktest.Row("src_addr", fmt.Sprintf("198.51.100.%d", i), "dst_addr", "::")
	}
	h.process(rows...)
	eventually(t, "the burst", func() bool { return f.lookups.Load() >= 3 })
	settle()
	if n := f.lookups.Load(); n != 3 {
		t.Fatalf("calls with a frozen clock = %d, want the burst of 3", n)
	}
	h.clock.Advance(time.Second)
	eventually(t, "3 more", func() bool { return f.lookups.Load() == 6 })

	gate := make(chan struct{})
	defer close(gate)
	f.set(func() { f.gate = gate })
	h.clock.Advance(time.Second)
	eventually(t, "2 in flight", func() bool { return f.lookups.Load() == 8 })
	settle()
	if n := f.lookups.Load(); n != 8 {
		t.Fatalf("calls = %d, want max_in_flight 2 to hold the third", n)
	}
}

func TestCallTimeout(t *testing.T) {
	f := newFake("192.0.2.1")
	f.delay = time.Hour
	register(t, looker{f})
	h := start(t, quiet+"  timeout: 30ms\n")
	h.expect(h.one("192.0.2.1"), "", "t:unavailable")
	if !h.log.Contains("deadline exceeded") {
		t.Error("the timeout was not logged")
	}
}

func TestPanicInLookupAndRefresh(t *testing.T) {
	f := newFake("192.0.2.1")
	f.panics = true
	register(t, looker{f})
	h := start(t, quiet+"  ttl: 10m\n  breaker_failures: 100\n")

	h.expect(h.one("192.0.2.2"), "", "t:unavailable")
	if h.metric("errors_total") != 1 || !h.log.Contains("boom in the source") {
		t.Fatalf("panic not counted/logged: errors %v", h.metric("errors_total"))
	}
	f.set(func() { f.panics = false })
	h.expect(h.one("192.0.2.1"), "site-192.0.2.1")

	f.set(func() { f.panics = true })
	h.clock.Advance(9 * time.Minute) // refresh-ahead panics in the background
	h.expect(h.one("192.0.2.1"), "site-192.0.2.1")
	eventually(t, "the refresh panic", func() bool { return h.metric("errors_total") == 2 })
	h.expect(h.one("192.0.2.1"), "site-192.0.2.1")
	f.set(func() { f.panics = false; f.data[tkey{ip("192.0.2.1")}] = tout{Site: "after"} })
	h.clock.Advance(6 * time.Second)
	eventually(t, "a later refresh", func() bool { return h.one("192.0.2.1")["t_src_site"] == "after" })
}

func TestCacheEvictionByBytes(t *testing.T) {
	f := newFake()
	register(t, looker{f})
	h := start(t, quiet+"  max_bytes: 64KiB\n")
	for i := range 2000 {
		h.one(fmt.Sprintf("10.0.%d.%d", i/250, i%250+1))
	}
	sdk.Observe(h.rt)
	if b, n := h.metric("bytes"), h.metric("entries"); b > 64<<10 || n == 0 || n >= 2000 {
		t.Fatalf("bytes %v entries %v: not bounded", b, n)
	}
}

func TestMissedKeysLogged(t *testing.T) {
	f := newFake()
	register(t, looker{f})
	h := start(t, quiet)
	for range 3 {
		h.one("192.0.2.77")
	}
	h.clock.Advance(5 * time.Minute)
	sdk.Observe(h.rt)
	if !h.log.Contains("most missed keys: [{host=192.0.2.77} x3]") {
		t.Fatal(strings.Join(h.log.Lines(), "\n"))
	}
}

func TestCancelledBatchContextDoesNotBlock(t *testing.T) {
	f := newFake()
	f.delay = time.Hour
	register(t, looker{f})
	h := start(t, "  wait_budget: 1h\n  wait_allowance: 1h\n")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	r := sdktest.Row("src_addr", "192.0.2.1", "dst_addr", "::")
	at := time.Now()
	h.rt.ProcessBatch(ctx, []sdk.Row{r})
	if time.Since(at) > 30*time.Second {
		t.Fatal("ignored the batch context")
	}
	h.expect(r, "", "t:unavailable")
}
