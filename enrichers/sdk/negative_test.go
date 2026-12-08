package sdk_test

// "Not found" and "ambiguous" are answers too: they are refreshed ahead of
// expiry and served while they are refetched, like found values. And the wait
// allowance is charged for what batches actually waited, not reserved up front.

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metajar/sanzu/enrichers/sdk"
	"github.com/metajar/sanzu/enrichers/sdk/sdktest"
)

// flows sends n single-flow batches at once.
func flows(h *harness, n int, src string) []sdk.Row {
	rows := make([]sdk.Row, n)
	var wg sync.WaitGroup
	for i := range rows {
		rows[i] = sdktest.Row("src_addr", src, "dst_addr", "::")
		wg.Add(1)
		go func() {
			defer wg.Done()
			h.process(rows[i])
		}()
	}
	wg.Wait()
	return rows
}

// negative starts an enricher whose source answers err (nil: not found) and has
// that answer cached.
func negative(t *testing.T, err error, settings, flag string) (*fake, *harness) {
	t.Helper()
	f := newFake()
	f.err = err
	register(t, looker{f})
	h := start(t, "  negative_ttl: 1m\n"+settings)
	eventually(t, "the cached answer", func() bool {
		r := h.one("192.0.2.9")
		return h.metric("cache_hits_total") > 0 && len(sdktest.Flags(r)) == 1 && sdktest.Flags(r)[0] == flag
	})
	return f, h
}

func TestExpiredNegativeServedWhileRefetching(t *testing.T) {
	for name, c := range map[string]struct {
		err  error
		flag string
	}{"not found": {nil, "t"}, "ambiguous": {sdk.ErrAmbiguous, "t:unavailable"}} {
		t.Run(name, func(t *testing.T) {
			f, h := negative(t, c.err, "  wait_allowance: 1ns\n  source_rps: 100000\n", c.flag)
			gate := make(chan struct{})
			f.set(func() { f.gate = gate })
			h.clock.Advance(2 * time.Minute)
			allowance, budget := h.metric("unavailable_total", "allowance"), h.metric("unavailable_total", "budget")
			for _, r := range flows(h, 100, "192.0.2.9") {
				h.expect(r, "", c.flag)
			}
			if a, b := h.metric("unavailable_total", "allowance")-allowance, h.metric("unavailable_total", "budget")-budget; a != 0 || b != 0 {
				t.Errorf("flows flagged for not waiting: allowance %v budget %v", a, b)
			}
			close(gate)
			settle()
			if n := f.lookups.Load(); n != 2 {
				t.Errorf("source calls = %d, want 1 and 1 refetch", n)
			}
		})
	}
}

func TestNegativeRefreshAhead(t *testing.T) {
	f, h := negative(t, nil, quiet, "t")
	h.clock.Advance(47 * time.Second)
	h.one("192.0.2.9")
	settle()
	if n := f.lookups.Load(); n != 1 {
		t.Fatalf("calls before 80 %% of negative_ttl = %d, want 1", n)
	}
	gate := make(chan struct{})
	f.set(func() { f.gate = gate; f.data[tkey{ip("192.0.2.9")}] = tout{Site: "new"} })
	h.clock.Advance(2 * time.Second)
	for range 100 {
		h.expect(h.one("192.0.2.9"), "", "t") // not waiting for the gate
	}
	eventually(t, "the refresh", func() bool { return f.lookups.Load() == 2 })
	close(gate)
	eventually(t, "the new value", func() bool { return h.one("192.0.2.9")["t_src_site"] == "new" })
	if n := f.lookups.Load(); n != 2 {
		t.Errorf("calls = %d, want exactly one refresh", n)
	}
}

// A refetch that fails keeps the old answer, as for found values.
func TestNegativeKeptWhenRefetchFails(t *testing.T) {
	f, h := negative(t, nil, quiet+"  ttl: 10m\n  breaker_failures: 2\n", "t")
	f.set(func() { f.err = errors.New("500") })
	h.clock.Advance(2 * time.Minute)
	h.expect(h.one("192.0.2.9"), "", "t")
	h.expect(h.one("192.0.2.9"), "", "t") // held: no second call
	if n := f.lookups.Load(); n != 2 {
		t.Fatalf("calls = %d, want 2", n)
	}
	h.clock.Advance(10 * time.Second)
	h.expect(h.one("192.0.2.9"), "", "t") // second failure opens the breaker
	h.expect(h.one("192.0.2.9"), "", "t")
	h.clock.Advance(10 * time.Minute) // older than stale_after (ttl)
	h.expect(h.one("192.0.2.9"), "", "t", "t:stale")
}

// Batches waiting for one fetch must not shut each other out: nothing is
// reserved before the wait.
func TestConcurrentWaitsShareTheAllowance(t *testing.T) {
	f := newFake("192.0.2.1")
	gate := make(chan struct{})
	f.gate = gate
	register(t, looker{f})
	h := start(t, "  wait_budget: 10s\n  wait_allowance: 20s\n  source_rps: 100000\n")
	const n = 50
	var asked atomic.Int64
	sdk.BeforeFetch(h.rt, "t", func() { asked.Add(1) })
	done := make(chan []sdk.Row)
	go func() { done <- flows(h, n, "192.0.2.1") }()
	eventually(t, "every batch to ask", func() bool { return asked.Load() == n })
	time.Sleep(200 * time.Millisecond) // let them reach the wait
	close(gate)
	for _, r := range <-done {
		h.expect(r, "site-192.0.2.1")
	}
	if got := h.metric("unavailable_total", "allowance"); got != 0 {
		t.Errorf("%v of %d flows found the allowance spent while one fast fetch was in flight", got, n)
	}
}

// A source that does not answer spends the allowance, after which nothing waits.
func TestConcurrentWaitsStillSpendTheAllowance(t *testing.T) {
	f := newFake()
	gate := make(chan struct{})
	defer close(gate)
	f.gate = gate
	register(t, looker{f})
	h := start(t, "  wait_budget: 500ms\n  wait_allowance: 500ms\n  source_rps: 100000\n")
	flows(h, 50, "192.0.2.1")
	at := time.Now()
	for range 5 {
		h.expect(h.one("192.0.2.2"), "", "t:unavailable")
	}
	if d := time.Since(at); d > 2*time.Second { // five full budgets would be 2.5s
		t.Errorf("waited %s after the allowance was spent", d)
	}
}

// The allowance is thread time: four batches waiting side by side on a slow
// source are charged four times the wall time.
func TestAllowanceChargesEveryWaiter(t *testing.T) {
	f := newFake()
	gate := make(chan struct{})
	defer close(gate)
	f.gate = gate
	register(t, looker{f})
	const budget, allowance, waiters = 300 * time.Millisecond, time.Second, 4
	h := start(t, "  wait_budget: 300ms\n  wait_allowance: 1s\n  source_rps: 100000\n")
	at := time.Now()
	flows(h, waiters, "192.0.2.1")
	wall := time.Since(at)
	if spent := allowance - sdk.AllowanceLeft(h.rt, "t"); spent < waiters*budget || spent > waiters*wall {
		t.Errorf("charged %s for %d batches that waited %s each (wall %s)", spent, waiters, budget, wall)
	}
	h.one("192.0.2.2") // 4 x 300ms is more than the 1s allowance
	if got := h.metric("unavailable_total", "allowance"); got != 1 {
		t.Errorf("flows without a wait = %v, want 1", got)
	}
	// What was overdrawn is paid back by time, however long the enricher is idle.
	h.clock.Advance(time.Hour)
	h.one("192.0.2.3")
	if got := h.metric("unavailable_total", "allowance"); got != 1 {
		t.Errorf("flows without a wait an hour later = %v, want still 1", got)
	}
}
