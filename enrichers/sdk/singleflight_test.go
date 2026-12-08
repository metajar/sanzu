package sdk_test

// A flow reads the cache and only then asks for a fetch. Another fetch of the
// same key can finish in between; the late flow must use its result.

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metajar/sanzu/enrichers/sdk"
	"github.com/metajar/sanzu/enrichers/sdk/sdktest"
)

const gapSettings = quiet + "  ttl: 10m\n  negative_ttl: 1m\n"

// overtake holds one flow in the gap while meanwhile runs, then lets it finish
// and returns its row.
func overtake(h *harness, src string, meanwhile func()) sdk.Row {
	h.t.Helper()
	var first atomic.Bool
	held, release := make(chan struct{}), make(chan struct{})
	sdk.BeforeFetch(h.rt, "t", func() {
		if first.CompareAndSwap(false, true) {
			close(held)
			<-release
		}
	})
	late := sdktest.Row("src_addr", src, "dst_addr", "::")
	done := make(chan struct{})
	go func() {
		defer close(done)
		h.process(late)
	}()
	select {
	case <-held:
	case <-time.After(30 * time.Second):
		h.t.Fatal("the flow never asked for a fetch")
	}
	meanwhile()
	close(release)
	<-done
	return late
}

func TestLateFlowDoesNotRefetch(t *testing.T) {
	const src = "192.0.2.1"
	for _, c := range []struct {
		name    string
		present bool
		expire  time.Duration
		site    string
		flags   []string
	}{
		{"cold key", true, 0, "site-" + src, nil},
		{"expired value", true, 11 * time.Minute, "site-" + src, nil},
		{"expired not-found", false, 2 * time.Minute, "", []string{"t"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newFake()
			if c.present {
				f = newFake(src)
			}
			register(t, looker{f})
			h := start(t, gapSettings)
			if c.expire > 0 {
				h.one(src)
				h.clock.Advance(c.expire)
			}
			before := f.lookups.Load()
			late := overtake(h, src, func() { h.one(src) })
			if got := f.lookups.Load() - before; got != 1 {
				t.Errorf("%d source calls, want 1", got)
			}
			h.expect(late, c.site, c.flags...)
		})
	}
}

// The refresh-ahead path has the same gap: the refresher read a value that a
// flow arriving after its expiry has since replaced.
func TestLateRefreshDoesNotRefetch(t *testing.T) {
	const src = "192.0.2.1"
	f := newFake(src)
	register(t, looker{f})
	h := start(t, gapSettings)
	h.one(src)
	h.clock.Advance(9 * time.Minute) // past 80 % of the TTL
	overtake(h, src, func() {
		h.clock.Advance(2 * time.Minute)
		h.one(src)
	})
	settle()
	if got := f.lookups.Load(); got != 2 {
		t.Errorf("%d source calls, want 2", got)
	}
}

// A fetch that failed leaves the old value in place; the late flow must honour
// the hold on the key instead of calling the failing source again.
func TestLateFlowHonoursErrorHold(t *testing.T) {
	const src = "192.0.2.1"
	for name, first := range map[string]time.Duration{"expired": 11 * time.Minute, "refresh-ahead": 9 * time.Minute} {
		t.Run(name, func(t *testing.T) {
			f := newFake(src)
			register(t, looker{f})
			h := start(t, gapSettings)
			h.one(src)
			f.set(func() { f.err = errors.New("500") })
			h.clock.Advance(first)
			overtake(h, src, func() {
				h.clock.Advance(max(0, 11*time.Minute-first))
				h.one(src)
			})
			settle()
			if got := f.lookups.Load(); got != 2 {
				t.Errorf("%d source calls, want 2", got)
			}
		})
	}
}

// N expiries under concurrency make exactly N calls.
func TestOneCallPerExpiry(t *testing.T) {
	const src, expiries, flows, rows = "192.0.2.9", 200, 8, 500
	f := newFake()
	register(t, looker{f})
	h := start(t, gapSettings)
	for range expiries {
		var wg sync.WaitGroup
		for range flows {
			batch := make([]sdk.Row, rows)
			for i := range batch {
				batch[i] = sdktest.Row("src_addr", src, "dst_addr", "::")
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				h.process(batch...)
			}()
		}
		wg.Wait()
		h.clock.Advance(2 * time.Minute)
	}
	if got := f.lookups.Load(); got != expiries {
		t.Fatalf("%d source calls for %d expiries", got, expiries)
	}
}
