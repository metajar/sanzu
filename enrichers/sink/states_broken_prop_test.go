package sink

import (
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestStatesBrokenVariantsFail: the random states sweep itself (no targeted scenario) must catch each safeguard
// of the generation design that is removed on purpose. The log line gives the seeds it took to the first catch.
func TestStatesBrokenVariantsFail(t *testing.T) {
	variants := []struct {
		name        string
		v           Variant
		countFailed bool
		pending     string // not separated from the baseline yet: why
	}{
		{"baseline (nothing removed)", Variant{}, false, ""},
		{"R1 no usable_from wait", Variant{NoUsableWait: true}, false, ""},
		{"R4 no high-water mark", Variant{NoHighWater: true}, false, ""},
		{"R1 heal of older generations", Variant{HealOldGen: true}, false, "needs the operator's rollup rebuild from raw (runbook step 5) in the sweep"},
		{"R2 a silent shard holds nothing", Variant{SilentIsEmpty: true}, false, ""},
		{"R3 smallest unused index", Variant{SmallestUnused: true}, false, "caught as an index reuse the log showed (R4 line) once check() fails those: after the sink fixes are merged"},
		{"R4 without the QueryFinish filter", Variant{}, true, ""},
	}
	for _, bv := range variants {
		t.Run(bv.name, func(t *testing.T) {
			t.Parallel()
			var next, ran, caught atomic.Int64
			var first atomic.Int64 // lowest seed that failed
			var mu sync.Mutex
			var kind string
			kinds := map[string]int{}
			start := time.Now()
			var wg sync.WaitGroup
			for w := 0; w < 3; w++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for next.Load() < 250 && time.Since(start) < 2*time.Minute {
						seed := next.Add(1)
						var rc reach
						v := runStatesWith(t, seed, &rc, bv.v, bv.countFailed)
						ran.Add(1)
						if len(v) > 0 {
							k := v[0]
							if i := strings.IndexAny(k, " :"); i > 0 {
								k = k[:i]
							}
							mu.Lock()
							kinds[k]++
							mu.Unlock()
							if caught.Add(1) == 1 {
								mu.Lock()
								kind = v[0]
								mu.Unlock()
							}
							if f := first.Load(); f == 0 || seed < f {
								first.Store(seed)
							}
						}
					}
				}()
			}
			wg.Wait()
			if len(kind) > 120 {
				kind = kind[:120]
			}
			t.Logf("%q: %d of %d seeds violate %v; first catch at seed %d; %s: %s", bv.name, caught.Load(), ran.Load(), kinds, first.Load(), time.Since(start).Round(time.Second), kind)
			if bv.name[0] != 'b' && caught.Load() == 0 && bv.pending == "" {
				t.Fatalf("broken variant %q passed %d states seeds: the sweep cannot see this safeguard", bv.name, ran.Load())
			}
		})
	}
}
