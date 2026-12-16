package sink

import (
	"slices"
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
		early       bool // the hour rebuild without its 60 minutes of quiet
	}{
		{"baseline (nothing removed)", Variant{}, false, false},
		{"R1 no usable_from wait", Variant{NoUsableWait: true}, false, false},
		{"R4 no high-water mark", Variant{NoHighWater: true}, false, false},
		{"R1 heal of older generations", Variant{HealOldGen: true}, false, false},
		{"R2 a silent shard holds nothing", Variant{SilentIsEmpty: true}, false, false},
		{"R3 smallest unused index", Variant{SmallestUnused: true}, false, false},
		{"age is evidence again (Keeper outage)", Variant{AgeIsEvidence: true}, false, false},
		{"a row in an uncommitted part only counts as not stored", Variant{OpenIsAbsent: true}, false, false},
		{"a hold that does not mark its partition blocked (the unseen-hold watch)", Variant{SilentHold: true}, false, false},
		{"R4 without the QueryFinish filter", Variant{}, true, false},
		{"hour rebuild without the 60 minutes of quiet", Variant{}, false, true},
	}
	for _, bv := range variants {
		t.Run(bv.name, func(t *testing.T) {
			t.Parallel()
			isBaseline := bv.name[0] == 'b'
			var next, ran, caught, excluded atomic.Int64
			var first atomic.Int64 // lowest seed that failed
			var mu sync.Mutex
			var kind string
			kinds := map[string]int{}
			var baselineFails, excludedSeeds []int64
			start := time.Now()
			// the intact sink on the same seed (with the rebuild step if the variant has one): clean only if it passes
			// baselineRuns times in a row. A seed that fails with nothing removed, even only sometimes (a seed is not
			// fully deterministic under -race), proves nothing about the variant: it is left out and named.
			const baselineRuns = 3
			clean := func(seed int64) bool {
				for i := 0; i < baselineRuns; i++ {
					var rc reach
					if v := runStatesFull(t, seed, &rc, Variant{}, false, bv.early, false, false); len(v) > 0 {
						return false
					}
				}
				return true
			}
			var wg sync.WaitGroup
			var rebuilds reach // the hour rebuild counters of the variant's own runs
			for w := 0; w < 3; w++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for next.Load() < 250 && time.Since(start) < 2*time.Minute {
						seed := next.Add(1)
						var rc reach
						v := runStatesOpt(t, seed, &rc, bv.v, bv.countFailed, bv.early)
						ran.Add(1)
						for _, k := range []string{"seeds_with_rebuild", "rollup_rebuild_hour", "rebuild_hour_retried_in_the_hour_before", "rebuild_hour_push_landed_after"} {
							rebuilds.add(k, int(rc.get(k)))
						}
						if len(v) == 0 {
							continue
						}
						if isBaseline {
							mu.Lock()
							baselineFails = append(baselineFails, seed)
							mu.Unlock()
							continue
						}
						if !clean(seed) {
							excluded.Add(1)
							mu.Lock()
							excludedSeeds = append(excludedSeeds, seed)
							mu.Unlock()
							continue
						}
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
				}()
			}
			wg.Wait()
			if bv.early {
				t.Logf("hour rebuild counters of the early variant (%d seeds): %s", ran.Load(), &rebuilds)
			}
			if len(kind) > 120 {
				kind = kind[:120]
			}
			slices.Sort(excludedSeeds)
			t.Logf("%q: caught by %d of %d seeds %v (a catch counts only where the intact sink passes %d runs in a row); first catch at seed %d; %d seeds left out because the intact sink fails them: %v; %s: %s",
				bv.name, caught.Load(), ran.Load(), kinds, baselineRuns, first.Load(), excluded.Load(), excludedSeeds, time.Since(start).Round(time.Second), kind)
			if isBaseline {
				// every failing seed of the intact sink must be the power-cut class: it passes when raw parts survive
				// the crashes (what SANZU_DISK_LOSS=rollups does), 20 runs in a row. Any other failure fails the test.
				slices.Sort(baselineFails)
				for _, seed := range baselineFails {
					bad := 0
					for i := 0; i < 20; i++ {
						var rc reach
						if v := runStatesFull(t, seed, &rc, Variant{}, false, false, false, true); len(v) > 0 {
							bad++
						}
					}
					if bad > 0 {
						t.Errorf("the intact sink fails seed %d, and it fails %d of 20 runs with raw parts kept through the crashes: not the power-cut class", seed, bad)
					} else {
						t.Logf("the intact sink fails seed %d: the power-cut class (0 of 20 runs fail with raw parts kept through the crashes)", seed)
					}
				}
				return
			}
			if caught.Load() == 0 {
				t.Fatalf("broken variant %q passed %d states seeds (%d left out): the sweep cannot see this safeguard", bv.name, ran.Load(), excluded.Load())
			}
		})
	}
}
