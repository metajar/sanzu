package sink

import (
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestStatesBrokenVariantsFail: the random states sweep itself (no targeted scenario) must catch each safeguard
// of the generation design that is removed on purpose. The log line gives the seeds it took to the first catch.
// A variant runs seeds until it is caught min times, of at most statesVariantSeeds; the baseline runs
// statesBaselineSeeds. SANZU_MEASURE_VARIANTS=1 (sink_property.sh, and setting the numbers) runs all statesVariantSeeds
// for every one. The check counts seeds, not seconds: statesVariantLimit only ends a run that would never finish, and
// the test then fails.
const (
	statesVariantSeeds  = 250
	statesBaselineSeeds = 60
	statesVariantLimit  = 100 * time.Minute
)

func TestStatesBrokenVariantsFail(t *testing.T) {
	variants := []struct {
		name        string
		v           Variant
		countFailed bool
		early       bool // the hour rebuild without its 60 minutes of quiet
		// min: the variant must be caught in at least this many of the statesVariantSeeds seeds (about a third of the
		// lowest of 3 runs, at least 3): one lucky catch does not show that the sweep still sees the safeguard
		min int
	}{
		{"baseline (nothing removed)", Variant{}, false, false, 0},
		{"R1 no usable_from wait", Variant{NoUsableWait: true}, false, false, 3},
		{"hits not confirmed", Variant{NoConfirm: true}, false, false, 3},
		{"R4 no high-water mark", Variant{NoHighWater: true}, false, false, 3},
		{"R1 heal of older generations", Variant{HealOldGen: true}, false, false, 3},
		{"R2 a silent shard holds nothing", Variant{SilentIsEmpty: true}, false, false, 3},
		{"R5 the own units alone", Variant{NoOwnUnits: true}, false, false, 3},
		{"R4 the INSERT history alone", Variant{NoUnitHistory: true}, false, false, 3},
		{"R3 smallest unused index", Variant{SmallestUnused: true}, false, false, 3},
		{"age is evidence again (Keeper outage)", Variant{AgeIsEvidence: true}, false, false, 3},
		// rare (about 5 of 250): it needs an unlisted part on one replica, a committed copy of the same rows on the other,
		// and the next claim's answer missing just that replica; in every other case "not stored" is the right answer
		// The count here is reported, not required (min 0; gate row S2, 2026-12-19): eight runs gave 0, 0, 2, 2, 4, 4, 4, 5
		// of 250, so a minimum of 3 failed by chance on the intact sweep. TestBrokenVariantsFail (property_test.go)
		// requires this safeguard's catches with its own seeds (6 and 7 of 250 in the gate runs).
		{"a row in an uncommitted part only counts as not stored", Variant{OpenIsAbsent: true}, false, false, 0},
		{"no owner check before a retry", Variant{NoOwnerCheck: true}, false, false, 3},
		{"a hold that does not mark its partition blocked (the unseen-hold watch)", Variant{SilentHold: true}, false, false, 3},
		{"R4 without the QueryFinish filter", Variant{}, true, false, 3},
		// The hour rebuild without the 60 minutes of quiet is not in this list: random events do not put a late push behind
		// it. TestHourRebuildBeforeTheLateSender shows it, with a late identical retry and with a late heal.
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
			const maxLeftOut = 3 // of the statesVariantSeeds
			clean := func(seed int64) bool {
				for i := 0; i < baselineRuns; i++ {
					var rc reach
					if v := runStatesFull(t, seed, &rc, Variant{}, false, bv.early, false, false); len(v) > 0 {
						// a seed left out is a failure of the intact sink: it is named with what it failed with
						t.Logf("%q: the intact sink fails seed %d (control run %d of %d), left out: %.600s", bv.name, seed, i+1, baselineRuns, strings.Join(v, "; "))
						return false
					}
				}
				return true
			}
			var wg sync.WaitGroup
			var rebuilds reach // the hour rebuild counters of the variant's own runs
			var holes reach    // reuses of a unit below one that raw showed, by how the log alone files them
			measure := os.Getenv("SANZU_MEASURE_VARIANTS") != ""
			want := int64(statesVariantSeeds) // the seeds that must run unless the variant is caught often enough before
			if isBaseline && !measure {
				want = statesBaselineSeeds
			}
			enough := func() bool { return !measure && !isBaseline && caught.Load() >= int64(bv.min) }
			for w := 0; w < 3; w++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for time.Since(start) < statesVariantLimit && !enough() {
						seed := next.Add(1)
						if seed > want {
							break
						}
						var rc reach
						v := runStatesOpt(t, seed, &rc, bv.v, bv.countFailed, bv.early)
						ran.Add(1)
						for _, k := range []string{"seeds_with_rebuild", "rollup_rebuild_hour", "rebuild_hour_retried_in_the_hour_before", "rebuild_hour_push_landed_after"} {
							rebuilds.add(k, int(rc.get(k)))
						}
						rc.mu.Lock()
						for k, n := range rc.n {
							if strings.HasPrefix(k, "late_push_") && bv.early {
								rebuilds.add(k, int(n))
							}
							if strings.HasPrefix(k, "hole_reused_") || k == "insert_first_row_not_the_lookups_first" {
								holes.add(k, int(n))
							}
						}
						rc.mu.Unlock()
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
			if bv.v.SmallestUnused || isBaseline {
				t.Logf("reuses below a unit raw showed, %q: %s", bv.name, &holes)
			}
			if bv.early {
				t.Logf("hour rebuild counters of the early variant (%d seeds): %s", ran.Load(), &rebuilds)
			}
			if len(kind) > 120 {
				kind = kind[:120]
			}
			slices.Sort(excludedSeeds)
			t.Logf("%q: caught by %d of %d seeds %v (a catch counts only where the intact sink passes %d runs in a row); first catch at seed %d; %d seeds left out because the intact sink fails them: %v; %s: %s",
				bv.name, caught.Load(), ran.Load(), kinds, baselineRuns, first.Load(), excluded.Load(), excludedSeeds, time.Since(start).Round(time.Second), kind)
			if n := excluded.Load(); n > maxLeftOut {
				t.Errorf("broken variant %q: %d seeds left out because the intact sink fails them, at most %d are allowed", bv.name, n, maxLeftOut)
			}
			if isBaseline && ran.Load() < want {
				t.Fatalf("the baseline: only %d of %d seeds ran in %s", ran.Load(), want, statesVariantLimit)
			}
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
			if !enough() && ran.Load() < want {
				t.Fatalf("broken variant %q: only %d of %d seeds ran in %s", bv.name, ran.Load(), want, statesVariantLimit)
			}
			if caught.Load() < int64(bv.min) {
				t.Fatalf("broken variant %q caught by %d of %d states seeds (%d left out), at least %d are required: the sweep does not see this safeguard well enough", bv.name, caught.Load(), ran.Load(), excluded.Load(), bv.min)
			}
		})
	}
}
