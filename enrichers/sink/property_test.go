package sink

import (
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func seedCount(short, long int) int {
	if v := os.Getenv("SINK_SEEDS"); v != "" {
		n, _ := strconv.Atoi(v)
		return n
	}
	if testing.Short() {
		return short
	}
	return long
}

// TestPropertyExactlyOnce: 2-4 concurrent writers, random block boundaries,
// revokes and same-process re-assignment, random faults; every identity ends up
// in raw exactly once on every replica, rollups are exact or counted short.
func TestPropertyExactlyOnce(t *testing.T) {
	if v, err := strconv.ParseInt(os.Getenv("SANZU_ONE_SEED"), 10, 64); err == nil { // one seed, SINK_SEEDS times (default 20)
		for i := range seedCount(20, 20) {
			if f := runSeed(v, oneSeedVariant()); len(f) > 0 {
				t.Errorf("seed %d run %d: %v", v, i, f)
			}
		}
		return
	}
	n := seedCount(2000, 6000)
	// at most 4 min of seeding (SINK_BUDGET), so the package stays inside go test's 10 min default on
	// any host; the full run: make test-sink-property
	r := RunSeeds(n, 8, SeedBudget(4*time.Minute), SeedHang, func(seed int64) []string { return runSeed(seed, Variant{}) })
	t.Logf("rollup deviations explained by MV failure: %d (heals %d, counted %d)", SimMVExplained.Load(), SimHealed.Load(), SimHealCounted.Load())
	t.Logf("detail misses %d (one part only %d, of them the claim's own part dropped with a foreign hit staying %d)", SimDetailMisses.Load(), SimDetailPartMisses.Load(), SimDetailForeignKept.Load())
	t.Logf("writes past %s without progress: %d, with their partition marked blocked: %d", unseenAfter, SimWatchedPast.Load(), SimWatchedBlocked.Load())
	t.Logf("old unlisted parts shown to a claim (Keeper outage): %d", SimOldUnlistedSeen.Load())
	t.Logf("INSERTs whose rollup pushes a Keeper outage cut off (must be above 0): %d", SimOutageCutPushes.Load())
	t.Logf("holds of more than 2 min that were marked blocked all the way: %d", SimMarkedLong.Load())
	t.Logf("rollup pushes whose part_log row was lost: %d", SimPartLogLost.Load())
	t.Logf("INSERTs under a token whose record was gone while a committed part holds it (a re-send the count window did not cover): %d", SimRecordGoneResend.Load())
	t.Logf("record was gone or not: INSERTs for a part met young 30 minutes or more before: %d, of them with the raw record gone: %d", SimLongHeld.Load(), SimLongHeldGone.Load())
	if overtake {
		t.Logf("overtakes with other rows: %d", SimOvertakes.Load())
	}
	t.Logf("%d of %d seeds in %s (budget reached: %v), %d failed", r.Ran, n, r.Took.Round(time.Millisecond), r.Capped, r.Failed)
	if r.Hung != 0 {
		t.Fatalf("seed %d did not return within %s: stuck (a scenario's worst case is about 100 s)", r.Hung, SeedHang)
	}
	if r.Ran < min(n, 40) {
		t.Errorf("only %d seeds ran within the budget", r.Ran)
	}
	for _, f := range r.First {
		t.Error(f)
	}
}

// TestBrokenVariantsFail: each knob removes one safeguard of the design; the
// property test must catch every one of them.
func TestBrokenVariantsFail(t *testing.T) {
	n := seedCount(600, 2000)
	variants := []struct {
		name    string
		v       Variant
		n       int           // seeds (0: n)
		timeout time.Duration // a hang counts as a violation
	}{
		// (no sequencing is not here any more: the unit index of a claim fences two claims of one cell
		// whatever their order, so blocks resolved in arrival order cost settles, not duplicates)
		// the lookup of a claim reads one day, so rows of the other day are never seen: re-inserts forever
		{"claim spanning two days", Variant{ClaimSpansDays: true}, 100, 700 * time.Millisecond},
		// (with the heal off: the heal of stored parts would otherwise repair the rollups this variant shorts)
		{"retry from the loop instead of identical re-send", Variant{NoIdenticalRetry: true, NoHeal: true}, 0, 3 * time.Second},
		{"verify only the last row", Variant{VerifyLastOnly: true}, 0, 3 * time.Second},
		{"hits not confirmed", Variant{NoConfirm: true}, 0, 3 * time.Second},
		{"no settle before a new token", Variant{NoSettle: true}, 0, 3 * time.Second},
		// a writer stopped in the middle of an INSERT leaves a rollup short that nobody counts
		{"no heal of stored parts", Variant{NoHeal: true}, 0, 3 * time.Second},
		// a part older than ConfirmAge counts as committed although Keeper does not list it: a Keeper outage cuts an INSERT off
		{"age is evidence again (Keeper outage)", Variant{AgeIsEvidence: true}, 0, 3 * time.Second},
		{"a row in an uncommitted part only counts as not stored", Variant{OpenIsAbsent: true}, 0, 3 * time.Second},
	}
	for _, bv := range variants {
		bv := bv
		t.Run(bv.name, func(t *testing.T) {
			var failed atomic.Int64
			kinds := map[string]int{}
			var mu sync.Mutex
			var wg sync.WaitGroup
			seeds := make(chan int64)
			for g := 0; g < 8; g++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for seed := range seeds {
						if v := RunSimulation(seed, bv.v, bv.timeout, nil); len(v) > 0 {
							failed.Add(1)
							k := v[0]
							if len(k) > 14 {
								k = k[:14]
							}
							mu.Lock()
							kinds[k]++
							mu.Unlock()
						}
					}
				}()
			}
			n := n
			if bv.n > 0 && bv.n < n {
				n = bv.n
			}
			// one violation is all this test needs: stop seeding at the first (and after 2 min), so the
			// package stays inside go test's 10 min default under -race
			end := time.Now().Add(SeedBudget(2 * time.Minute))
			sent := 0
			for i := 1; i <= n && failed.Load() == 0 && (SeedBudget(1) == 0 || time.Now().Before(end)); i++ {
				seeds <- int64(i)
				sent++
			}
			close(seeds)
			wg.Wait()
			t.Logf("%q: %d of %d seeds sent violate the guarantee (first violation kinds: %v)", bv.name, failed.Load(), sent, kinds)
			if failed.Load() == 0 {
				t.Fatalf("broken variant %q passed the property test: the test cannot see this safeguard", bv.name)
			}
		})
	}
}

// Fixed regression seeds: scenarios that once exposed a core bug (4749: confirm asked the detail
// query only for the lookup's hits, so a part that committed in between was seen for some rows
// only; 1894: hits on two replicas that both hold an uncommitted local part). The scenario
// is deterministic in its faults; thread interleaving is not, so each runs several times.
func TestRegressionSeeds(t *testing.T) {
	for _, seed := range []int64{4749, 1894, 29937, 16196} {
		for i := 0; i < 20; i++ {
			if v := RunSimulation(seed, Variant{}, 20*time.Second, nil); len(v) > 0 {
				t.Fatalf("seed %d run %d: %v", seed, i, v)
			}
		}
	}
}

// RunSeeds stops seeding at the budget, names a stuck seed without waiting for it, counts failures.
func TestRunSeedsBudgetHangAndFailures(t *testing.T) {
	r := RunSeeds(1000, 4, 100*time.Millisecond, time.Minute, func(int64) []string { time.Sleep(10 * time.Millisecond); return nil })
	if !r.Capped || r.Ran == 0 || r.Ran >= 1000 || r.Hung != 0 {
		t.Errorf("budget: %+v", r)
	}
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	start := time.Now()
	r = RunSeeds(50, 2, 0, 200*time.Millisecond, func(seed int64) []string {
		if seed == 3 {
			<-release
		}
		return nil
	})
	if r.Hung != 3 || time.Since(start) > 5*time.Second {
		t.Errorf("hang: %+v after %s", r, time.Since(start))
	}
	r = RunSeeds(5, 2, 0, time.Minute, func(seed int64) []string {
		if seed == 2 {
			return []string{"bad"}
		}
		return nil
	})
	if r.Ran != 5 || r.Failed != 1 || len(r.First) != 1 || r.Capped || r.Hung != 0 {
		t.Errorf("failures: %+v", r)
	}
}

// oneSeedVariant: SANZU_ONE_VARIANT=openabsent|ageevidence runs the SANZU_ONE_SEED seed with that broken variant (a control).
func oneSeedVariant() Variant {
	switch os.Getenv("SANZU_ONE_VARIANT") {
	case "openabsent":
		return Variant{OpenIsAbsent: true}
	case "ageevidence":
		return Variant{AgeIsEvidence: true}
	}
	return Variant{}
}
