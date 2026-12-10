package sink

import (
	"fmt"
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
	n := seedCount(2000, 6000)
	var failed atomic.Int64
	var wg sync.WaitGroup
	seeds := make(chan int64)
	var mu sync.Mutex
	var first []string
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for seed := range seeds {
				if v := runSeed(seed, Variant{}); len(v) > 0 {
					failed.Add(1)
					mu.Lock()
					if len(first) < 3 {
						first = append(first, fmt.Sprintf("seed %d: %v", seed, v))
					}
					mu.Unlock()
				}
			}
		}()
	}
	start := time.Now()
	for i := 1; i <= n; i++ {
		seeds <- int64(i)
	}
	close(seeds)
	wg.Wait()
	t.Logf("rollup deviations explained by MV failure: %d (heals %d, counted %d)", SimMVExplained.Load(), SimHealed.Load(), SimHealCounted.Load())
	t.Logf("%d seeds in %s, %d failed", n, time.Since(start).Round(time.Millisecond), failed.Load())
	for _, f := range first {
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
		{"no sequencing", Variant{NoSequencing: true}, 0, 3 * time.Second},
		// the lookup of a claim reads one day, so rows of the other day are never seen: re-inserts forever
		{"claim spanning two days", Variant{ClaimSpansDays: true}, 100, 700 * time.Millisecond},
		// (with the heal off: the heal of stored parts would otherwise repair the rollups this variant shorts)
		{"retry from the loop instead of identical re-send", Variant{NoIdenticalRetry: true, NoHeal: true}, 0, 3 * time.Second},
		{"verify only the last row", Variant{VerifyLastOnly: true}, 0, 3 * time.Second},
		{"hits not confirmed", Variant{NoConfirm: true}, 0, 3 * time.Second},
		{"no settle before a new token", Variant{NoSettle: true}, 0, 3 * time.Second},
		// a writer stopped in the middle of an INSERT leaves a rollup short that nobody counts
		{"no heal of stored parts", Variant{NoHeal: true}, 0, 3 * time.Second},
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
			for i := 1; i <= n; i++ {
				seeds <- int64(i)
			}
			close(seeds)
			wg.Wait()
			t.Logf("%q: %d of %d seeds violate the guarantee (first violation kinds: %v)", bv.name, failed.Load(), n, kinds)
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
	for _, seed := range []int64{4749, 1894, 29937} {
		for i := 0; i < 20; i++ {
			if v := RunSimulation(seed, Variant{}, 20*time.Second, nil); len(v) > 0 {
				t.Fatalf("seed %d run %d: %v", seed, i, v)
			}
		}
	}
}
