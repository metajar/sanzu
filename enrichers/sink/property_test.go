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
	t.Logf("%d seeds in %s, %d failed", n, time.Since(start).Round(time.Millisecond), failed.Load())
	for _, f := range first {
		t.Error(f)
	}
}
