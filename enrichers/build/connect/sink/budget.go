package sinkout

import (
	"context"
	"sync"
	"time"
)

// budget bounds the rows between `sanzu_block` (the input processor) and the end of the output's
// write of the block: everything the pipeline decodes, enriches and the sink holds while waiting
// for its predecessor, the minimum insert interval and the INSERT itself. Without it the memory
// grows with the backlog (checkpoint_limit x partitions messages of several KB each) and with
// rate x latency in steady state. Blocks are admitted in the order they are read (the processor
// runs serially), so a block never waits for a successor and the budget cannot deadlock: the
// oldest block of every partition is always admitted. A block larger than the whole budget is
// admitted alone.
type budget struct {
	mu      sync.Mutex
	limit   int // rows; <= 0: unbounded
	used    int
	held    map[string]int
	changed chan struct{}
}

func newBudget() *budget { return &budget{held: map[string]int{}, changed: make(chan struct{})} }

// processBudget is shared by the processor and the output of one process.
var processBudget = newBudget()

func budgetKey(partition, seq string) string { return partition + "/" + seq }

func (b *budget) limitRows() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.limit
}

// setLimit sets the cap (every sanzu_block instance of a process carries the same value).
func (b *budget) setLimit(n int) {
	b.mu.Lock()
	b.limit = n
	b.mu.Unlock()
}

// acquire waits until n rows fit. It returns ctx's error if the context ends first. onWait is
// called once if the wait lasts more than 30 s.
func (b *budget) acquire(ctx context.Context, key string, n int, onWait func(waited time.Duration, used, limit int)) error {
	start := time.Now()
	warned := false
	for {
		b.mu.Lock()
		if b.limit <= 0 || b.used == 0 || b.used+n <= b.limit {
			b.used += n
			b.held[key] += n
			b.mu.Unlock()
			return nil
		}
		ch, used, limit := b.changed, b.used, b.limit
		b.mu.Unlock()
		var warn <-chan time.Time
		if !warned && onWait != nil {
			warn = time.After(30*time.Second - time.Since(start))
		}
		select {
		case <-ch:
		case <-warn:
			warned = true
			onWait(time.Since(start), used, limit)
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// release returns the rows of a block; releasing a block twice (a retried write) or one that was
// never acquired (rows mode) does nothing.
func (b *budget) release(key string) {
	b.mu.Lock()
	n, ok := b.held[key]
	if ok {
		delete(b.held, key)
		b.used -= n
		close(b.changed)
		b.changed = make(chan struct{})
	}
	b.mu.Unlock()
}

func (b *budget) inFlight() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.used
}
