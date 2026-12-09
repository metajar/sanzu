package sinkout

import (
	"context"
	"testing"
	"time"
)

func TestBudgetBoundsAndReleases(t *testing.T) {
	b := newBudget()
	b.setLimit(100)
	ctx := context.Background()
	if err := b.acquire(ctx, "0/1", 60, nil); err != nil {
		t.Fatal(err)
	}
	if err := b.acquire(ctx, "1/1", 40, nil); err != nil { // fits exactly
		t.Fatal(err)
	}
	got := make(chan error, 1)
	go func() { got <- b.acquire(ctx, "0/2", 10, nil) }()
	select {
	case <-got:
		t.Fatal("admitted over the limit")
	case <-time.After(50 * time.Millisecond):
	}
	b.release("0/1")
	b.release("0/1") // a retried write: nothing the second time
	if err := <-got; err != nil {
		t.Fatal(err)
	}
	if n := b.inFlight(); n != 50 {
		t.Fatalf("in flight %d, want 50 (40 + 10)", n)
	}
	b.release("never-acquired") // rows mode
	if n := b.inFlight(); n != 50 {
		t.Fatalf("in flight %d after releasing a stranger, want 50", n)
	}
}

func TestBudgetOversizeBlockGoesAloneAndWaitIsCancellable(t *testing.T) {
	b := newBudget()
	b.setLimit(100)
	if err := b.acquire(context.Background(), "0/1", 250, nil); err != nil { // empty budget: admitted
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := b.acquire(ctx, "0/2", 1, nil); err == nil {
		t.Fatal("admitted next to an oversize block")
	}
	b.release("0/1")
	if err := b.acquire(context.Background(), "0/2", 1, nil); err != nil {
		t.Fatal(err)
	}
}

func TestBudgetDisabled(t *testing.T) {
	b := newBudget()
	b.setLimit(0)
	for i := 0; i < 10; i++ {
		if err := b.acquire(context.Background(), string(rune('a'+i)), 1_000_000, nil); err != nil {
			t.Fatal(err)
		}
	}
}
