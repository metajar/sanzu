package sdk

// The three brakes between flows and a source: a circuit breaker, a call rate
// limiter and the wait allowance.

import (
	"context"
	"sync"
	"sync/atomic"
	"time"
)

const maxBreakerCooldown = 5 * time.Minute

type breaker struct {
	mu        sync.Mutex
	threshold int
	base      time.Duration
	cooldown  time.Duration
	fails     int
	until     atomic.Int64 // unix nanos; 0 = closed
	probing   atomic.Bool
}

// blocked reports, for the hot path, that no call would be made now.
func (b *breaker) blocked(now int64) bool {
	u := b.until.Load()
	return u != 0 && (now < u || b.probing.Load())
}

// open reports that the breaker is not closed (gauge).
func (b *breaker) open() bool { return b.until.Load() != 0 }

// allow says whether to make a call, and whether that call is the one probe.
func (b *breaker) allow(now int64) (ok, probe bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	u := b.until.Load()
	switch {
	case u == 0:
		return true, false
	case now < u || b.probing.Load():
		return false, false
	}
	b.probing.Store(true)
	return true, true
}

func (b *breaker) success() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.fails = 0
	b.until.Store(0)
	b.probing.Store(false)
}

// failure counts an error; it reports true when this one opened the breaker.
func (b *breaker) failure(now int64, probe bool) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if probe {
		b.cooldown = min(2*b.cooldown, max(maxBreakerCooldown, b.base))
		b.until.Store(now + int64(b.cooldown))
		b.probing.Store(false)
		return false
	}
	if b.until.Load() != 0 {
		return false // a call that started before it opened
	}
	b.fails++
	if b.fails < b.threshold {
		return false
	}
	b.cooldown = b.base
	b.until.Store(now + int64(b.cooldown))
	return true
}

// abort releases a probe that was never made.
func (b *breaker) abort(probe bool) {
	if probe {
		b.probing.Store(false)
	}
}

// limiter is a token bucket of calls per second.
type limiter struct {
	mu     sync.Mutex
	rps    float64
	tokens float64
	last   time.Time
}

func newLimiter(rps float64, now time.Time) *limiter {
	return &limiter{rps: rps, tokens: max(1, rps), last: now}
}

// take returns 0 and consumes a token, or how long until there is one.
func (l *limiter) take(now time.Time) time.Duration {
	l.mu.Lock()
	defer l.mu.Unlock()
	if d := now.Sub(l.last); d > 0 {
		l.tokens = min(max(1, l.rps), l.tokens+d.Seconds()*l.rps)
		l.last = now
	}
	if l.tokens >= 1 {
		l.tokens--
		return 0
	}
	return time.Duration((1 - l.tokens) / l.rps * float64(time.Second))
}

// wait blocks until a token is available or ctx ends. It polls, so that an
// injected clock is honoured.
func (l *limiter) wait(ctx context.Context, now func() time.Time) bool {
	for {
		d := l.take(now())
		if d == 0 {
			return ctx.Err() == nil
		}
		select {
		case <-ctx.Done():
			return false
		case <-time.After(min(max(d, time.Millisecond), 20*time.Millisecond)):
		}
	}
}

// allowance bounds the thread time spent waiting on one enricher's source: the
// waits of all batches, summed, per second (design 5.3).
//
// A batch may wait if any time is left, and is charged what it actually waited,
// afterwards. Nothing is reserved, so batches behind one fast fetch do not shut
// each other out. The price is an overshoot of at most concurrent waiters x
// wait_budget; it is carried as a debt and repaid by time, so the long-run bound
// holds.
type allowance struct {
	mu        sync.Mutex
	perSecond time.Duration
	avail     time.Duration // negative: overdrawn
	last      time.Time     // last refill
}

// open reports whether a batch may wait now.
func (a *allowance) open(now time.Time) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	if d := now.Sub(a.last); d > 0 {
		refill := min(d, time.Hour).Seconds() * float64(a.perSecond)
		a.avail = time.Duration(min(float64(a.perSecond), float64(a.avail)+refill))
		a.last = now
	}
	return a.avail > 0
}

// charge records a wait that is over.
func (a *allowance) charge(waited time.Duration) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.avail -= waited
}
