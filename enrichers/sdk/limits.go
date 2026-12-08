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

// allowance bounds the time per second during which flows of one enricher are
// waiting on its source. Batches that wait at the same time share that time: many
// of them behind one fetch cost what one costs.
type allowance struct {
	mu        sync.Mutex
	perSecond time.Duration
	avail     time.Duration
	last      time.Time // last refill, on the injected clock
	waiting   int
	mark      time.Time // real time up to which waiting has been charged
}

func (a *allowance) charge() {
	t := time.Now()
	if a.waiting > 0 {
		a.avail -= t.Sub(a.mark)
	}
	a.mark = t
}

// enter returns how long a batch may wait, at most want. If it is more than
// zero, leave must be called when the wait is over.
func (a *allowance) enter(now time.Time, want time.Duration) time.Duration {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.charge()
	if d := now.Sub(a.last); d > 0 {
		a.avail = min(a.perSecond, a.avail+time.Duration(min(d, time.Second).Seconds()*float64(a.perSecond)))
		a.last = now
	}
	grant := max(0, min(want, a.avail))
	if grant > 0 {
		a.waiting++
	}
	return grant
}

func (a *allowance) leave() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.charge()
	a.waiting--
}
