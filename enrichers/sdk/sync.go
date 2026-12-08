package sdk

// Listed enrichers: preload, periodic full list, truncation guard, the
// List/Lookup agreement sample.

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/netip"
	"sync"
	"time"
	"unsafe"
)

type syncResult uint8

const (
	syncAccepted syncResult = iota
	syncRejected            // a complete list the guard refused
	syncFailed              // no complete list
)

func (e *enricher[K]) markReady() { e.readyOnce.Do(func() { close(e.readyCh) }) }

func (e *enricher[K]) syncLoop(ctx context.Context) {
	e.guard("loading the snapshot", e.loadSnapshot)
	backoff := time.Second
	for ctx.Err() == nil {
		var wait time.Duration
		result := syncFailed
		e.guard("syncing", func() { result = e.syncOnce(ctx) })
		switch result {
		case syncFailed:
			ceiling := 5 * time.Minute
			if e.tbl.Load() == nil {
				ceiling = time.Minute
			}
			wait = min(backoff, ceiling, e.settings.SyncInterval)
			backoff = min(2*backoff, 5*time.Minute)
		default:
			backoff = time.Second
			wait = e.settings.SyncInterval
		}
		wait = time.Duration(float64(wait) * (0.9 + 0.2*rand.Float64()))
		// Poll the injected clock rather than sleep the whole interval.
		for until := e.now() + int64(wait); ; {
			left := time.Duration(until - e.now())
			if left <= 0 {
				break
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(min(left, 100*time.Millisecond)):
			}
		}
	}
}

// buildTable runs one full list into a new table. over reports that the list
// exceeded max_bytes.
func (e *enricher[K]) buildTable(ctx context.Context) (t *table[K], over bool, err error) {
	start := e.now()
	ctx, cancel := context.WithTimeout(ctx, e.settings.ListTimeout)
	defer cancel()

	b := newBuilder[K](e.def, e.settings.MaxBytes)
	var mu sync.Mutex // a source that emits from several goroutines must not crash us
	closed := false
	var emitErr error
	// accept runs one emitted entry through f, unless the list is over.
	accept := func(f func()) {
		mu.Lock()
		defer mu.Unlock()
		if closed || b.over {
			return
		}
		f()
		if b.over {
			cancel()
		}
	}
	e.m.sourceRequests(1, e.name)
	began := time.Now()
	_, err = safeCall(func() (struct{}, error) {
		if e.src.prefixes != nil {
			return struct{}{}, e.src.prefixes(ctx, func(p netip.Prefix, vals []any, verr error) {
				accept(func() {
					p, ok := normalizePrefix(p)
					if !ok {
						emitErr = errors.New("sdk: ListPrefixes emitted an invalid prefix")
						return
					}
					if verr != nil {
						vals = nil
					}
					b.addPrefix(p, vals)
				})
			})
		}
		return struct{}{}, e.src.list(ctx, func(k K, vals []any, verr error) {
			accept(func() {
				if !normalizeKey(unsafe.Pointer(&k), e.def.keys) {
					// No row can match it (e.g. a device without an address).
					if verr != nil {
						emitErr = verr
					}
					return
				}
				if verr != nil {
					vals = nil
				}
				b.add(k, vals)
			})
		})
	})
	e.m.latency(time.Since(began), e.name)
	ctxErr := ctx.Err()
	mu.Lock()
	closed = true
	mu.Unlock()

	switch {
	case b.over:
		return nil, true, fmt.Errorf("the list needs more than max_bytes (%d)", e.settings.MaxBytes)
	case err != nil:
		return nil, false, err
	case emitErr != nil:
		return nil, false, emitErr
	case ctxErr != nil:
		return nil, false, fmt.Errorf("list did not complete: %w", ctxErr)
	}
	return b.finish(start), false, nil
}

// syncOnce lists the source and swaps the table in if the result can be trusted.
func (e *enricher[K]) syncOnce(ctx context.Context) syncResult {
	e.syncMu.Lock()
	defer e.syncMu.Unlock()
	t, over, err := e.buildTable(ctx)
	if ctx.Err() != nil {
		return syncFailed
	}
	if err != nil {
		e.m.syncRejected(1, e.name)
		if over {
			e.log.Errorf("enricher %s: sync rejected: %v", e.name, err)
			return syncRejected
		}
		e.m.errors(1, e.name)
		e.log.Warnf("enricher %s: sync failed: %v", e.name, err)
		return syncFailed
	}
	if old := e.tbl.Load(); old != nil && old.size() > 0 {
		removed := old.missingIn(t)
		// An empty list is never believed; otherwise a few deletions are, however
		// large a share of a small table they are.
		tooMany := removed > e.settings.MaxDeleteFloor && float64(removed) > e.settings.MaxDeleteRatio*float64(old.size())
		if t.size() == 0 || tooMany {
			e.m.syncRejected(1, e.name)
			e.log.Errorf("enricher %s: sync rejected, the old table is kept: the list has %d entries and drops %d of %d (max_delete_ratio %g, max_delete_floor %d). If the deletion is intended, raise one of them and remove the snapshot.",
				e.name, t.size(), removed, old.size(), e.settings.MaxDeleteRatio, e.settings.MaxDeleteFloor)
			return syncRejected
		}
	}
	if t.size() == 0 {
		e.log.Warnf("enricher %s: the source lists no entries: every key is now \"not found\"", e.name)
	}
	e.install(t)
	e.saveSnapshot(t)
	e.checkAgreement(ctx, t)
	return syncAccepted
}

func (e *enricher[K]) install(t *table[K]) {
	e.tbl.Store(t)
	if e.cache != nil {
		e.cache.max.Store(max(e.settings.MaxBytes-t.bytes, e.settings.MaxBytes/10))
	}
	e.markReady()
}

// checkAgreement looks up one random listed key: a List and a Lookup that
// disagree would give different rows depending on the path taken.
func (e *enricher[K]) checkAgreement(ctx context.Context, t *table[K]) {
	if e.src.lookup == nil || e.src.prefixes != nil || len(t.keys) == 0 {
		return
	}
	skip := rand.IntN(min(len(t.keys), 1024))
	for k, idx := range t.keys {
		if skip > 0 || idx == idxAmbiguous || idx == idxInvalid {
			skip--
			continue
		}
		if !e.lim.wait(ctx, e.clock) {
			return
		}
		vals, err := e.call(ctx, k)
		switch {
		case err == nil && equalValues(vals, t.at(idx)):
			return
		case err == nil, errors.Is(err, ErrNotFound), errors.Is(err, ErrAmbiguous):
			e.m.mismatch(1, e.name)
			e.log.Warnf("enricher %s: List and Lookup disagree for {%s} (list %v, lookup %v %v)",
				e.name, keyText(unsafe.Pointer(&k), e.def.keys), t.at(idx), vals, err)
		}
		return
	}
}
