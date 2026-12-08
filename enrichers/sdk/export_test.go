package sdk

import (
	"context"
	"time"
)

// Unregister removes a test's enricher from the process-wide registry.
func Unregister(name string) {
	regMu.Lock()
	defer regMu.Unlock()
	delete(registry, name)
}

type syncer interface{ syncNow() string }

func (e *enricher[K]) syncNow() string {
	return [...]string{"accepted", "rejected", "failed"}[e.syncOnce(context.Background())]
}

// SyncNow runs one full list of the named enricher.
func SyncNow(rt Runtime, name string) string {
	for _, e := range rt.(*engineRuntime).order {
		if e.base().name == name {
			return e.(syncer).syncNow()
		}
	}
	return "no such enricher"
}

func (e *enricher[K]) setBeforeFetch(f func()) { e.beforeFetch = f }

// BeforeFetch runs f whenever a flow of the named enricher is about to ask for a
// fetch, after it has read the cache.
func BeforeFetch(rt Runtime, name string, f func()) {
	for _, e := range rt.(*engineRuntime).order {
		if e.base().name == name {
			e.(interface{ setBeforeFetch(func()) }).setBeforeFetch(f)
		}
	}
}

// Observe publishes the gauges now.
func Observe(rt Runtime) { rt.(*engineRuntime).observe() }

func (e *enricher[K]) allowanceLeft() time.Duration {
	e.allow.mu.Lock()
	defer e.allow.mu.Unlock()
	return e.allow.avail
}

// AllowanceLeft is what remains of the named enricher's wait allowance.
func AllowanceLeft(rt Runtime, name string) time.Duration {
	for _, e := range rt.(*engineRuntime).order {
		if e.base().name == name {
			return e.(interface{ allowanceLeft() time.Duration }).allowanceLeft()
		}
	}
	return 0
}
