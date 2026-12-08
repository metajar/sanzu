package sdk

import "context"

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

// Observe publishes the gauges now.
func Observe(rt Runtime) { rt.(*engineRuntime).observe() }
