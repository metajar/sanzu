package flow

import (
	"context"
	"reflect"

	"github.com/warpstreamlabs/bento/public/service"

	"github.com/metajar/sanzu/enrichers/build/bento/engine"
)

// probeCore reports whether the processor resource `name` (an enrich_*_core) is built. Bento
// builds every resource at start and refuses to start when one fails (tests/enrichment_degraded.sh),
// so a running sanzu_flow always finds its cores built.
//
// This file is the one difference between this package and enrichers/build/connect/flow, where
// Connect builds resources on first use and retries a failed one on every use.
func probeCore(context.Context, *service.Resources, string) error { return nil }

// hasResource reports whether the processor resource `name` (an enrich_<name> guard) exists in
// the config: a removed processor (its file and `resource:` line deleted) is removed from the
// native form too. Bento's public API has no HasProcessor: this asks its resource manager
// (Resources.XUnwrapper().Unwrap().ProbeProcessor, Bento v1.23.0; TestBentoForms covers it).
// If the manager cannot be reached, every enricher counts as present (the shipped config).
func hasResource(res *service.Resources, name string) bool {
	u := reflect.ValueOf(res.XUnwrapper()).MethodByName("Unwrap")
	if !u.IsValid() {
		return true
	}
	mgr, ok := u.Call(nil)[0].Interface().(interface{ ProbeProcessor(string) bool })
	if !ok {
		return true
	}
	return mgr.ProbeProcessor(name)
}

// skipPlugins: the sanzu_enrichers processor behind enrich_plugins has built and returns every
// batch untouched (engine.PassThroughKey), so running the plugins list would change nothing.
// Read on every batch, never cached: absent (not built yet, or its build failed: the guard flags
// the flows) or false, the plugins run.
func skipPlugins(res *service.Resources) bool {
	v, ok := res.GetGeneric(engine.PassThroughKey{})
	return ok && v == true
}
