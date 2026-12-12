package flow

import (
	"context"

	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/metajar/sanzu/enrichers/build/connect/engine"
)

// probeCore reports whether the processor resource `name` (an enrich_*_core) is built, building
// it if it is not yet, as a `resource:` call from the Bloblang path does. Connect builds a
// resource on first use and, while that fails (data file missing or corrupt), tries again on
// every use; once built it stays built.
//
// This file is the one difference between this package and enrichers/build/bento/flow: Bento
// builds every resource at start and refuses to start when one fails, so there a core is built.
func probeCore(ctx context.Context, res *service.Resources, name string) error {
	return res.AccessProcessor(ctx, name, func(*service.ResourceProcessor) {})
}

// hasResource reports whether the processor resource `name` (an enrich_<name> guard) exists in
// the config: a removed processor (its file and `resource:` line deleted) is removed from the
// native form too.
func hasResource(res *service.Resources, name string) bool { return res.HasProcessor(name) }

// skipPlugins: the sanzu_enrichers processor behind enrich_plugins has built and returns every
// batch untouched (engine.PassThroughKey), so running the plugins list would change nothing.
// Read on every batch, never cached: absent (not built yet, or its build failed: the guard flags
// the flows) or false, the plugins run.
func skipPlugins(res *service.Resources) bool {
	v, ok := res.GetGeneric(engine.PassThroughKey{})
	return ok && v == true
}
