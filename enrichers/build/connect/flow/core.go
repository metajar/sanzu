package flow

import (
	"context"

	"github.com/redpanda-data/benthos/v4/public/service"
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
