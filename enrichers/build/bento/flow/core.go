package flow

import (
	"context"

	"github.com/warpstreamlabs/bento/public/service"
)

// probeCore reports whether the processor resource `name` (an enrich_*_core) is built. Bento
// builds every resource at start and refuses to start when one fails (tests/enrichment_degraded.sh),
// so a running sanzu_flow always finds its cores built.
//
// This file is the one difference between this package and enrichers/build/connect/flow, where
// Connect builds resources on first use and retries a failed one on every use.
func probeCore(context.Context, *service.Resources, string) error { return nil }
