// Command sanzu-bento is the Bento fallback of sanzu-connect (PRD E2): Bento
// v1.23.0 with the components the Sanzu pipeline uses, plus the
// `sanzu_enrichers` processor and the enrichers listed in imports.go.
package main

import (
	"context"

	"github.com/warpstreamlabs/bento/public/service"

	_ "github.com/warpstreamlabs/bento/public/components/io"
	_ "github.com/warpstreamlabs/bento/public/components/kafka"
	_ "github.com/warpstreamlabs/bento/public/components/maxmind"
	_ "github.com/warpstreamlabs/bento/public/components/prometheus"
	_ "github.com/warpstreamlabs/bento/public/components/pure"
	_ "github.com/warpstreamlabs/bento/public/components/pure/extended"

	_ "github.com/metajar/sanzu/enrichers/build/bento/engine"
	// sanzu_flow: the native pipeline hot path (connect/processors/flow.yaml).
	_ "github.com/metajar/sanzu/enrichers/build/bento/flow"
	// sanzu_clickhouse output and sanzu_block input processor (exactly-once delivery).
	_ "github.com/metajar/sanzu/enrichers/build/bento/sink"
)

// Set by the linker (enrichers/build/Dockerfile).
var (
	version   = "1.23.0-sanzu"
	dateBuilt = ""
)

func main() {
	service.RunCLI(context.Background(),
		service.CLIOptSetVersion(version, dateBuilt),
		service.CLIOptSetBinaryName("bento"),
		service.CLIOptSetProductName("Bento (Sanzu build)"),
		service.CLIOptSetShowRunCommand(true),
	)
}
