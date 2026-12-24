// Command sanzu-connect is Redpanda Connect v4.124.0 with only the Apache-2.0
// components the Sanzu configs use, plus the `sanzu_enrichers` processor and the
// enrichers listed in imports.go. Build it with enrichers/build/Dockerfile.
// Licence exception: upstream's Apache-2.0 Kafka package imports one Redpanda
// Community License package (internal/serviceaccount, inert here); the image
// build fails on any other (../../license-check.sh).
//
// Adding a component package: add its import here, `go mod tidy`, then
// tests/enrichers_license.sh.
package main

import (
	"context"
	"os"

	"github.com/redpanda-data/benthos/v4/public/service"

	// io: file/stdin/stdout, http_client, http_server, `env()` etc.
	_ "github.com/redpanda-data/connect/v4/public/components/io"
	// kafka_franz and redpanda (connect/pipeline.yaml, connect/dlq/replay.yaml).
	_ "github.com/redpanda-data/connect/v4/public/components/kafka"
	// geoip_* Bloblang methods (connect/processors/geoip.yaml).
	_ "github.com/redpanda-data/connect/v4/public/components/maxmind"
	// metrics.prometheus.
	_ "github.com/redpanda-data/connect/v4/public/components/prometheus"
	// mapping, mutation, switch, retry, generate, drop and the other basics.
	_ "github.com/redpanda-data/connect/v4/public/components/pure"
	// protobuf: Connect publishes it only as part of pure/extended.
	_ "github.com/redpanda-data/connect/v4/public/components/pure/extended"

	_ "github.com/metajar/sanzu/enrichers/build/connect/engine"
	// sanzu_flow: the native pipeline hot path (connect/processors/flow.yaml).
	_ "github.com/metajar/sanzu/enrichers/build/connect/flow"
	// sanzu_clickhouse output and sanzu_block input processor (exactly-once delivery).
	_ "github.com/metajar/sanzu/enrichers/build/connect/sink"
)

// Set by the linker (enrichers/build/Dockerfile).
var (
	version   = "4.124.0-sanzu"
	dateBuilt = ""
)

func main() {
	os.Exit(runMain(os.Stderr, func(onStream func()) (int, error) {
		return service.RunCLIToCode(context.Background(),
			service.CLIOptSetVersion(version, dateBuilt),
			service.CLIOptSetBinaryName("redpanda-connect"),
			service.CLIOptSetProductName("Redpanda Connect (Sanzu build)"),
			service.CLIOptOnStreamStart(func(*service.RunningStreamSummary) error { onStream(); return nil }),
			// The stock image's default config locations.
			service.CLIOptSetDefaultConfigPaths(
				"redpanda-connect.yaml", "/redpanda-connect.yaml",
				"/etc/redpanda-connect/config.yaml", "/etc/redpanda-connect.yaml",
				"connect.yaml", "/connect.yaml", "/etc/connect/config.yaml", "/etc/connect.yaml",
				"/benthos.yaml", "/etc/benthos/config.yaml", "/etc/benthos.yaml",
			),
		)
	}))
}
