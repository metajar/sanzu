# Sanzu Docker stack. Ports and project name come from .env when present
# (written by the hub's .aitools/bin/setup-worktree); otherwise compose defaults apply.
COMPOSE_FILE_PATH := deploy/docker/compose.yaml
ENV_FILE_ARG := $(if $(wildcard .env),--env-file .env,)
COMPOSE := docker compose $(ENV_FILE_ARG) -f $(COMPOSE_FILE_PATH)
# Tag of the Sanzu Connect image (deploy/docker/connect.yaml, `make connect-image`).
# Precedence: the environment, then SANZU_VERSION in .env (setup-worktree writes <VERSION>-s<slot> so
# parallel worktrees never overwrite each other's image tag), then the VERSION file (releases, CI).
ifeq ($(origin SANZU_VERSION),undefined)
SANZU_VERSION := $(or $(shell sed -n 's/^SANZU_VERSION=//p' .env 2>/dev/null),$(shell cat VERSION))
endif
export SANZU_VERSION

.DEFAULT_GOAL := help
.PHONY: help up down smoke test test-rollups test-dashboards test-dashboards-boundary test-sampling-error test-distinct-sketch test-monitoring test-monitoring-rules test-helm test-security helm-kind ps logs enrich-data test-enrichment test-enrichment-degraded test-enrichment-e2e bench-enrichment bench-loadtest test-insert-dlq test-flowgen test-udp-loss test-release check dlq-replay test-dlq-replay connect-image goflow2-image test-enrichers test-enrichers-newcomer test-sink-property enrichers-gen up-enrichers test-enrichers-e2e test-insert-faults test-provenance test-exactly-once-schema audit-provenance lag-drill

help: ## Show this help
	@awk 'BEGIN {FS = ":.*## "} /^[a-z0-9-]+:.*## / {printf "  %-22s %s\n", $$1, $$2}' $(MAKEFILE_LIST)

up: ## Start the full stack and wait until it is healthy
	$(COMPOSE) up -d --wait --build

up-enrichers: ## `up` plus the enrichers demo: a NetBox test double, netbox_device/netbox_interface/customer on
	$(COMPOSE) -f deploy/docker/enrichers-demo.yaml up -d --wait --build

down: ## Stop the stack and delete its containers, networks and volumes
	$(COMPOSE) down -v --remove-orphans

smoke: up ## Start the stack, then check flows reach ClickHouse with the pinned insert settings (leaves it running)
	tests/smoke_clickhouse.sh settings
	tests/smoke.sh

test: ## Unit-level checks that need no running stack
	tests/smoke_connect.sh
	tests/security_docker.sh static
	tests/enrichment_check.sh
	@if [ -f tests/dashboards_static.py ]; then python3 tests/dashboards_static.py; fi
	python3 tests/sampling_error.py --static
	python3 generator/flowgen.py --selftest
	python3 tests/eo_lib.py --selftest
	python3 tests/connect_watch_selftest.py
	python3 -I tests/k8s/selftest.py
	python3 tests/insert_faults_selftest.py
	python3 tests/insert_overlaps_selftest.py
	python3 tests/alert_watch_selftest.py
	tests/loadtest_static.sh
	cd enrichers/build/connect && go test -count=1 ./golden/ ./flow/
	tests/connect_patches.sh
	cd enrichers/build/bento && go test -count=1 -run TestBentoForms ./flow/
	tests/site_check.sh
	tests/doc_markers.sh --selftest
	tests/doc_markers.sh
	python3 tests/provenance.py --static
	tests/migrations_mv_alter.sh
	python3 tests/migrate_runner.py
	tests/sink_generation.sh static
	tests/verify_rollups.sh static
	tests/replay_offsets.sh static
	tests/rebuild_tables.sh static
	python3 tests/retention_static.py
	python3 tests/query_lanes_static.py
	python3 tests/enrich_metric_labels.py
	python3 tests/kind_wait_test.py

check: ## Every test target that needs no stack or cluster (what CI runs on each push: ci/run.sh check)
	ci/run.sh check

test-release: ## Release record is consistent: VERSION = chart version/appVersion, CHANGELOG entry, CI config
	tests/release_check.sh

connect-image: ## Build sanzu-connect:<VERSION>, Redpanda Connect with the Sanzu enrichers (enrichers/build/)
	DOCKER_BUILDKIT=1 docker build --target connect -t sanzu-connect:$(SANZU_VERSION) -f enrichers/build/Dockerfile enrichers

enrichers-gen: ## Write everything derived from the enrichers: imports, YAML, migrations, docs, env, Compose, Helm values (needs Go)
	cd enrichers && go run ./cmd/sanzu-enrich gen

test-enrichers: ## Enricher checks without a stack: Go vet/test -race, licences, broken sources, hit-path gate, a new enricher's Go checks
	tests/enrichers_unit.sh
	tests/enrichers_license.sh
	tests/licences_image.sh
	tests/enrichers_degraded.sh
	tests/enrichers_gate.sh
	tests/enrichers_newcomer.sh quick

test-sink-property: ## The exactly-once sink's property tests at full size under -race, no time budget (~30-60 min)
	tests/sink_property.sh

test-enrichers-newcomer: ## make check of a throwaway copy with a newly scaffolded and generated enricher (~10 min)
	tests/enrichers_newcomer.sh full

test-enrichers-e2e: up ## Start the stack, then check the enrichers end to end with a NetBox test double: columns, flags, outage, snapshot, 0 DLQ
	tests/enrichers_e2e.sh

enrich-data: ## Compile connect/data sources into connect/data/gen (restart Connect after)
	connect/data/build

test-enrichment: ## Enrichment checks without a stack (data in sync, tools, N1 independence)
	tests/enrichment_check.sh

test-enrichment-degraded: ## Missing/corrupt data file per processor: flows flagged, never errored or sent to the DLQ
	tests/enrichment_degraded.sh

test-enrichment-e2e: up ## Start the stack, then check fixture flows are enriched end to end
	tests/enrichment_e2e.sh

bench-enrichment: ## Enrichment throughput in the Sanzu Connect image (warns below ENRICH_BENCH_MIN)
	tests/enrichment_bench.sh

bench-loadtest: ## Load test B: loader -> Kafka -> Connect -> ClickHouse, report in loadtest/results (LOADTEST_RATE, LOADTEST_DURATION, ...; see loadtest/README.md)
	loadtest/run.sh

lag-drill: ## Kafka lag drill: throttle, stop and recover Connect until Kafka deletes unread records; check the ops alerts (~1 h; replaces this checkout's stack, down -v like make down; not in the suite; docs/benchmarks/lag-drill.md)
	tests/lag_drill.sh

test-rollups: up ## Start the stack, then check the rollup tables (leaves it running)
	tests/rollups.sh

test-insert-dlq: up ## Start the stack, then check rows ClickHouse rejects go to flows-dlq (rest stored, no endless retry; ClickHouse down => no DLQ), and undecodable records (both CONNECT_PIPELINE forms, both delivery modes)
	tests/insert_dlq.sh
	tests/decode_dlq.sh

dlq-replay: ## Inspect/re-send flows-dlq on the running stack, e.g. ARGS="--dry-run --class insert:469" (docs/dlq-replay.md)
	docker run --rm --network "$(or $(shell sed -n 's/^COMPOSE_PROJECT_NAME=//p' .env 2>/dev/null),docker)_default" \
		-e SANZU_DELIVERY -e CLICKHOUSE_URLS -e CLICKHOUSE_USER -e CLICKHOUSE_PASSWORD -v "$(CURDIR)/connect:/connect:ro" --entrypoint sh sanzu-connect:$(SANZU_VERSION) /connect/dlq/replay.sh $(ARGS)

.PHONY: test-eo-faults test-eo-2shard test-eo-shard-down test-handover-load
test-insert-faults: up ## Start the stack, then the at-least-once control of the fault matrix: nothing missing, rollups = raw, duplicates reported (~6 min; docs/benchmarks/insert-faults.md)
	SANZU_DELIVERY=at-least-once python3 tests/insert_faults.py

test-eo-faults: up ## Start the stack, then the exactly-once fault matrix: nothing missing, no duplicate in raw or the rollups, provenance 0/0 (~1.5 to 2.5 h; docs/benchmarks/insert-faults.md)
	SANZU_DELIVERY=exactly-once python3 tests/insert_faults.py

test-eo-2shard: ## Recreate the stack as 2 shards x 2 replicas, run retry-block, connect-kill, rebalance-stall, group-reset and the shard balance, then remove it (~25 min)
	$(COMPOSE) down -v
	$(COMPOSE) -f deploy/docker/compose.2shard.yaml up -d --wait --build
	SANZU_SHARDS=2 SANZU_DELIVERY=exactly-once FAULTS="retry-block connect-kill rebalance-stall group-reset" python3 tests/insert_faults.py; rc=$$?; \
		$(COMPOSE) -f deploy/docker/compose.2shard.yaml down -v; exit $$rc

test-eo-shard-down: ## Recreate the stack as 2 shards x 2 replicas, stop shard 2 for longer than the deduplication records live (SHARD_DOWN_S, default 65 min), then remove it (~1.5 h)
	$(COMPOSE) down -v
	$(COMPOSE) -f deploy/docker/compose.2shard.yaml up -d --wait --build
	SANZU_SHARDS=2 SANZU_DELIVERY=exactly-once FAULTS=shard-down python3 tests/insert_faults.py; rc=$$?; \
		$(COMPOSE) -f deploy/docker/compose.2shard.yaml down -v; exit $$rc

test-handover-load: ## Recreate the stack, 8000 rows/s with a second Connect that keeps joining and leaving, count tokens two Connects used; once per HANDOVER_FSYNC value (default "0 1", about 30 min each), then remove it
	rc=0; for m in $${HANDOVER_FSYNC:-0 1}; do \
		$(COMPOSE) down -v --remove-orphans && $(COMPOSE) up -d --wait --build && LOADTEST_FSYNC=$$m python3 tests/handover_load.py || rc=1; \
	done; $(COMPOSE) down -v --remove-orphans; exit $$rc

test-provenance: up ## Start the stack, then check every stored flow names its flows-raw record and the provenance audit finds injected duplicates and gaps (leaves it running)
	python3 tests/provenance.py

test-exactly-once-schema: up ## Start the stack, then check the exactly-once schema: prov_units projection, dedup window, sharding key, scheduled provenance duplicate check and its alert (leaves it running)
	tests/exactly_once_schema.sh

.PHONY: test-provenance-cross-shard
test-provenance-cross-shard: ## The provenance check over all shards (migration 0220) on three servers in one throwaway container (SLOW=1: also lagging replicas, +6 min)
	tests/provenance_cross_shard.sh

.PHONY: test-migrate-2shard
test-migrate-2shard: ## Needs Docker, NOT run by make test/check: migrate.sh on 2 shards x 2 replicas in its own Compose project (the old runner shows the defect, the new one fixes it); tests/migrate_2shard.sh --help
	tests/migrate_2shard.sh

.PHONY: test-sink-generation
test-sink-generation: up ## Start the stack, then check sanzu.sink_generation and clickhouse/raise_generation.sh: refusals, raise, a replica that does not follow (stops and restarts Connect; leaves the stack running)
	tests/sink_generation.sh live

.PHONY: test-verify-rollups
test-verify-rollups: up ## Start the stack, then check clickhouse/verify_rollups.sh: equal rows, one planted difference per kind of table, a replica down (leaves the stack running)
	tests/verify_rollups.sh live

audit-provenance: ## Provenance audit of the running Docker stack: duplicate rows and missing flows-raw offsets, e.g. ARGS="--from 2026-12-07T00:00:00Z --to 2026-12-08T00:00:00Z" (docs/schema.md#audit)
	python3 clickhouse/audit/provenance.py --docker $(ARGS)

test-dlq-replay: up ## Start the stack, then check DLQ replay: dry run, exact row counts after the fix, no duplicates on re-runs
	tests/dlq_replay.sh

test-flowgen: up ## Start the stack, then check sFlow, NetFlow v9 and IPFIX flows arrive with exporter, sampling rate, interfaces and enrichment
	python3 tests/flowgen_e2e.py

GOFLOW2_IMAGE ?= sanzu-goflow2:$(SANZU_VERSION)
goflow2-image: ## Build sanzu-goflow2:<VERSION> (or GOFLOW2_IMAGE=...), goflow2 v2.2.7 + the Kafka producer patch (goflow2/build/)
	DOCKER_BUILDKIT=1 docker build --build-context licences=enrichers/licences -t $(GOFLOW2_IMAGE) goflow2/build

test-udp-loss: up ## Start the stack, then flood goflow2 and check the kernel UDP drop metric rises (leaves it running)
	tests/udp_loss.sh

test-security: up ## Start the stack, then check ports bind to loopback, query-log TTL, ClickHouse read users (leaves it running)
	tests/security_docker.sh live

test-dashboards: up ## Start the stack, wait for rollup rows, then check the dashboards live
	python3 tests/dashboards.py

test-dashboards-boundary: up ## Start the stack, then check the Count (boundary) filter totals and 60 s res bucketing on synthetic rows
	python3 tests/dashboards_boundary.py

test-sampling-error: up ## Start the stack, then check the sampling error (±% at 95 %) panels against the formula on synthetic rows
	python3 tests/sampling_error.py --live

test-distinct-sketch: up ## Start the stack, then check the distinct-address sketch tables (flows_distinct_5m/1h) against uniqExact on both replicas (docs/benchmarks/distinct-sketch.md)
	python3 tests/distinct_sketch.py

test-tiered-retention: up ## Start the stack, then check raw flows move hot -> cold (sanzu_tiered, migration 0213) with raw = rollups before and after every move (docs/benchmarks/tiered-retention.md)
	python3 tests/tiered_retention.py

test-query-cache: up ## Start the stack, then check the query lanes (grafana / grafana_forensics limits and constraints) and that a cached dashboard answer is never older than the 60 s TTL (docs/benchmarks/query-lanes.md)
	python3 tests/query_cache.py

test-monitoring: ## Check Prometheus targets, tier series and dashboard panels (needs a running stack; does not start it)
	python3 tests/monitoring.py
	python3 tests/monitoring_dashboard.py --live
	python3 tests/operations_dashboard.py --live

test-monitoring-rules: ## promtool config check + rule unit tests, dashboard static check (no stack needed)
	tests/monitoring_rules.sh

test-helm: ## Helm chart checks, no cluster: lint, render, kubeconform (+ operator CRDs), assertions
	tests/helm/run.sh

helm-kind: ## Install the chart on a throwaway kind cluster, kill one pod per tier, check no acked data lost (slow; not in the suite)
	tests/helm_kind.sh

ps: ## List the stack's containers
	$(COMPOSE) ps -a

logs: ## Follow logs (SERVICE=name to pick one)
	$(COMPOSE) logs -f --tail=100 $(SERVICE)

.PHONY: test-site
test-site: ## Docs site check: links, anchors, metadata, search index, release notes (no stack)
	tests/site_check.sh
