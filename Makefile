# Sanzu Docker stack. Ports and project name come from .env when present
# (written by the hub's .aitools/bin/setup-worktree); otherwise compose defaults apply.
COMPOSE_FILE_PATH := deploy/docker/compose.yaml
ENV_FILE_ARG := $(if $(wildcard .env),--env-file .env,)
COMPOSE := docker compose $(ENV_FILE_ARG) -f $(COMPOSE_FILE_PATH)

.DEFAULT_GOAL := help
.PHONY: help up down smoke test ps logs enrich-data test-enrichment enrichment-e2e bench-enrichment

help: ## Show this help
	@awk 'BEGIN {FS = ":.*## "} /^[a-z0-9-]+:.*## / {printf "  %-17s %s\n", $$1, $$2}' $(MAKEFILE_LIST)

up: ## Start the full stack and wait until it is healthy
	$(COMPOSE) up -d --wait

down: ## Stop the stack and delete its containers, networks and volumes
	$(COMPOSE) down -v --remove-orphans

smoke: up ## Start the stack, then check flows reach ClickHouse (leaves it running)
	tests/smoke.sh

test: ## Unit-level checks that need no running stack
	tests/smoke_connect.sh
	tests/enrichment_check.sh

enrich-data: ## Compile connect/data sources into connect/data/gen (restart Connect after)
	connect/data/build

test-enrichment: ## Enrichment checks without a stack (data in sync, tools, N1 independence)
	tests/enrichment_check.sh

enrichment-e2e: up ## Start the stack, then check fixture flows are enriched end to end
	tests/enrichment_e2e.sh

bench-enrichment: ## Enrichment throughput in the pinned Connect image (ENRICH_BENCH_MIN)
	tests/enrichment_bench.sh

ps: ## List the stack's containers
	$(COMPOSE) ps -a

logs: ## Follow logs (SERVICE=name to pick one)
	$(COMPOSE) logs -f --tail=100 $(SERVICE)
