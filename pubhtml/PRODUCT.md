# Product

<!-- impeccable:product-schema 1 -->

> Written by the docs-site task lead on 2026-12-08 without an interview: the owner's standing
> instruction for this run is "never ask the user; decide and record". Every fact below comes from
> the docs-site plan (`.orchestrator/plans/docs-site.md`) or the repo; lines marked *(inferred)* are
> the lead's reading of that brief, not confirmed answers.

## Platform

web

## Stack

Plain static HTML, CSS and vanilla JS with no build step and no framework (pinned by the brief).
Self-hosted assets only: no CDN, web-font or analytics requests; the folder must work offline.
Served by nginx in a Docker image deployed with Dokploy at `sanzu.henrynetworks.com`.
Maintenance scripts (`pubhtml/tools/`) regenerate shared chrome, the search index and the sitemap;
their output is committed.

## Users

- **Primary:** an engineer or operator who knows roughly what a router is but not what NetFlow,
  Kafka or ClickHouse are, arriving to learn what Sanzu does and whether to run it. They read at a
  desk, often with the repo open in another window. *(inferred from "bring someone in that knows
  very little")*
- **Secondary:** the network engineers who run Sanzu (PRD section 4: internal, single tenant) and
  need reference material: Helm values, alerts and what to do about them, schema columns, sizing.

## Product Purpose

Sanzu is a self-hosted NetFlow/IPFIX/sFlow pipeline assembled from open-source parts: goflow2
collects, Kafka buffers, Redpanda Connect decodes and enriches, replicated ClickHouse stores raw
flows and rollups, Grafana shows them, Prometheus watches every tier. The docs site teaches the
concepts from zero, explains the architecture, gets a reader running the Docker stack, and serves
as the operating and reference manual. Success: a newcomer can explain the life of one flow and run
the stack; an operator finds an alert's meaning or a value's default in seconds.

## Positioning

No custom services in v1: the repo is configuration, SQL, pipelines, dashboards and deployment
manifests around stock components, each one replaceable (Bento exit path for Connect). The name is
the Sanzu River (三途の川), the river of three crossings: every flow crosses it from the network to
the dashboards.

## Operating Context

Readers arrive from the GitHub repo (https://github.com/metajar/sanzu) or a direct link. Source of
truth is the repo: `README.md`, `CHANGELOG.md`, `docs/` (PRD, schema, rollups, enrichment,
onboarding, benchmarks, versions, release checklist) and `deploy/helm/README.md`. The site links
back to the source file for every claim a reader may want to verify.

## Capabilities and Constraints

- Four releases: 0.1.0 (2026-12-05), 0.1.1 (2026-12-08), 0.2.0 (2026-12-24) and 0.2.1 (2026-12-24), the current one; 0.1.0 and 0.1.1 were for an internal pilot. The site documents the current release (`documents_version` in `tools/site.json`).
- License: Apache License 2.0 (`LICENSE`), stated in the footer and on the project page.
- Measured numbers come only from `docs/benchmarks/` and `CHANGELOG.md`, with their conditions; anything
  above the measured range is labeled extrapolated.
- Pages must be readable with JavaScript off; search, theme toggle and copy buttons enhance.
- Light and dark themes (prefers-color-scheme plus a toggle), mobile layout, keyboard access.

## Brand Commitments

- Name: Sanzu. Logo assets: `docs/assets/sanzu-mark.svg`, `sanzu-logo-light.svg`,
  `sanzu-logo-dark.svg` (three river lines in mint `#8ef0de`, cyan `#4cc3e6`, blue `#3a86e0` with
  three white crossing points on a navy-to-teal ground `#0b2540` → `#145a7a`). Use them as they are.
- Voice: plain, exact, unhyped; the repo's own docs are the model (short sentences, real file
  names, numbers with their conditions). *(inferred from the repo's docs)*

## Evidence on Hand

Real: the changelog, the PRD, the load test B report with its sizing table, the pinned versions
list, alert rules, the schema. Absent and not to be fabricated: users or customers, testimonials,
a license, performance numbers beyond the reports, a hosted demo, screenshots of the Grafana
dashboards (none are committed).

## Product Principles

1. Teach, then reference: every concept is explained before it is used.
2. True to the repo: no feature, flag, value or number that the source does not contain; link the source.
3. Measured versus extrapolated is always visible.
4. Boring to operate: the site itself is static files and one nginx container.

## Accessibility & Inclusion

WCAG 2.2 AA contrast in both themes, landmarks, skip link, visible focus, alt text for every
diagram, full keyboard use, respects `prefers-reduced-motion`. *(inferred from the brief)*
