# Release checklist

How to cut a Sanzu release. [`VERSION`](../VERSION) is the single source of truth for the
version; the Helm chart's `version` and `appVersion` must equal it (`make test-release`).
Versions follow semantic versioning: a schema change that needs a migration, a changed
`sanzu.flows` column or a renamed values key is at least a minor bump while on 0.x.

## Before

1. Start from `main` with a clean tree; CI (`.woodpecker.yaml`) is green on the commit to release,
   including the full-suite step. Without CI, run it by hand from a clean state:
   `make down && ci/run.sh suite`, then `make down`.
2. Run the slow checks that CI does not run:
   - `make helm-kind`: install on a throwaway kind cluster, kill one pod per tier, no acked data lost.
   - If Connect, its pipeline or processors, the ClickHouse schema or the image pins changed:
     `make bench-loadtest` on a quiet host (no other Sanzu stack: `docker ps | grep sanzu`) at a rate
     the shipped configuration sustains, and update the sizing table in
     [benchmarks/load-test-b.md](benchmarks/load-test-b.md#sizing), the `connect.resources` comment in
     `deploy/helm/sanzu/values.yaml` and [deploy/helm/README.md](../deploy/helm/README.md#sizing-and-scaling)
     if the per-core rate moved by more than about 10 %.
3. Check [versions.md](versions.md): every image pin there matches `deploy/docker/*.yaml`,
   `deploy/helm/sanzu/values.yaml` (`images:`) and the tests.

## Cut

4. Set the new version in `VERSION`, `deploy/helm/sanzu/Chart.yaml` `version` and `appVersion`.
5. In `CHANGELOG.md`, rename `## [Unreleased]` to `## [X.Y.Z] - YYYY-MM-DD`, add a fresh empty
   `## [Unreleased]` above it, and list Added / Changed / Fixed / Removed, every migration added, every
   values key changed or removed (with the upgrade step), and new known limitations.
6. `make test-release` and `make check` pass.
7. Commit (`release: X.Y.Z`), then tag the commit `vX.Y.Z` (annotated: `git tag -a vX.Y.Z -m X.Y.Z`)
   and push the tag. Only the release owner tags and pushes.
8. Package the chart from the tagged commit: `helm package deploy/helm/sanzu` gives
   `sanzu-X.Y.Z.tgz` (self-contained; `files/` symlinks are resolved). Publish it where the owner
   decides (no chart registry is chosen yet).

## After

9. Upgrade a test install from the previous release (`helm upgrade` with the previous values), following
   that release's upgrade guide ([0.1.1 to 0.2.0](upgrade-0.2.0.md)), and check
   the migrations Job completed, Connect rolled, and no rows went to `flows-dlq`
   (`SanzuDLQRateNonZero` silent). Migrations run as a pre-upgrade hook (since 0.1.1), so a release may add
   a column and start writing it; `make helm-kind` checks that order in its upgrade phase.
10. Record the release, its commit and the load-test numbers used for sizing in the release notes.

Not part of a release (owner decisions): no LICENSE file yet; no chart registry chosen.
