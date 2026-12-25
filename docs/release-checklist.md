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
     Then `SANZU_KIND_FROM=v<previous release> make helm-kind`: the upgrade with the commands of the upgrade guide.
     Both must have run on the commit to release; an older record does not count.
   - If Connect, its pipeline or processors, the ClickHouse schema or the image pins changed:
     `make bench-loadtest` on a quiet host (no other Sanzu stack: `docker ps | grep sanzu`) at a rate
     the shipped configuration sustains, and update the sizing table in
     [benchmarks/load-test-b.md](benchmarks/load-test-b.md#sizing), the `connect.resources` comment in
     `deploy/helm/sanzu/values.yaml` and [deploy/helm/README.md](../deploy/helm/README.md#sizing-and-scaling)
     if the per-core rate moved by more than about 10 %.
3. Check [versions.md](versions.md): every image pin there matches `deploy/docker/*.yaml`,
   `deploy/helm/sanzu/values.yaml` (`images:`) and the tests.

## Cut

4. Set the new version in `VERSION`, `deploy/helm/sanzu/Chart.yaml` `version` and `appVersion`, and
   `ARG SANZU_RELEASE=vX.Y.Z` in `enrichers/build/Dockerfile` and `goflow2/build/Dockerfile`.
5. In `CHANGELOG.md`, rename `## [Unreleased]` to `## [X.Y.Z] - YYYY-MM-DD`, add a fresh empty
   `## [Unreleased]` above it, and list Added / Changed / Fixed / Removed, every migration added, every
   values key changed or removed (with the upgrade step), and new known limitations.
6. `make test-release` and `make check` pass.
7. Commit (`release: X.Y.Z`), then tag the commit `vX.Y.Z` (annotated: `git tag -a vX.Y.Z -m X.Y.Z`).
   **Push the tag only after step 9**, so that no public tag names images that cannot be pulled. Only the
   release owner tags, pushes and publishes.
8. Build the two Sanzu images from the tagged commit, with a clean tree, and push them. The chart pulls them by
   default under its `appVersion`; nobody can install the release without them.

   ```sh
   make connect-image goflow2-image
   V=$(cat VERSION)
   for i in sanzu-connect sanzu-goflow2; do docker tag $i:$V ghcr.io/metajar/$i:$V && docker push ghcr.io/metajar/$i:$V; done
   ```

   Both packages are public (checked on 2026-12-16); check that they still are. Record both digests.
9. **Check as a stranger, without any login:**
   - The published images carry their licence texts:
     `CONNECT_IMAGE=ghcr.io/metajar/sanzu-connect:$(cat VERSION) GOFLOW2_IMAGE=ghcr.io/metajar/sanzu-goflow2:$(cat VERSION) tests/licences_image.sh`
   - Pull every default image of the chart and of the Docker stack. `DOCKER_CONFIG` points to an empty directory, so
     no stored login is used. (The Docker stack builds its own `sanzu-*` images; they have no registry name and are
     left out.)

     ```sh
     { helm template x deploy/helm/sanzu --set connect.sampleData=true | sed -n 's/^ *image: *//p' | tr -d '"'
       docker compose --env-file .env -f deploy/docker/compose.yaml config --images
     } | grep -v '^sanzu-' | sort -u > images.txt; cat images.txt      # must list sanzu-connect and sanzu-goflow2 on ghcr.io
     E=$(mktemp -d); while read -r i; do DOCKER_CONFIG=$E docker pull -q "$i" || echo "FAIL $i"; done < images.txt; rm images.txt
     ```

   - Install the chart from the published images on a throwaway cluster that has none of them: no image loaded by
     hand, no `imagePullSecrets`, `images:` not set. Everything else may be small (`tests/helm/kind-values.yaml`).
     The chart refuses to render without enrichment data, so `connect.sampleData=true` is the one value that is always
     needed. Every pod becomes Ready and flows reach `sanzu.flows`.

     The kind run does this with `SANZU_KIND_PUBLISHED=1` (it builds and loads no image and sets no `images:`). Start it
     with no registry login on the host's kind node (the node has none unless you add one):

     ```sh
     SANZU_KIND_PUBLISHED=1 make helm-kind
     ```

   Any failure: do not push the tag.
10. Push the tag. Package the chart from the tagged commit: `helm package deploy/helm/sanzu` gives
    `sanzu-X.Y.Z.tgz` (self-contained; `files/` symlinks are resolved). Publish it where the owner
    decides (no chart registry is chosen yet).

## After

11. Upgrade a test install from the previous release (`helm upgrade` with the previous values), following
    that release's upgrade guide ([0.1.1 to 0.2.0](upgrade-0.2.0.md)), and check
    the migrations Job completed, Connect rolled, and no rows went to `flows-dlq`
    (`SanzuDLQRateNonZero` silent). Migrations run as a pre-upgrade hook (since 0.1.1), so a release may add
    a column and start writing it; `make helm-kind` checks that order in its upgrade phase.
12. Record the release, its commit, the image digests and the load-test numbers used for sizing in the release notes.

Not part of a release (owner decision): no chart registry chosen.
