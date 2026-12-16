# Sanzu build of Redpanda Connect 4.121.0 (and of Bento 1.23.0, PRD E2).
# Context is enrichers/. Targets:
#   connect  (default) the runtime image: `make connect-image`, deploy/docker/connect.yaml
#   bento    the same with Bento, for the compatibility tests
#   license  fails if the Connect binary would link Redpanda Community License code
#            beyond the one allow-listed package (license-check.sh)
#   gotools  Go toolchain + sources, for `go vet` / `go test -race` without a local Go
# Base images are pinned by tag and digest; modules by the go.sum files.
# The Go version is the one Connect 4.121.0's go.mod requires.

# The connect image's licences label; the build fails unless it is what the licence index gives.
ARG IMAGE_LICENSES="Apache-2.0 AND BSD-2-Clause AND BSD-3-Clause AND BSL-1.0 AND ISC AND LicenseRef-Creative-Commons AND LicenseRef-Redpanda-Community-License AND MIT AND MPL-2.0"
# The runtime base image, and the Sanzu release tag (= VERSION): /licenses/README.txt names both.
ARG BASE_IMAGE=busybox:1.38.0-glibc@sha256:99813cb178ace2cd9c6c53ee3bddef5d2f5708aa438335111d7a9e3c5e1aaebe
ARG SANZU_RELEASE=v0.2.0

FROM golang:1.27.4-bookworm@sha256:ce59b41415e2524ae99926fe1f37ce48ba8c194dcbd2a56a65436cdcefa2bd34 AS gotools
ENV GOTOOLCHAIN=local GOFLAGS=-buildvcs=false
WORKDIR /src
COPY . .

# Dependencies in their own layers, so a source change does not download them again.
FROM golang:1.27.4-bookworm@sha256:ce59b41415e2524ae99926fe1f37ce48ba8c194dcbd2a56a65436cdcefa2bd34 AS deps
ENV GOTOOLCHAIN=local GOFLAGS=-buildvcs=false CGO_ENABLED=0
WORKDIR /src
COPY go.mod go.su[m] ./
# The exactly-once core (replace => ../../sink in both build modules): stdlib only.
COPY sink/go.mod sink/

FROM deps AS connect-deps
COPY build/connect/go.mod build/connect/go.sum build/connect/
RUN cd build/connect && go mod download

FROM connect-deps AS license
COPY . .
# Connect is built with our patches (build/connect/patches): a patched copy of the
# module, and a go.mod that replaces the module with it. GOFLAGS makes every go
# command from here on (licence check, build) read that go.mod.
RUN sh build/connect/patches/apply.sh /opt/sanzu-mod
ENV GOFLAGS="-buildvcs=false -modfile=/opt/sanzu-mod/go.mod"
# Licence exception: the binary links one Redpanda Community License package,
# github.com/redpanda-data/connect/v4/internal/serviceaccount, which Connect's
# Apache-2.0 Kafka package imports. It is inert here (only Redpanda's enterprise
# CLI initialises it). Any other RCL package fails this stage (license-check.sh).
# The stock image, by comparison, links every enterprise component.
RUN cd build/connect && sh ../license-check.sh

FROM license AS connect-build
ARG VERSION=4.121.0-sanzu
# Licence texts of everything linked, into /licenses (licences/), from the sources as they are
# built (after any patch, same tags), then compared with the binary.
ARG IMAGE_LICENSES
ARG SANZU_RELEASE
# The tool is built without the flags of the build it examines (a -modfile is not its own).
RUN cd licences && GOFLAGS=-buildvcs=false go build -o /usr/local/bin/licences .
RUN --mount=type=cache,target=/root/.cache/go-build cd build/connect \
 && licences collect -config ../../licences/connect.json -out /licenses -tags timetzdata ./cmd/sanzu-connect \
 && go build -trimpath -tags timetzdata -ldflags "-s -w -X main.version=${VERSION}" \
      -o /out/redpanda-connect ./cmd/sanzu-connect \
 && licences check -index /licenses/INDEX.tsv -binary /out/redpanda-connect -label "${IMAGE_LICENSES}" \
 && commit=$(cd / && GOFLAGS=-buildvcs=false go mod download -json github.com/redpanda-data/connect/v4@v4.121.0 \
      | sed -n 's/.*"Hash": "\([0-9a-f]*\)".*/\1/p') \
 && { [ "${#commit}" = 40 ] || { echo "no commit for Connect in go mod download: ${commit}" >&2; false; }; } \
 && NAME=sanzu-connect RELEASE="${SANZU_RELEASE}" SOURCE="directory enrichers" \
    UPSTREAM="This image is Redpanda Connect 4.121.0 (https://github.com/redpanda-data/connect, commit ${commit}), built with the Sanzu enrichers." \
    sh ../../licences/readme.sh head /licenses/INDEX.tsv patches >/licenses/README.txt \
 && ca=/licenses/ca-certificates@$(dpkg-query -W -f='${Version}' ca-certificates) && mkdir "$ca" \
 && grep -q 'MPL-2.0' /usr/share/doc/ca-certificates/copyright \
 && cp /usr/share/doc/ca-certificates/copyright "$ca/copyright" \
 && printf '\nCA certificates\n---------------\n/etc/ssl/certs/ca-certificates.crt is the file of the Debian package %s\n(the CA list is Mozilla%s, MPL-2.0); its copyright file is in %s/.\n  https://snapshot.debian.org/package/ca-certificates/%s/\n' \
      "${ca#/licenses/ca-certificates@}" "'s" "${ca#/licenses/}" "${ca#/licenses/ca-certificates@}" >>/licenses/README.txt \
 && mkdir /licenses/base && cp /usr/share/common-licenses/GPL-2 /usr/share/common-licenses/LGPL-2.1 /licenses/base/ \
 && chmod -R a-w,a+rX /licenses

FROM deps AS bento-build
COPY build/bento/go.mod build/bento/go.sum build/bento/
RUN cd build/bento && go mod download
COPY . .
RUN --mount=type=cache,target=/root/.cache/go-build cd build/bento \
 && go build -trimpath -tags timetzdata -ldflags "-s -w" -o /out/bento ./cmd/sanzu-bento

# The stock redpandadata/connect image's contract: busybox (sh and wget, used by
# the health check and connect/dlq/replay.sh), CA roots, user connect 10001:10001
# with a home directory, a placeholder /connect.yaml, port 4195.
FROM ${BASE_IMAGE} AS base
COPY --from=deps /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
# /var/lib/sanzu-enrich: enricher snapshots (SnapshotDir).
RUN echo 'connect:x:10001:10001::/home/connect:/bin/sh' >>/etc/passwd \
 && mkdir -p /home/connect /var/lib/sanzu-enrich \
 && chown 10001:10001 /home/connect /var/lib/sanzu-enrich \
 && printf 'http:\n  enabled: true\nmetrics:\n  prometheus: {}\nlogger:\n  format: json\n' >/connect.yaml
EXPOSE 4195
USER 10001:10001

FROM base AS bento
COPY --from=bento-build /out/bento /bento
ENTRYPOINT ["/bento"]
CMD ["-c", "/connect.yaml"]

FROM base AS connect
ARG IMAGE_LICENSES
LABEL org.opencontainers.image.title="sanzu-connect" \
      org.opencontainers.image.licenses="${IMAGE_LICENSES}" \
      org.opencontainers.image.description="Redpanda Connect 4.121.0, Apache-2.0 components only, with the Sanzu enrichers"
ARG BASE_IMAGE
COPY --from=connect-build /licenses /licenses
# (root for this one step: the base stage has already set the user)
USER 0:0
RUN --mount=type=bind,from=connect-build,source=/src/licences/readme.sh,target=/tmp/readme.sh \
    sh /tmp/readme.sh base "${BASE_IMAGE}" >>/licenses/README.txt
USER 10001:10001
COPY --from=connect-build /out/redpanda-connect /redpanda-connect
ENTRYPOINT ["/redpanda-connect"]
CMD ["run", "/connect.yaml"]
