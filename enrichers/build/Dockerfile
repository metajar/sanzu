# Sanzu build of Redpanda Connect 4.121.0 (and of Bento 1.23.0, PRD E2).
# Context is enrichers/. Targets:
#   connect  (default) the runtime image: `make connect-image`, deploy/docker/connect.yaml
#   bento    the same with Bento, for the compatibility tests
#   license  fails if the Connect binary would link Redpanda Community License code
#            beyond the one allow-listed package (license-check.sh)
#   gotools  Go toolchain + sources, for `go vet` / `go test -race` without a local Go
# Base images are pinned by tag and digest; modules by the go.sum files.
# The Go version is the one Connect 4.121.0's go.mod requires.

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
RUN --mount=type=cache,target=/root/.cache/go-build cd build/connect \
 && go build -trimpath -tags timetzdata -ldflags "-s -w -X main.version=${VERSION}" \
      -o /out/redpanda-connect ./cmd/sanzu-connect

FROM deps AS bento-build
COPY build/bento/go.mod build/bento/go.sum build/bento/
RUN cd build/bento && go mod download
COPY . .
RUN --mount=type=cache,target=/root/.cache/go-build cd build/bento \
 && go build -trimpath -tags timetzdata -ldflags "-s -w" -o /out/bento ./cmd/sanzu-bento

# The stock redpandadata/connect image's contract: busybox (sh and wget, used by
# the health check and connect/dlq/replay.sh), CA roots, user connect 10001:10001
# with a home directory, a placeholder /connect.yaml, port 4195.
FROM busybox:1.38.0-glibc@sha256:99813cb178ace2cd9c6c53ee3bddef5d2f5708aa438335111d7a9e3c5e1aaebe AS base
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
LABEL org.opencontainers.image.title="sanzu-connect" \
      org.opencontainers.image.description="Redpanda Connect 4.121.0, Apache-2.0 components only, with the Sanzu enrichers"
COPY --from=connect-build /out/redpanda-connect /redpanda-connect
ENTRYPOINT ["/redpanda-connect"]
CMD ["run", "/connect.yaml"]
