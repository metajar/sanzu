# The NetBox test double (enrichers/netbox/netboxtest) for the Docker enrichers demo and the load
# test. NOT NetBox, and never for production. Context is enrichers/. Same pinned images as
# enrichers/build/Dockerfile (docs/versions.md).
FROM golang:1.27.4-bookworm@sha256:ce59b41415e2524ae99926fe1f37ce48ba8c194dcbd2a56a65436cdcefa2bd34 AS build
ENV GOTOOLCHAIN=local GOFLAGS=-buildvcs=false CGO_ENABLED=0
WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/root/.cache/go-build go build -trimpath -ldflags "-s -w" -o /out/netbox-double ./netbox/cmd/netbox-double

FROM busybox:1.38.0-glibc@sha256:99813cb178ace2cd9c6c53ee3bddef5d2f5708aa438335111d7a9e3c5e1aaebe
COPY --from=build /out/netbox-double /netbox-double
USER 65534:65534
EXPOSE 8000
ENTRYPOINT ["/netbox-double"]
