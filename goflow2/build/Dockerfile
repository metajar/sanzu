# Sanzu build of goflow2 v2.2.7 (BSD-3-Clause): upstream plus the Kafka producer patch in patches/
# (producer flags + drop counter, and IBM/sarama v1.62.0 instead of Shopify/sarama v1.38.1).
# See goflow2/README.md, "Producer". `make goflow2-image` builds sanzu-goflow2:<version>.
# The base images are pinned by tag and digest. The source is the upstream tag, and its commit is verified.

# The image's licences label; the build fails unless it is what the licence index gives.
ARG IMAGE_LICENSES="Apache-2.0 AND BSD-2-Clause AND BSD-3-Clause AND ISC AND MIT AND MPL-2.0"
# The final stage's base image, and the Sanzu release tag (= VERSION): /licenses/README.txt names both.
ARG BASE_IMAGE=alpine:3.20@sha256:d9e853e87e55526f6b2917df91a2115c36dd7c696a35be12163d44e6e2a4b6bc
ARG SANZU_RELEASE=v0.2.1

FROM golang:1.27.4-bookworm@sha256:ce59b41415e2524ae99926fe1f37ce48ba8c194dcbd2a56a65436cdcefa2bd34 AS build
ARG GOFLOW2_TAG=v2.2.7
# v2.2.7 is an annotated tag: this is the commit it points to (git rev-parse v2.2.7^{commit}).
ARG GOFLOW2_COMMIT=74af41bea8baddeac1e710acb5441a3e5896b68a
ENV GOTOOLCHAIN=local GOFLAGS=-buildvcs=false CGO_ENABLED=0
WORKDIR /src
RUN git clone --quiet --branch "${GOFLOW2_TAG}" https://github.com/netsampler/goflow2 . \
 && test "$(git rev-parse HEAD)" = "${GOFLOW2_COMMIT}" \
 || { echo "goflow2 ${GOFLOW2_TAG} is not commit ${GOFLOW2_COMMIT}" >&2; exit 1; }
COPY patches/ /patches/
RUN for p in /patches/*.patch; do git apply --index "$p" || exit 1; done
RUN go mod download
# The patch brings its own tests (a broker restart against a mock broker): a build that does not
# ride out the restart fails here.
RUN go vet ./transport/kafka/ && go test -count=1 -timeout 120s ./transport/kafka/
# Licence texts of everything linked, into /licenses (enrichers/licences, the named build context
# "licences": `make goflow2-image`). Collected from the sources as they are built, then compared
# with the binary.
ARG IMAGE_LICENSES
ARG SANZU_RELEASE
COPY --from=licences . /licences-tool/
RUN cd /licences-tool && go build -o /usr/local/bin/licences . \
 && cd /src \
 && licences collect -config /licences-tool/goflow2.json -out /licenses ./cmd/goflow2 \
 && go build -trimpath -ldflags "-s -w" -o /goflow2 cmd/goflow2/main.go \
 && licences check -index /licenses/INDEX.tsv -binary /goflow2 -label "${IMAGE_LICENSES}" \
 && grep -q "^github.com/netsampler/goflow2/v2	${GOFLOW2_TAG}	" /licenses/INDEX.tsv \
 && NAME=sanzu-goflow2 RELEASE="${SANZU_RELEASE}" SOURCE="directory goflow2/build (the upstream tag and patches/)" \
    UPSTREAM="This image is goflow2 ${GOFLOW2_TAG} (https://github.com/netsampler/goflow2, commit ${GOFLOW2_COMMIT})." \
    sh /licences-tool/readme.sh head /licenses/INDEX.tsv /patches >/licenses/README.txt \
 && mkdir /licenses/base && cp /licences-tool/base/goflow2/* /usr/share/common-licenses/GPL-2 \
      /usr/share/common-licenses/Apache-2.0 /usr/share/common-licenses/MPL-2.0 /licenses/base/ \
 && chmod -R a-w,a+rX /licenses

# Same user as upstream's image: `adduser -S -D -H -h / flow` = uid 100, gid 65533 (podSecurity.goflow2 in the chart).
FROM ${BASE_IMAGE}
ARG BASE_IMAGE
ARG GOFLOW2_COMMIT=74af41bea8baddeac1e710acb5441a3e5896b68a
ARG IMAGE_LICENSES
LABEL org.opencontainers.image.title="sanzu-goflow2" \
      org.opencontainers.image.description="goflow2 v2.2.7 with a Kafka producer that rides out broker restarts" \
      org.opencontainers.image.licenses="${IMAGE_LICENSES}" \
      org.opencontainers.image.source="https://github.com/metajar/sanzu" \
      org.opencontainers.image.base.name="github.com/netsampler/goflow2@${GOFLOW2_COMMIT}"
RUN adduser -S -D -H -h / flow
COPY --from=build /licenses /licenses
RUN --mount=type=bind,from=build,source=/licences-tool/readme.sh,target=/tmp/readme.sh \
    sh /tmp/readme.sh base "${BASE_IMAGE}" >>/licenses/README.txt && chmod a-w /licenses # COPY makes it 755
USER flow
COPY --from=build /goflow2 /
ENTRYPOINT ["./goflow2"]
