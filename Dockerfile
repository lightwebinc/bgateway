#
# Multi-stage Dockerfile for bgateway. Produces every command (bgw-router,
# bgw-pub, bgw-link, bgw-site, bgw-dissect, bgw-bench) as a static, pure-Go binary
# under /usr/local/bin on a distroless nonroot base.
#
# The image is CGO_ENABLED=0, so it carries the default and decred ECDSA
# backends only. The native BSV node backend (-backend bdk) needs cgo and
# GoBDK's prebuilt library; build it on the host with -tags bdk.
#
# Modules come from the public Go module proxy; every dependency, bcommon and
# shard-common included, is published there.
#
# No ENV defaults are baked in: every command is configured by flags, so pass
# the command and its flags as the container command. There is no ENTRYPOINT,
# because the image carries five commands; the default command prints the
# router's usage. See docs/configuration.md and docs/examples.md.

# The builder runs on the build machine's own platform and cross-compiles to
# the target's, so an arm64 image needs no emulation.
FROM --platform=$BUILDPLATFORM ghcr.io/lightwebinc/mirror/golang:1.27-alpine@sha256:c17e914e455e30cd311e75543dfd07947c6b9a361af4c43a258cb3a73778cd99 AS builder
RUN apk add --no-cache git ca-certificates
WORKDIR /src

COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod \
    go mod download

COPY . .
# The platform BuildKit is building for. Declared without a value: a
# default here would replace BuildKit's value, and every platform's image
# would carry binaries for the default architecture.
ARG TARGETOS
ARG TARGETARCH
ARG TARGETPLATFORM
# What every command prints for -version. The build context carries no
# .git, so the commit is known only when it is passed in.
ARG VERSION=dev
ARG COMMIT=
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    set -eux; \
    mkdir -p /out; \
    CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} GOFLAGS=-mod=readonly \
      go build -trimpath -buildvcs=false \
        -ldflags "-s -w -X github.com/lightwebinc/bgateway/internal/version.Version=${VERSION} -X github.com/lightwebinc/bgateway/internal/version.Commit=${COMMIT}" \
        -o /out/ ./cmd/...

# Refuse an image whose binaries are not for its platform: each one's ELF
# machine (bytes 18-19) must match TARGETPLATFORM, read apart from the
# TARGETARCH the build used.
RUN set -eu; \
    case "${TARGETPLATFORM}" in linux/amd64*) want='3e 00';; linux/arm64*) want='b7 00';; \
      *) echo "unsupported TARGETPLATFORM '${TARGETPLATFORM}'" >&2; exit 1;; esac; \
    for b in /out/*; do \
      got=$(od -An -tx1 -j18 -N2 "$b" | xargs); \
      [ "$got" = "$want" ] || { echo "$b: ELF machine '$got', want '$want' for ${TARGETPLATFORM}" >&2; exit 1; }; \
    done

FROM gcr.io/distroless/static:nonroot@sha256:8ce6dd87e9823c5b48dcfb2c8604714ccb351ce59607327bcc4957448da279b5
ARG VERSION=dev
LABEL org.opencontainers.image.title="bgateway" \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.licenses="Apache-2.0"
USER nonroot:nonroot
WORKDIR /home/nonroot
COPY --from=builder /out/ /usr/local/bin/

# The licenses travel with the image, not only with the source tree. The
# binaries above are statically linked, so they contain the code of every
# module in LICENSE-THIRD-PARTY and none of their license files. Apache-2.0
# section 4, MIT, BSD-3 and ISC all require their text to reach the
# recipient of a binary.
COPY LICENSE NOTICE LICENSE-THIRD-PARTY /usr/share/doc/bgateway/

# No port is exposed: bgw-router has no default listener (-listen, -metrics
# and -usage-listen are all given explicitly), and bgw-pub only dials.
CMD ["/usr/local/bin/bgw-router", "-h"]
