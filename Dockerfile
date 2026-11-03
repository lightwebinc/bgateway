# syntax=docker/dockerfile:1.28.0@sha256:bb22d9815c728170f72750f4e5b0d672e06176142e1d602c7e66c050100b7e5b
#
# Multi-stage Dockerfile for bgateway. Produces every command (bgw-router,
# bgw-pub, bgw-sink, bgw-dissect, bgw-bench, bgw-bca-mainnet) as a static,
# pure-Go binary under /usr/local/bin on a distroless nonroot base.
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
# because the image carries six commands; the default command prints the
# router's usage. See docs/configuration.md and docs/examples.md.

# The builder runs on the build machine's own platform and cross-compiles to
# the target's, so an arm64 image needs no emulation.
FROM --platform=$BUILDPLATFORM golang:1.27-alpine@sha256:d200d2dd76b03a99b52651fd1325aff7dcd35422c35c01bac56571b0507f3deb AS builder
RUN apk add --no-cache git ca-certificates
WORKDIR /src

COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod \
    go mod download

COPY . .
ARG TARGETOS=linux
ARG TARGETARCH=amd64
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    set -eux; \
    mkdir -p /out; \
    CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} GOFLAGS=-mod=readonly \
      go build -trimpath -buildvcs=false -ldflags "-s -w" -o /out/ ./cmd/...

FROM gcr.io/distroless/static:nonroot@sha256:25ac8f0c3b2334a9eb05452266bd4697864a8c8ef0ef71e5e6480d7f92868329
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
# section 4, MIT, BSD-3 and Open BSV all require their text to reach the
# recipient of a binary.
COPY LICENSE NOTICE LICENSE-THIRD-PARTY /usr/share/doc/bgateway/

# bgw-sink's default BEEF lane (9171), and the plane ingress port bgw-pub
# dials and `bgw-sink relay` listens on (8725). bgw-router has no default
# listener: -listen, -metrics and -usage-listen are all given explicitly.
EXPOSE 8725 9171
CMD ["/usr/local/bin/bgw-router", "-h"]
