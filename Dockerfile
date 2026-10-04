# syntax=docker/dockerfile:1.27.1@sha256:4edf897a3ffa55b89f906fc8cc78afdb3f1834cc9c7083565e611a8a7d5fe99e
#
# Multi-stage Dockerfile for bgateway. Produces every command (bgw-router,
# bgw-pub, bgw-sink, bgw-bench, bgw-bca-mainnet) as a static, pure-Go binary
# under /usr/local/bin on a distroless nonroot base.
#
# The image is CGO_ENABLED=0, so it carries the default and decred ECDSA
# backends only. The native BSV node backend (-backend bdk) needs cgo and
# GoBDK's prebuilt library; build it on the host with -tags bdk.
#
# Modules come from GOPROXY (the public proxy by default). `make docker-build`
# builds with no network instead: it copies the modules this repository needs
# out of the host's warm module cache into a local file proxy and passes it as
# the named build context `gomodproxy`, which replaces the empty stage below.
#
# No ENV defaults are baked in: every command is configured by flags, so pass
# the command and its flags as the container command. There is no ENTRYPOINT,
# because the image carries five commands; the default command prints the
# router's usage. See docs/configuration.md and docs/examples.md.

# Empty unless `--build-context gomodproxy=<dir>` supplies a file proxy.
FROM scratch AS gomodproxy

FROM golang:1.27-alpine@sha256:cf6fca6641884b8433441b2b0652976f975e1d0fdd26d177eaaf8596087f3125 AS builder
RUN apk add --no-cache git ca-certificates
WORKDIR /src

ARG GOPROXY=https://proxy.golang.org,direct
COPY go.mod go.sum ./
RUN --mount=type=bind,from=gomodproxy,target=/gomodproxy \
    --mount=type=cache,target=/go/pkg/mod \
    set -eux; \
    if [ -d /gomodproxy/github.com ]; then \
      export GOPROXY=file:///gomodproxy GOSUMDB=off; \
    fi; \
    go mod download

COPY . .
ARG TARGETOS=linux
ARG TARGETARCH=amd64
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    set -eux; \
    mkdir -p /out; \
    CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} GOFLAGS=-mod=readonly GOPROXY=off \
      go build -trimpath -buildvcs=false -ldflags "-s -w" -o /out/ ./cmd/...

FROM gcr.io/distroless/static:nonroot@sha256:f7f8f729987ad0fdf6b05eeeae94b26e6a0f613bdf46feea7fc40f7bd72953e6
ARG VERSION=dev
LABEL org.opencontainers.image.title="bgateway" \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.licenses="Apache-2.0"
USER nonroot:nonroot
WORKDIR /home/nonroot
COPY --from=builder /out/ /usr/local/bin/

# The licences travel with the image, not only with the source tree. The
# binaries above are statically linked, so they contain the code of every
# module in LICENSE-THIRD-PARTY and none of their licence files. Apache-2.0
# section 4, MIT, BSD-3 and Open BSV all require their text to reach the
# recipient of a binary.
COPY LICENSE NOTICE LICENSE-THIRD-PARTY /usr/share/doc/bgateway/

# bgw-sink's default BEEF lane (9171), and the plane ingress port bgw-pub
# dials and `bgw-sink relay` listens on (8725). bgw-router has no default
# listener: -listen, -metrics and -usage-listen are all given explicitly.
EXPOSE 8725 9171
CMD ["/usr/local/bin/bgw-router", "-h"]
