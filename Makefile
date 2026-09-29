GO ?= go
export GOWORK := off
# The module cache is warm; nothing is fetched.
export GOPROXY ?= off
export GOFLAGS ?= -mod=mod

# How long each Fuzz target runs under `make fuzz`.
FUZZTIME ?= 30s

.PHONY: all test test-race vet bench bench-quick test-bdk fuzz \
	docker-build docker-smoke docker-modproxy licences licences-update

# The container image, tagged locally. Nothing here pushes it.
IMAGE   ?= bgateway
VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
# A file proxy of the modules this repository needs, copied from the host's
# module cache so `docker build` fetches nothing. It lives outside the
# repository, so no tool walking the tree sees the modules' sources.
MODPROXY ?= $(or $(XDG_CACHE_HOME),$(HOME)/.cache)/bgateway/docker-modproxy
HOST_GOMODCACHE := $(shell $(GO) env GOMODCACHE)

all: vet test

test:
	$(GO) test ./...

test-race:
	$(GO) test -race ./...

vet:
	$(GO) vet ./...

bench:
	$(GO) test -run '^$$' -bench . -benchmem ./...

# The recorded benchmark run (bench/run.sh), quick mode: -benchtime 1s -count 3.
bench-quick:
	bench/run.sh -quick

# The native BSV node secp256k1 backend (cgo, linux/darwin amd64/arm64).
test-bdk:
	$(GO) test -tags bdk ./internal/backends/...

# Every Fuzz target in the module, one at a time (go test -fuzz takes one
# target per package run), each for FUZZTIME. Targets are found by name, so a
# new Fuzz function is picked up without editing this file.
fuzz:
	@set -e; \
	for pkg in $$($(GO) list ./...); do \
	  dir=$$($(GO) list -f '{{.Dir}}' $$pkg); \
	  for fn in $$(grep -ho '^func Fuzz[A-Za-z0-9_]*' $$dir/*_test.go 2>/dev/null | sed 's/^func //'); do \
	    echo ">> $$pkg $$fn ($(FUZZTIME))"; \
	    $(GO) test -run '^$$' -fuzz "^$$fn$$" -fuzztime $(FUZZTIME) $$pkg; \
	  done; \
	done

# The local file proxy the image build reads its modules from: only the
# modules this repository needs, copied out of the host's warm module cache
# (GOPROXY=file://...), so the build context stays small and nothing is
# fetched from the network.
docker-modproxy:
	@if [ -d $(MODPROXY) ]; then GOMODCACHE=$(MODPROXY) $(GO) clean -modcache; fi
	GOMODCACHE=$(MODPROXY) GOPROXY=file://$(HOST_GOMODCACHE)/cache/download GOSUMDB=off \
	  $(GO) mod download

# The container image (every command, pure Go, distroless nonroot), built
# from the local file proxy above. Tagged $(IMAGE):$(VERSION) and
# $(IMAGE):latest locally; never pushed.
docker-build: docker-modproxy
	docker build --build-context gomodproxy=$(MODPROXY)/cache/download \
	  --build-arg VERSION=$(VERSION) -t $(IMAGE):$(VERSION) -t $(IMAGE):latest .

# bgw-sink, the relay and bgw-pub in three containers on a private Docker
# network: a publisher's batches delivered, verified (spv-anyroot) and joined
# into a report. Local only.
docker-smoke:
	scripts/docker-smoke.sh $(IMAGE):latest

# LICENSE-THIRD-PARTY is generated from what the binaries link.
licences:
	python3 scripts/gen-third-party-licenses.py . --check

licences-update:
	python3 scripts/gen-third-party-licenses.py .
