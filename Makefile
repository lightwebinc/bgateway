GO ?= go
export GOWORK := off

# How long each Fuzz target runs under `make fuzz`.
FUZZTIME ?= 30s

.PHONY: all test test-race vet bench bench-quick test-bdk fuzz \
	docker-build docker-smoke licenses licenses-update licences licences-update

# The container image, tagged locally. Nothing here pushes it.
IMAGE   ?= bgateway
VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
COMMIT  ?= $(shell git rev-parse HEAD 2>/dev/null)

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

# The container image (every command, pure Go, distroless nonroot), with its
# modules from the public proxy. Tagged $(IMAGE):$(VERSION) and
# $(IMAGE):latest locally; never pushed.
docker-build:
	docker build --build-arg VERSION=$(VERSION) --build-arg COMMIT=$(COMMIT) -t $(IMAGE):$(VERSION) -t $(IMAGE):latest .

# bgw-bench for a short phase in one container (a publisher's batches
# checked, policed and emitted over loopback), then every command's usage.
# Local only.
docker-smoke:
	scripts/docker-smoke.sh $(IMAGE):latest

# LICENSE-THIRD-PARTY is generated from what the binaries link.
licenses:
	python3 scripts/gen-third-party-licenses.py . --check

licenses-update:
	python3 scripts/gen-third-party-licenses.py .

# The earlier spellings of the two targets above.
licences: licenses
licences-update: licenses-update
