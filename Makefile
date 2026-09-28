GO ?= go
export GOWORK := off
# The module cache is warm; nothing is fetched.
export GOPROXY ?= off
export GOFLAGS ?= -mod=mod

# How long each Fuzz target runs under `make fuzz`.
FUZZTIME ?= 30s

.PHONY: all test test-race vet bench bench-quick test-bdk fuzz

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
