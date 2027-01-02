# llm-router — single-binary HTTP→QUIC proxy + cluster node.
# Everyday entry points: `make help`, `make check`, `make run`.
# Release identities are injectable via env for reproducible builds:
#   VERSION=1.2.3 COMMIT=abc1234 DATE=... make dist

BINARY      := bin/node
BINARY_NVML := bin/node-nvml
MODULE      := github.com/YuriyVodyasov/llm-router
PKG_VERSION := $(MODULE)/pkg/version

COVERAGE_MIN ?= 75

VERSION ?= $(shell git describe --tags --always --dirty= 2>/dev/null)
COMMIT  ?= $(shell git rev-parse --short HEAD 2>/dev/null)
DATE    ?= $(shell date -u +%Y-%m-%dT%H:%M:%SZ)

LDFLAGS := -s -w \
	-X $(PKG_VERSION).name=$(notdir $(MODULE)) \
	-X $(PKG_VERSION).version=$(VERSION) \
	-X $(PKG_VERSION).commit=$(COMMIT) \
	-X $(PKG_VERSION).date=$(DATE)

 .PHONY: help all gen certs build build-nvml build-apple build-all \
 	build-linux-amd64 build-linux-arm64 build-darwin-amd64 build-darwin-arm64 \
 	build-windows-amd64 build-windows-arm64 \
 	licenses licenses-check licenses-verify \
 	test coverage vet fmt fmt-verify lint lint-nvml lint-vet tidy check run run-ingress run-egress \
 package-linux dist-darwin dist-windows dist clean

help: ## Show this help
	@grep -hE '^[a-zA-Z0-9_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-14s\033[0m %s\n", $$1, $$2}'

all: check build

gen: ## Regenerate FlatBuffers code from schema/tunnel.fbs (flatc 2.0.8)
	flatc --go -o internal/gen schema/tunnel.fbs

certs: ## Generate dev mTLS certs into ./certs
	go run ./cmd/node -gen-certs

build: ## Build bin/node (cgo-free default variant, version injected)
	go build -ldflags '$(LDFLAGS)' -o $(BINARY) ./cmd/node

# The nvml/apple GPU backends need cgo and can only be built on their native
# OS (NVML metadata is gated to linux, the Apple backend to darwin). Guards
# fail fast with a clear message instead of silently building a binary whose
# -tags nvml did nothing on a non-Linux host.

build-nvml: ## Build bin/node-nvml (-tags nvml: NVIDIA NVML via cgo) — Linux host only
	@uname -s | grep -qi linux || (echo "error: build-nvml requires a Linux host (NVML cgo backend is linux-only)" >&2; exit 1)
	go build -tags nvml -ldflags '$(LDFLAGS)' -o $(BINARY_NVML) ./cmd/node

build-apple: ## Build bin/node-apple (Apple Metal/IORegistry GPU via cgo) — macOS host only
	@uname -s | grep -qi darwin || (echo "error: build-apple requires a macOS host (Metal/IOKit cgo backend is darwin-only)" >&2; exit 1)
	CGO_ENABLED=1 go build -ldflags '$(LDFLAGS)' -o bin/node-apple ./cmd/node

# Cross-compilation matrix (cgo-free only; the nvml/apple GPU backends need a
# native cgo build — see build-nvml / build-apple). Every target is a regular
# Makefile rule so `make build-<os>-<arch>` and help stay explicit.

build-linux-amd64: ## Cross-build bin/node-linux-amd64 (cgo-free)
	mkdir -p bin
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -ldflags '$(LDFLAGS)' -o bin/node-linux-amd64 ./cmd/node

build-linux-arm64: ## Cross-build bin/node-linux-arm64 (cgo-free)
	mkdir -p bin
	CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -ldflags '$(LDFLAGS)' -o bin/node-linux-arm64 ./cmd/node

build-darwin-amd64: ## Cross-build bin/node-darwin-amd64 (cgo-free; no Apple GPU reader)
	mkdir -p bin
	CGO_ENABLED=0 GOOS=darwin GOARCH=amd64 go build -ldflags '$(LDFLAGS)' -o bin/node-darwin-amd64 ./cmd/node

build-darwin-arm64: ## Cross-build bin/node-darwin-arm64 (cgo-free; no Apple GPU reader)
	mkdir -p bin
	CGO_ENABLED=0 GOOS=darwin GOARCH=arm64 go build -ldflags '$(LDFLAGS)' -o bin/node-darwin-arm64 ./cmd/node

build-windows-amd64: ## Cross-build bin/node-windows-amd64.exe (cgo-free)
	mkdir -p bin
	CGO_ENABLED=0 GOOS=windows GOARCH=amd64 go build -ldflags '$(LDFLAGS)' -o bin/node-windows-amd64.exe ./cmd/node

build-windows-arm64: ## Cross-build bin/node-windows-arm64.exe (cgo-free)
	mkdir -p bin
	CGO_ENABLED=0 GOOS=windows GOARCH=arm64 go build -ldflags '$(LDFLAGS)' -o bin/node-windows-arm64.exe ./cmd/node

build-all: build-linux-amd64 build-linux-arm64 build-darwin-amd64 build-darwin-arm64 build-windows-amd64 build-windows-arm64 ## Build all 6 cross-compiled cgo-free binaries into bin/

# Linux Debian package. ARCH selects GOARCH (default amd64; the dpkg triplets
# amd64/arm64 equal the Go arch names here). Deb only — rpm is a follow-up
# (needs rpmbuild/fpm). Output: dist/llm-router_<version>_<arch>.deb.
ARCH ?= amd64

package-linux: ## Build a Debian .deb for linux (ARCH ?= amd64; deb only); dist/*.deb
	@mkdir -p dist
	$(MAKE) build-linux-$(ARCH)
	./scripts/package-linux.sh bin/node-linux-$(ARCH) $(VERSION) $(ARCH) dist

# Per-OS zip distributions (macOS + Windows; each arch is one zip). No certs are
# shipped — every cluster generates its own with -gen-certs. The script derives
# the version itself, so the caller only selects os/arch.
# Output: dist/llm-router-<version>_<os>_<arch>.zip

dist-darwin: ## Zip macOS distributions (darwin amd64+arm64); dist/*.zip
	@mkdir -p dist
	$(MAKE) build-darwin-amd64 build-darwin-arm64
	./scripts/package-zip.sh darwin amd64 $(VERSION)
	./scripts/package-zip.sh darwin arm64 $(VERSION)

dist-windows: ## Zip Windows distributions (windows amd64+arm64); dist/*.zip
	@mkdir -p dist
	$(MAKE) build-windows-amd64 build-windows-arm64
	./scripts/package-zip.sh windows amd64 $(VERSION)
	./scripts/package-zip.sh windows arm64 $(VERSION)

# Release umbrella: the full dist/ set (Linux .deb + Darwin/Windows zips). Each
# packaging target builds the binaries it needs, so dist depends on them rather
# than also on build-all (which would rebuild the same 6 binaries into bin/);
# run build-all separately when the loose per-arch binaries are also wanted.
dist: ## Build the full release set into dist/ (deb + darwin/windows zips)
	@mkdir -p dist
	$(MAKE) package-linux
	$(MAKE) dist-darwin
	$(MAKE) dist-windows

test: ## Run all tests
	go test ./...

# coverage runs the suite with a coverage gate: it fails when the aggregate
# statement coverage drops below $(COVERAGE_MIN)%. Override per-invocation, e.g.
# `make coverage COVERAGE_MIN=60`.
# The gate excludes generated code, examples, tool mains and the thin cmd/node
# composition root — they carry no testable logic (see AGENTS.md).
coverage: ## Run tests with a coverage gate (COVERAGE_MIN=75 by default)
	go test ./... -covermode=atomic -coverprofile=coverage.out -count=1
	@grep -v -E '^github\.com/YuriyVodyasov/llm-router/(internal/gen/tunnel|pkg/closer/examples|tools/noconcat/cmd/noconcat|cmd/node)/' coverage.out > coverage.filtered.out
	@go tool cover -func=coverage.filtered.out | awk -v min=$(COVERAGE_MIN) '/^total:/ { nf = split($$0, a, "\t"); p = a[nf]; sub(/%/,"",p); printf "coverage: %s%% (min %d%%)\n", p, min; exit ((p + 0) >= min ? 0 : 1) }'
	@rm -f coverage.filtered.out

vet: ## go vet ./...
	go vet ./...

fmt: ## Rewrite formatting (gofmt/goimports per .golangci.yml)
	golangci-lint fmt ./...

fmt-verify: ## Fail if any file is not properly formatted
	golangci-lint fmt --diff ./...

lint: ## golangci-lint for both build-tag variants
	golangci-lint run ./...
	golangci-lint run --build-tags nvml ./internal/gpuinfo/ ./cmd/node/

lint-vet: ## Project analyzers (noconcat/preallocate) as a vet tool
	go build -o bin/noconcat ./tools/noconcat/cmd/noconcat
	go vet -vettool=bin/noconcat ./...

tidy: ## go mod tidy
	go mod tidy

licenses: ## Regenerate THIRD_PARTY_LICENSES from the module import closure
	./scripts/licenses.sh

licenses-verify: ## Fail if THIRD_PARTY_LICENSES is stale (part of check)
	./scripts/licenses.sh --verify

licenses-check: ## Compliance gate: classify every dependency license via go-licenses
	go-licenses check --ignore modernc.org/mathutil ./...

check: fmt-verify vet test coverage lint lint-vet licenses-check licenses-verify ## Full quality gate (the mandatory loop from AGENTS.md)

run: build ## Run both roles locally (:11434 must be free); ARGS="--flag" to pass flags
	./$(BINARY) $(ARGS)

run-ingress: build ## Run ingress-only role; ARGS="--flag" to pass flags
	./$(BINARY) -no-egress -metrics :9090 $(ARGS)

run-egress: build ## Run egress-only role; ARGS="--flag" to pass flags
	./$(BINARY) -no-ingress -metrics :9091 $(ARGS)

clean: ## Remove build artifacts
	rm -rf bin
