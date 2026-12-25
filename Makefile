.PHONY: all fmt lint vet vuln proto test test-race test-stress test-chaos fuzz cover build demo clean

GO ?= go
GOFUMPT ?= gofumpt
GOIMPORTS ?= goimports
GOLANGCI_LINT ?= golangci-lint
GOVULNCHECK ?= govulncheck
BUF ?= buf

VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo "dev")
LDFLAGS := -s -w -X main.version=$(VERSION)

all: lint test-race build

fmt:
	$(GOFUMPT) -w .
	$(GOIMPORTS) -w -local github.com/roohi147/raftkv .

lint:
	@unformatted=$$($(GOFUMPT) -l .); \
	if [ -n "$$unformatted" ]; then \
		echo "Files need gofumpt formatting:"; \
		echo "$$unformatted"; \
		exit 1; \
	fi
	$(GOLANGCI_LINT) run ./...
	$(GO) vet ./...

vet:
	$(GO) vet ./...

vuln:
	$(GOVULNCHECK) ./...

proto:
	$(BUF) lint
	$(BUF) generate

test:
	$(GO) test ./...

test-race:
	$(GO) test -race ./...

test-stress:
	$(GO) test -race -count=50 ./internal/raft/...

test-chaos:
	$(GO) test -race -v ./test/chaos/... ./test/linearizability/...

fuzz:
	$(GO) test -fuzz=FuzzDecodeRecord -fuzztime=60s ./internal/wal/...
	$(GO) test -fuzz=FuzzDecodeHeader -fuzztime=60s ./internal/snapshot/...

cover:
	$(GO) test -race -coverprofile=coverage.out ./...
	$(GO) tool cover -func=coverage.out

build:
	@mkdir -p bin
	$(GO) build -ldflags "$(LDFLAGS)" -o bin/raftkv-server ./cmd/raftkv-server
	$(GO) build -ldflags "$(LDFLAGS)" -o bin/raftkv ./cmd/raftkv
	$(GO) build -ldflags "$(LDFLAGS)" -o bin/raftkv-bench ./cmd/raftkv-bench

demo:
	./scripts/demo.sh

clean:
	rm -rf bin coverage.out coverage.html *.prof *.pprof porcupine-*.html
