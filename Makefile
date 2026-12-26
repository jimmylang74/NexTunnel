.PHONY: all proto certs build clean test lint help

# Build variables
BINARY_DIR := dist
GO := go
GOBUILD := $(GO) build
LDFLAGS := -s -w
VERSION := $(shell git describe --tags --always --dirty 2>/dev/null || echo "dev")
BUILD_TIME := $(shell date -u '+%Y-%m-%d_%H:%M:%S')

# All build targets
TARGETS := \
	linux/amd64 \
	linux/arm64 \
	windows/amd64 \
	windows/arm64

# Default target
all: build

# Generate protobuf code
proto:
	protoc --go_out=. --go_opt=paths=import --go_opt=module=github.com/nexTunnel/nexTunnel \
		--go-grpc_out=. --go-grpc_opt=paths=import --go-grpc_opt=module=github.com/nexTunnel/nexTunnel \
		-I proto proto/tunnel.proto

# Build certgen tool
certgen:
	$(GOBUILD) -o bin/certgen ./cmd/certgen

# Generate certificates for all targets
certs: certgen
	@echo "Generating certificates..."
	@./scripts/gen-certs.sh

# Build all binaries for all targets
build: certs
	@echo "Building all targets..."
	@./scripts/build.sh

# Build for current platform only
build-local:
	$(GOBUILD) -ldflags "$(LDFLAGS) -X main.version=$(VERSION) -X main.buildTime=$(BUILD_TIME)" -o bin/gateway ./cmd/gateway
	$(GOBUILD) -ldflags "$(LDFLAGS) -X main.version=$(VERSION) -X main.buildTime=$(BUILD_TIME) -X github.com/nexTunnel/nexTunnel/internal/agent.BuildClientName=$(shell hostname)-client" -o bin/tunnel-agent ./cmd/tunnel-agent

# Run tests
test:
	$(GO) test -v ./...

# Run linter
lint:
	golangci-lint run ./...

# Clean build artifacts
clean:
	rm -rf $(BINARY_DIR) bin/
	rm -f internal/certs/embedded/*.crt internal/certs/embedded/*.key

# Help
help:
	@echo "NexTunnel Build System"
	@echo ""
	@echo "Targets:"
	@echo "  all         - Build all binaries for all targets (default)"
	@echo "  proto       - Generate protobuf code"
	@echo "  certs       - Generate certificates"
	@echo "  build       - Build all binaries"
	@echo "  build-local - Build for current platform only"
	@echo "  test        - Run tests"
	@echo "  clean       - Clean build artifacts"
	@echo "  help        - Show this help"
