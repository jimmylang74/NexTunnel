# NexTunnel Makefile
# 统一构建入口：make [target]
#
# 常用命令:
#   make            # 全量重建（默认）
#   make build      # 全量重建
#   make fresh      # 全新 CA 重建（需重新部署所有服务）
#   make clean      # 清理构建产物

SHELL := /bin/bash
GO    := go

# 版本信息
VERSION    := $(shell git describe --tags --always --dirty 2>/dev/null || echo "dev")
BUILD_TIME := $(shell date -u '+%Y-%m-%d_%H:%M:%S')

# rebuild-ca 目标使用的 CA 目录（可用 make rebuild-ca CA_DIR=xxx 覆盖）
CA_DIR ?= certs/ca

# Gateway 证书 SAN（可选）。Agent 通过 CA pinning + mTLS 验证 Gateway，
# 不做 IP/主机名验证，因此生产构建无需传入真实 VPS 地址。
# 如需在证书中附加 IP/域名 SAN：
#   make build GATEWAY_HOSTS=203.0.113.10,tunnel.example.com
GATEWAY_HOSTS ?= 127.0.0.1,localhost

.PHONY: all build fresh clean-build rebuild-ca build-local proto test lint clean help

# ─────────────────────────────────────────────
# 默认目标：全量重建
# ─────────────────────────────────────────────
all: build

# 全量重建：生成/复用 CA + 所有节点证书 + 交叉编译全部平台二进制
build:
	@GATEWAY_HOSTS="$(GATEWAY_HOSTS)" ./scripts/rebuild-all.sh

# 全新 CA 重建（用于完全重新部署，所有服务需重新部署）
fresh:
	@GATEWAY_HOSTS="$(GATEWAY_HOSTS)" ./scripts/rebuild-all.sh --fresh

# 先清理旧产物再全量重建
clean-build:
	@GATEWAY_HOSTS="$(GATEWAY_HOSTS)" ./scripts/rebuild-all.sh --clean

# 复用指定 CA 重建（例如复用当前部署 CA 使二进制兼容现有服务）
# 用法: make rebuild-ca CA_DIR=scripts/certs/ca
rebuild-ca:
	@GATEWAY_HOSTS="$(GATEWAY_HOSTS)" ./scripts/rebuild-all.sh --ca-dir $(CA_DIR)

# ─────────────────────────────────────────────
# 仅构建当前平台（需 internal/certs/embedded/ 已有证书）
# ─────────────────────────────────────────────
build-local:
	@mkdir -p bin
	@echo "Building for current platform ($(go env GOOS)/$(go env GOARCH))..."
	$(GO) build -ldflags "-s -w -X main.version=$(VERSION) -X main.buildTime=$(BUILD_TIME)" -o bin/gateway ./cmd/gateway
	$(GO) build -ldflags "-s -w -X main.version=$(VERSION) -X main.buildTime=$(BUILD_TIME) -X github.com/nexTunnel/nexTunnel/internal/agent.BuildClientName=$(shell hostname)-client" -o bin/tunnel-agent ./cmd/tunnel-agent
	@echo "✓ Built bin/gateway and bin/tunnel-agent"

# ─────────────────────────────────────────────
# 代码生成 / 测试 / 检查
# ─────────────────────────────────────────────
proto:
	@protoc --go_out=. --go_opt=paths=import --go_opt=module=github.com/nexTunnel/nexTunnel \
		--go-grpc_out=. --go-grpc_opt=paths=import --go-grpc_opt=module=github.com/nexTunnel/nexTunnel \
		-I proto proto/tunnel.proto
	@echo "✓ Protobuf code regenerated"

test:
	@$(GO) test -v ./...

lint:
	@golangci-lint run ./...

# ─────────────────────────────────────────────
# 清理
# ─────────────────────────────────────────────
clean:
	@rm -rf dist/ bin/
	@rm -f internal/certs/embedded/*.crt internal/certs/embedded/*.key
	@echo "✓ Cleaned build artifacts (dist/, bin/, embedded certs)"

# ─────────────────────────────────────────────
# 帮助
# ─────────────────────────────────────────────
help:
	@echo "NexTunnel Build System  (version: $(VERSION))"
	@echo ""
	@echo "用法: make [target]"
	@echo ""
	@echo "构建目标:"
	@echo "  build        全量重建（CA + 证书 + 全部平台二进制）[默认]"
	@echo "  fresh        全新 CA 重建（需重新部署所有服务）"
	@echo "  clean-build  清理旧产物后全量重建"
	@echo "  rebuild-ca   复用指定 CA 重建: make rebuild-ca CA_DIR=scripts/certs/ca"
	@echo "  build-local  仅构建当前平台"
	@echo ""
	@echo "重要变量:"
	@echo "  GATEWAY_HOSTS  Gateway 证书 SAN（可选；agent 用 CA pinning 验证，无需真实 IP）"
	@echo "                 例: make build GATEWAY_HOSTS=203.0.113.10,tunnel.example.com"
	@echo "                 默认 127.0.0.1,localhost"
	@echo ""
	@echo "其他目标:"
	@echo "  proto        重新生成 protobuf 代码"
	@echo "  test         运行测试"
	@echo "  lint         代码检查"
	@echo "  clean        清理构建产物"
	@echo "  help         显示本帮助"
	@echo ""
	@echo "⚠️  二进制内嵌节点私钥，请勿公开发布"
