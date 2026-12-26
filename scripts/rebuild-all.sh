#!/bin/bash
# NexTunnel Unified Rebuild Script
# 从根证书开始重建所有二进制
#
# 用法:
#   ./scripts/rebuild-all.sh                    # 复用已有 CA（若不存在则新建）
#   ./scripts/rebuild-all.sh --fresh            # 强制生成全新 CA（需重新部署所有服务）
#   ./scripts/rebuild-all.sh --ca-dir DIR       # 使用指定目录的 CA（如 scripts/certs/ca 复用部署 CA）
#   ./scripts/rebuild-all.sh --clean            # 先清理旧的构建产物
#
# CA 说明:
#   - 默认 CA 目录: certs/ca/
#   - 若要让新二进制兼容【当前已部署】的服务，请使用: --ca-dir scripts/certs/ca
#   - 若完全重新部署，使用 --fresh 生成全新 CA

set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(dirname "$SCRIPT_DIR")"

# 默认配置
CA_DIR="$PROJECT_DIR/certs/ca"
BUILD_CERT_DIR="$PROJECT_DIR/certs/build"
CERT_DIR="$PROJECT_DIR/internal/certs/embedded"
DIST_DIR="$PROJECT_DIR/dist"
FRESH_CA=false
CLEAN_FIRST=false

cd "$PROJECT_DIR"

# 解析参数
while [[ $# -gt 0 ]]; do
    case $1 in
        --fresh)
            FRESH_CA=true
            shift
            ;;
        --ca-dir)
            CA_DIR="$2"
            shift 2
            ;;
        --clean)
            CLEAN_FIRST=true
            shift
            ;;
        --help|-h)
            grep '^#' "$0" | head -20
            exit 0
            ;;
        *)
            echo "未知参数: $1 (使用 --help 查看用法)"
            exit 1
            ;;
    esac
done

echo "════════════════════════════════════════"
echo "  NexTunnel 全量重建"
echo "════════════════════════════════════════"
echo "CA 目录:     $CA_DIR"
echo "全新 CA:     $FRESH_CA"
echo ""

# Step 0: 清理（可选）
if [ "$CLEAN_FIRST" = true ]; then
    echo "[0/4] 清理旧构建产物..."
    rm -rf "$DIST_DIR" "$BUILD_CERT_DIR"
    rm -f "$CERT_DIR"/*.crt "$CERT_DIR"/*.key
fi

# Step 1: 构建 certgen 工具
echo "[1/4] 构建 certgen 工具..."
mkdir -p bin
go build -o bin/certgen ./cmd/certgen

# Step 2: 生成根 CA
echo "[2/4] 准备根 CA..."
if [ "$FRESH_CA" = true ]; then
    echo "  强制生成全新 CA..."
    rm -rf "$CA_DIR"
    mkdir -p "$CA_DIR"
    ./bin/certgen init --ca-dir "$CA_DIR"
elif [ -f "$CA_DIR/ca.crt" ] && [ -f "$CA_DIR/ca.key" ]; then
    echo "  复用已有 CA: $CA_DIR"
else
    echo "  CA 不存在，生成新 CA..."
    mkdir -p "$CA_DIR"
    ./bin/certgen init --ca-dir "$CA_DIR"
fi

# Step 3: 为所有目标生成节点证书
echo "[3/4] 生成所有目标的节点证书..."
TARGETS="linux-amd64 linux-arm64 windows-amd64 windows-arm64"

for TARGET in $TARGETS; do
    echo "  → $TARGET"
    
    # Gateway 证书
    GW_DIR="$BUILD_CERT_DIR/gateway/$TARGET"
    mkdir -p "$GW_DIR"
    ./bin/certgen issue \
        --ca-dir "$CA_DIR" \
        --out-dir "$GW_DIR" \
        --type gateway \
        --name "gateway-$TARGET"
    
    # Agent 证书（home 和 client 共用，角色由配置文件决定）
    AGENT_DIR="$BUILD_CERT_DIR/agent/$TARGET"
    mkdir -p "$AGENT_DIR"
    ./bin/certgen issue \
        --ca-dir "$CA_DIR" \
        --out-dir "$AGENT_DIR" \
        --type agent \
        --name "agent-$TARGET"
done

# Step 4: 交叉编译所有二进制
echo "[4/4] 交叉编译所有二进制..."
VERSION=$(git describe --tags --always --dirty 2>/dev/null || echo "dev")
BUILD_TIME=$(date -u '+%Y-%m-%d_%H:%M:%S')
LDFLAGS="-s -w -X main.version=$VERSION -X main.buildTime=$BUILD_TIME"

BUILD_TARGETS=(
    "linux amd64"
    "linux arm64"
    "windows amd64"
    "windows arm64"
)

for TARGET_INFO in "${BUILD_TARGETS[@]}"; do
    read -r GOOS GOARCH <<< "$TARGET_INFO"
    TARGET_NAME="${GOOS}-${GOARCH}"
    OUT_DIR="$DIST_DIR/$TARGET_NAME"
    mkdir -p "$OUT_DIR"
    
    echo "  → $TARGET_NAME"
    
    # Gateway
    GW_CERT_DIR="$BUILD_CERT_DIR/gateway/$TARGET_NAME"
    if [ -d "$GW_CERT_DIR" ]; then
        cp "$GW_CERT_DIR/gateway.crt" "$CERT_DIR/node.crt"
        cp "$GW_CERT_DIR/gateway.key" "$CERT_DIR/node.key"
        cp "$CA_DIR/ca.crt" "$CERT_DIR/ca.crt"
        
        CGO_ENABLED=0 GOOS=$GOOS GOARCH=$GOARCH go build \
            -ldflags "$LDFLAGS" \
            -o "$OUT_DIR/gateway" \
            ./cmd/gateway
        
        if [ "$GOOS" = "windows" ]; then
            mv "$OUT_DIR/gateway" "$OUT_DIR/gateway.exe"
        fi
    fi
    
    # Tunnel-Agent
    AGENT_CERT_DIR="$BUILD_CERT_DIR/agent/$TARGET_NAME"
    if [ -d "$AGENT_CERT_DIR" ]; then
        cp "$AGENT_CERT_DIR/tunnel-agent.crt" "$CERT_DIR/node.crt"
        cp "$AGENT_CERT_DIR/tunnel-agent.key" "$CERT_DIR/node.key"
        cp "$CA_DIR/ca.crt" "$CERT_DIR/ca.crt"
        
        CLIENT_NAME="nexTunnel-${TARGET_NAME}"
        
        CGO_ENABLED=0 GOOS=$GOOS GOARCH=$GOARCH go build \
            -ldflags "$LDFLAGS -X github.com/nexTunnel/nexTunnel/internal/agent.BuildClientName=$CLIENT_NAME" \
            -o "$OUT_DIR/tunnel-agent" \
            ./cmd/tunnel-agent
        
        if [ "$GOOS" = "windows" ]; then
            mv "$OUT_DIR/tunnel-agent" "$OUT_DIR/tunnel-agent.exe"
        fi
    fi
done

echo ""
echo "════════════════════════════════════════"
echo "  ✓ 重建完成"
echo "════════════════════════════════════════"
echo "二进制输出: $DIST_DIR/"
ls -1 "$DIST_DIR"/*/ 2>/dev/null | grep -E "gateway|tunnel-agent" | sed 's/^/  /'
echo ""
echo "⚠️  安全提醒:"
echo "  - 二进制内含节点私钥，请勿公开发布"
echo "  - CA 私钥位于: $CA_DIR/ca.key，请妥善保管"
