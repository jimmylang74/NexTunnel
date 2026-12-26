#!/bin/bash
# NexTunnel Unified Rebuild Script
# 从根证书开始重建所有二进制
#
# 用法:
#   ./scripts/rebuild-all.sh                    # 复用已有 CA（若不存在则新建）
#   ./scripts/rebuild-all.sh --fresh            # 强制生成全新 CA（需重新部署所有服务）
#   ./scripts/rebuild-all.sh --ca-dir DIR       # 使用指定目录的 CA（如 scripts/certs/ca 复用部署 CA）
#   ./scripts/rebuild-all.sh --clean            # 先清理旧的构建产物
#   ./scripts/rebuild-all.sh --gateway-hosts HOSTS  # Gateway 证书 SAN（逗号分隔 IP/域名）
#
# CA 说明:
#   - 默认 CA 目录: certs/ca/
#   - 若要让新二进制兼容【当前已部署】的服务，请使用: --ca-dir scripts/certs/ca
#   - 若完全重新部署，使用 --fresh 生成全新 CA
#
# Gateway 证书 SAN 说明（重要）:
#   - Agent 通过 IP/域名连接 Gateway，并用该地址做 TLS 主机名验证
#   - 因此 Gateway 证书必须包含该地址作为 SAN，否则握手失败
#   - --gateway-hosts 指定要嵌入证书的 IP/域名（逗号分隔），例如:
#       ./scripts/rebuild-all.sh --gateway-hosts 203.0.113.10,tunnel.example.com
#   - 不指定时默认嵌入 127.0.0.1,localhost（仅适用于本地测试！）
#   - ⚠️  生产构建必须传入真实 VPS IP/域名，否则 agent 无法通过验证
#   - 也可用环境变量: GATEWAY_HOSTS=203.0.113.10 ./scripts/rebuild-all.sh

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

# Gateway 证书 SAN（可选）：agent 通过 CA pinning + mTLS 验证 Gateway，
# 不做 IP/主机名验证，默认 127.0.0.1,localhost 即可用于生产
GATEWAY_HOSTS="${GATEWAY_HOSTS:-127.0.0.1,localhost}"

cd "$PROJECT_DIR"

# 确保 embedded 目录存在（fresh clone 时该目录不存在，go:embed 需要它）
mkdir -p "$CERT_DIR"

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
        --gateway-hosts)
            GATEWAY_HOSTS="$2"
            shift 2
            ;;
        --clean)
            CLEAN_FIRST=true
            shift
            ;;
        --help|-h)
            grep '^#' "$0" | head -30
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
echo "CA 目录:        $CA_DIR"
echo "全新 CA:        $FRESH_CA"
echo "Gateway SAN:    $GATEWAY_HOSTS"
echo ""

# 生产构建检查：若仍使用默认的本地回环地址，给出警告
if [ "$GATEWAY_HOSTS" = "127.0.0.1,localhost" ]; then
    echo "⚠️  警告: Gateway 证书 SAN 为默认的 127.0.0.1,localhost（仅本地测试可用）"
    echo "    生产部署请用 --gateway-hosts <真实VPS_IP或域名> 重新构建"
    echo ""
fi

# 将 GATEWAY_HOSTS 分类为 IP SAN 和 DNS SAN
GW_IPS=""
GW_DNS=""
IFS=',' read -ra _HOSTS <<< "$GATEWAY_HOSTS"
for _h in "${_HOSTS[@]}"; do
    _h="$(echo "$_h" | tr -d '[:space:]')"
    [ -z "$_h" ] && continue
    if [[ "$_h" =~ ^[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+$ ]] || [[ "$_h" == *:* && "$_h" != *.* ]]; then
        # IPv4 或 IPv6
        if [ -n "$GW_IPS" ]; then GW_IPS="$GW_IPS,$_h"; else GW_IPS="$_h"; fi
    else
        # 域名
        if [ -n "$GW_DNS" ]; then GW_DNS="$GW_DNS,$_h"; else GW_DNS="$_h"; fi
    fi
done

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
    
    # Gateway 证书（嵌入 IP/DNS SAN，供 agent 做 TLS 主机名验证）
    GW_DIR="$BUILD_CERT_DIR/gateway/$TARGET"
    mkdir -p "$GW_DIR"
    GW_SAN_ARGS=()
    [ -n "$GW_IPS" ] && GW_SAN_ARGS+=(--ips "$GW_IPS")
    [ -n "$GW_DNS" ] && GW_SAN_ARGS+=(--dns "$GW_DNS")
    ./bin/certgen issue \
        --ca-dir "$CA_DIR" \
        --out-dir "$GW_DIR" \
        --type gateway \
        --name "gateway-$TARGET" \
        "${GW_SAN_ARGS[@]}"
    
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
            -o "$OUT_DIR/gateway-$VERSION" \
            ./cmd/gateway
        
        if [ "$GOOS" = "windows" ]; then
            mv "$OUT_DIR/gateway-$VERSION" "$OUT_DIR/gateway-$VERSION.exe"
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
            -o "$OUT_DIR/tunnel-agent-$VERSION" \
            ./cmd/tunnel-agent
        
        if [ "$GOOS" = "windows" ]; then
            mv "$OUT_DIR/tunnel-agent-$VERSION" "$OUT_DIR/tunnel-agent-$VERSION.exe"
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
