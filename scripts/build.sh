#!/bin/bash
# NexTunnel Build Script
# Cross-compiles all binaries for all targets with embedded certificates

set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(dirname "$SCRIPT_DIR")"
DIST_DIR="$PROJECT_DIR/dist"
CERT_DIR="$PROJECT_DIR/internal/certs/embedded"
BUILD_CERT_DIR="$PROJECT_DIR/certs/build"

cd "$PROJECT_DIR"

# Build metadata
VERSION=$(git describe --tags --always --dirty 2>/dev/null || echo "dev")
BUILD_TIME=$(date -u '+%Y-%m-%d_%H:%M:%S')
LDFLAGS="-s -w -X main.version=$VERSION -X main.buildTime=$BUILD_TIME"

echo "Building NexTunnel $VERSION ($BUILD_TIME)"
echo ""

# All targets
TARGETS=(
    "linux amd64"
    "linux arm64"
    "windows amd64"
    "windows arm64"
)

for TARGET_INFO in "${TARGETS[@]}"; do
    read -r GOOS GOARCH <<< "$TARGET_INFO"
    TARGET_NAME="${GOOS}-${GOARCH}"
    
    echo "=== Building for $TARGET_NAME ==="
    
    # Output directory
    OUT_DIR="$DIST_DIR/$TARGET_NAME"
    mkdir -p "$OUT_DIR"
    
    # Copy certificates for this target
    # Gateway certs
    GW_CERT_DIR="$BUILD_CERT_DIR/gateway/$TARGET_NAME"
    if [ -d "$GW_CERT_DIR" ]; then
        cp "$GW_CERT_DIR/gateway.crt" "$CERT_DIR/node.crt"
        cp "$GW_CERT_DIR/gateway.key" "$CERT_DIR/node.key"
        cp "$PROJECT_DIR/certs/ca/ca.crt" "$CERT_DIR/ca.crt"
        
        echo "  Building gateway..."
        CGO_ENABLED=0 GOOS=$GOOS GOARCH=$GOARCH go build \
            -ldflags "$LDFLAGS" \
            -o "$OUT_DIR/gateway-$VERSION" \
            ./cmd/gateway
        
        if [ "$GOOS" = "windows" ]; then
            mv "$OUT_DIR/gateway-$VERSION" "$OUT_DIR/gateway-$VERSION.exe"
        fi
    fi
    
    # Agent certs
    AGENT_CERT_DIR="$BUILD_CERT_DIR/agent/$TARGET_NAME"
    if [ -d "$AGENT_CERT_DIR" ]; then
        cp "$AGENT_CERT_DIR/tunnel-agent.crt" "$CERT_DIR/node.crt"
        cp "$AGENT_CERT_DIR/tunnel-agent.key" "$CERT_DIR/node.key"
        cp "$PROJECT_DIR/certs/ca/ca.crt" "$CERT_DIR/ca.crt"
        
        # Generate client name for this target
        CLIENT_NAME="nexTunnel-${TARGET_NAME}-$(date +%s)"
        
        echo "  Building tunnel-agent..."
        CGO_ENABLED=0 GOOS=$GOOS GOARCH=$GOARCH go build \
            -ldflags "$LDFLAGS -X github.com/nexTunnel/nexTunnel/internal/agent.BuildClientName=$CLIENT_NAME" \
            -o "$OUT_DIR/tunnel-agent-$VERSION" \
            ./cmd/tunnel-agent
        
        if [ "$GOOS" = "windows" ]; then
            mv "$OUT_DIR/tunnel-agent-$VERSION" "$OUT_DIR/tunnel-agent-$VERSION.exe"
        fi
    fi
    
    echo "  Output: $OUT_DIR"
    echo ""
done

echo "=== Build Complete ==="
echo "Binaries in: $DIST_DIR"
ls -la "$DIST_DIR"/*/
