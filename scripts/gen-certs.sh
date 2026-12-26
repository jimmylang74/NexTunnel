#!/bin/bash
# NexTunnel Certificate Generation Script
# Generates CA and node certificates for all build targets

set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(dirname "$SCRIPT_DIR")"
CERT_DIR="$PROJECT_DIR/internal/certs/embedded"
CA_DIR="$PROJECT_DIR/certs/ca"
BUILD_CERT_DIR="$PROJECT_DIR/certs/build"

# Build certgen if not exists
CERTGEN="$PROJECT_DIR/bin/certgen"
if [ ! -f "$CERTGEN" ]; then
    echo "Building certgen..."
    cd "$PROJECT_DIR"
    go build -o bin/certgen ./cmd/certgen
fi

# Generate CA if not exists
if [ ! -f "$CA_DIR/ca.crt" ]; then
    echo "Generating root CA..."
    mkdir -p "$CA_DIR"
    "$CERTGEN" init --ca-dir "$CA_DIR"
else
    echo "CA already exists at $CA_DIR"
fi

# Targets to generate certificates for
TARGETS="linux-amd64 linux-arm64 windows-amd64 windows-arm64"

echo ""
echo "Generating certificates for all targets..."

for TARGET in $TARGETS; do
    echo "  Target: $TARGET"
    
    # Gateway certificate
    GW_DIR="$BUILD_CERT_DIR/gateway/$TARGET"
    mkdir -p "$GW_DIR"
    "$CERTGEN" issue \
        --ca-dir "$CA_DIR" \
        --out-dir "$GW_DIR" \
        --type gateway \
        --name "gateway-$TARGET"
    
    # Agent certificate (for both home and client, same cert works for both)
    AGENT_DIR="$BUILD_CERT_DIR/agent/$TARGET"
    mkdir -p "$AGENT_DIR"
    "$CERTGEN" issue \
        --ca-dir "$CA_DIR" \
        --out-dir "$AGENT_DIR" \
        --type agent \
        --name "agent-$TARGET"
done

echo ""
echo "Certificate generation complete!"
echo "CA: $CA_DIR"
echo "Build certs: $BUILD_CERT_DIR"
