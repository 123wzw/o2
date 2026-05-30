#!/bin/bash

set -e

echo "=== Cross-compiling Edge Gateway for ARM ==="

BINARY_DIR="bin"
mkdir -p $BINARY_DIR

echo "Building for ARM64 (Raspberry Pi 4, ARM64 devices)..."
GOOS=linux GOARCH=arm64 CGO_ENABLED=0 \
    go build -ldflags="-s -w" \
    -o $BINARY_DIR/gateway-linux-arm64 \
    ./cmd/gateway

echo "Building for ARMv7 (Raspberry Pi 2/3)..."
GOOS=linux GOARCH=arm GOARM=7 CGO_ENABLED=0 \
    go build -ldflags="-s -w" \
    -o $BINARY_DIR/gateway-linux-armv7 \
    ./cmd/gateway

echo "Building for ARMv6 (Raspberry Pi Zero/1)..."
GOOS=linux GOARCH=arm GOARM=6 CGO_ENABLED=0 \
    go build -ldflags="-s -w" \
    -o $BINARY_DIR/gateway-linux-armv6 \
    ./cmd/gateway

echo "Building broker for ARM64..."
GOOS=linux GOARCH=arm64 CGO_ENABLED=0 \
    go build -ldflags="-s -w" \
    -o $BINARY_DIR/broker-linux-arm64 \
    ./cmd/broker

echo "Building sensor-simulator for ARM64..."
GOOS=linux GOARCH=arm64 CGO_ENABLED=0 \
    go build -ldflags="-s -w" \
    -o $BINARY_DIR/sensor-simulator-linux-arm64 \
    ./cmd/sensor-simulator

echo ""
echo "=== Build complete ==="
echo "Output files in $BINARY_DIR:"
ls -lh $BINARY_DIR/

echo ""
echo "Deploy ARM64 binary to device:"
echo "  scp $BINARY_DIR/gateway-linux-arm64 user@device:/usr/local/bin/edge-gateway"
echo "  scp configs/config.yaml user@device:/etc/edge-gateway/config.yaml"
