.PHONY: all build build-arm broker gateway sensor-simulator clean deps test run

BINARY_DIR ?= bin

all: build

deps:
	go mod download
	go mod tidy

build: broker gateway sensor-simulator

broker:
	go build -o $(BINARY_DIR)/broker ./cmd/broker

gateway:
	go build -o $(BINARY_DIR)/gateway ./cmd/gateway

sensor-simulator:
	go build -o $(BINARY_DIR)/sensor-simulator ./cmd/sensor-simulator

build-arm:
	GOOS=linux GOARCH=arm64 GOARM=7 CGO_ENABLED=0 \
		go build -ldflags="-s -w" -o $(BINARY_DIR)/gateway-arm64 ./cmd/gateway
	GOOS=linux GOARCH=arm GOARM=7 CGO_ENABLED=0 \
		go build -ldflags="-s -w" -o $(BINARY_DIR)/gateway-arm ./cmd/gateway
	GOOS=linux GOARCH=arm64 CGO_ENABLED=0 \
		go build -ldflags="-s -w" -o $(BINARY_DIR)/broker-arm64 ./cmd/broker
	GOOS=linux GOARCH=arm64 CGO_ENABLED=0 \
		go build -ldflags="-s -w" -o $(BINARY_DIR)/sensor-simulator-arm64 ./cmd/sensor-simulator

build-arm-v6:
	GOOS=linux GOARCH=arm GOARM=6 CGO_ENABLED=0 \
		go build -ldflags="-s -w" -o $(BINARY_DIR)/gateway-armv6 ./cmd/gateway

run-broker: broker
	./$(BINARY_DIR)/broker

run-gateway: gateway
	./$(BINARY_DIR)/gateway --config configs/config.yaml

run-sensor: sensor-simulator
	./$(BINARY_DIR)/sensor-simulator --sensors 1000

run-demo:
	@echo "Starting demo with 1000 sensors..."
	@echo "Terminal 1: make run-broker"
	@echo "Terminal 2: make run-gateway"
	@echo "Terminal 3: make run-sensor"

test:
	go test -v ./internal/...

clean:
	rm -rf $(BINARY_DIR)

install-tools:
	go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
	go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest

generate:
	protoc --go_out=internal/grpc/proto --go_opt=paths=source_relative \
		--go-grpc_out=internal/grpc/proto --go-grpc_opt=paths=source_relative \
		proto/telemetry.proto
