.PHONY: build test lint fmt proto

proto:
	mkdir -p internal/gen/godfs/v1
	PATH="$(shell go env GOPATH)/bin:$$PATH" protoc \
		-I proto \
		--go_out=internal/gen --go_opt=module=github.com/sid995/godfs/internal/gen \
		--go-grpc_out=internal/gen --go-grpc_opt=module=github.com/sid995/godfs/internal/gen \
		proto/godfs/v1/namenode.proto proto/godfs/v1/datanode.proto

build:
	mkdir -p bin
	go build -o bin/namenode ./cmd/namenode
	go build -o bin/datanode ./cmd/datanode
	go build -o bin/hdfs-cli ./cmd/hdfs-cli

test:
	go test ./...

lint:
	golangci-lint run ./...

fmt:
	go fmt ./...
	go tool goimports -w cmd internal pkg
