.PHONY: build test lint fmt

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
