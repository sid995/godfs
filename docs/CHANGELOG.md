# Changelog

**Current release:** `0.3.0` — see [`internal/version`](../internal/version/version.go) (`Version` is imported by all `cmd/*` binaries).

## Phase 3 – gRPC network split (NameNode / DataNode / client)

- Added [`proto/godfs/v1`](../proto/godfs/v1) Protocol Buffers: `NameNode` (metadata, `RegisterDataNode`, `AllocateBlock`, etc.) and `DataNode` (streaming `ReadBlock` / `WriteBlock`, `DeleteBlock`). Generated Go lives under [`internal/gen/godfs/v1`](../internal/gen/godfs/v1). Regenerate with `make proto` (requires `protoc` and `protoc-gen-go`, `protoc-gen-go-grpc` on `PATH`).
- Added [`internal/grpcutil`](../internal/grpcutil): maps domain errors to gRPC status codes and back for stable sentinel matching.
- [`internal/namenode/grpcserver`](../internal/namenode/grpcserver): gRPC implementation delegating to [`NameNodeService`](../internal/namenode/service/service.go).
- [`internal/datanode/grpcserver`](../internal/datanode/grpcserver): gRPC block service over [`BlockStore`](../internal/block/store.go); bufconn unit test for write/read round-trip.
- [`NameNodeService`](../internal/namenode/service/service.go): `RegisterDataNode`, `RegisteredReplica`, `LookupDataNodeAddr`; `AllocateBlock` now requires a registered DataNode and sets `DataNodeIDs`; returns replica info for clients. Sentinel [`ErrNoDataNodeRegistered`](../internal/namenode/service/service.go).
- [`cmd/namenode`](../cmd/namenode): gRPC server, `-listen` / `GODFS_NAMENODE_LISTEN`, JSON structured logs, graceful shutdown.
- [`cmd/datanode`](../cmd/datanode): disk `BlockStore`, registers with NameNode on startup (`-namenode` / `GODFS_NAMENODE`), `-listen`, `-advertise-addr` / `GODFS_DATANODE_ADVERTISE`, `-datanode-id` / `GODFS_DATANODE_ID`, `-block-data-dir` / `GODFS_BLOCK_DATA_DIR`.
- [`pkg/hdfsclient`](../pkg/hdfsclient): `NewFileSystemClient(namenodeAddr)` using gRPC; caches DataNode connections by advertised address.
- [`cmd/hdfs-cli`](../cmd/hdfs-cli): cluster `fs` subcommands (`mkdir`, `create`, `put`, `cat`, `rm`, `ls`, `stat`) with `-namenode` / `GODFS_NAMENODE`; local `block put|get` unchanged.
- Integration-style tests in [`pkg/hdfsclient/fsclient_test.go`](../pkg/hdfsclient/fsclient_test.go) spin up in-process gRPC NameNode and DataNode.
- Version **0.3.0**.

## Phase 2 – In-memory NameNode metadata

- Added `internal/namenode/metadata`: `MetadataStore` interface, `MemoryStore` implementation with flat path-to-inode map, hierarchical namespace support, and block mapping.
- Added `internal/namenode/service`: `NameNodeService` providing business logic, block ID generation (`blk-N`), and structured logging.
- Added `pkg/hdfsclient/fsclient.go`: `FileSystemClient` coordinating `NameNodeService` and `BlockStore` for full file lifecycle (`CreateFile` → `WriteBlock` → `CompleteFile` → `ReadFile`).
- Enforced HDFS write-once-read-many model: files start in `UnderConstruction` state and become immutable after `CompleteFile`.
- Comprehensive unit and integration tests covering error paths, directory operations, and end-to-end workflows using in-memory stores.
- Updated package documentation, version to `0.2.0`, and this changelog.
- All code follows project Go style rules: clear interfaces, explicit error handling, structured logging, and thorough test coverage.

## Phase 1 – Local block storage

- Bumped [`internal/version`](../internal/version/version.go) from `0.0.0-dev` to **`0.1.0`** (first pre-release with functional block storage).
- Added [`internal/block`](../internal/block): `BlockStore` interface, `DiskStore` (files under `<root>/blocks/<shard>/`), `MemoryStore`, and `ContentAddressID` (SHA-256 hex).
- Extended [`cmd/hdfs-cli`](../cmd/hdfs-cli): `block put <src>`, `block get <block-id> <dst>`, global `-block-data-dir` and env `GODFS_BLOCK_DATA_DIR`, and `version` subcommand.
- Unit tests for block stores using temporary directories and shared scenarios across memory and disk backends.

## Phase 0 – Project skeleton and tooling

- Initialized Go module [`go.mod`](../go.mod) and repository layout: [`cmd/namenode`](../cmd/namenode), [`cmd/datanode`](../cmd/datanode), [`cmd/hdfs-cli`](../cmd/hdfs-cli), [`internal/namenode`](../internal/namenode), [`internal/datanode`](../internal/datanode), [`internal/version`](../internal/version), [`pkg/hdfsclient`](../pkg/hdfsclient), [`api/`](../api/).
- Added [`Makefile`](../Makefile) targets: `build` (binaries under `bin/`), `test`, `lint` (golangci-lint), `fmt` (gofmt + pinned `go tool goimports`).
- Added [`.golangci.yml`](../.golangci.yml) and [`.cursor/rules`](../.cursor/rules) / [`AGENTS.md`](../AGENTS.md) for project conventions.
- [`README.md`](../README.md): project purpose, architecture overview, layout table, and how to build, run, and test locally.
- Continuous integration: local `make fmt lint test` documented in README; no committed CI workflow yet (per spec, add when ready).
- Binaries embedded version **`0.0.0-dev`** until Phase 1 (placeholder).
