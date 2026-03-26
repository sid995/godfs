# Changelog

**Current release:** `0.2.0` — see [`internal/version`](../internal/version/version.go) (`Version` is imported by all `cmd/*` binaries).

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
