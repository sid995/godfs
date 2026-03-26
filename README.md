# godfs

Production-oriented distributed file system in Go, inspired by [HDFS](https://hadoop.apache.org/docs/r1.2.1/hdfs_design.html): NameNode (master), DataNodes (workers), large replicated blocks, write-once-read-many semantics, and streaming I/O.

## Architecture (overview)

- **NameNode** — Namespace and metadata; file → blocks, block → replica locations; no file bytes on the master.
- **DataNode** — Stores block files on local disk; serves client block I/O; heartbeats and block reports (later phases).
- **Client** — Metadata via NameNode; data directly from DataNodes (`pkg/hdfsclient` in later phases).

Full requirements, phases, and workflows: [docs/spec.md](docs/spec.md).

## Prerequisites

- [Go](https://go.dev/dl/) 1.25+ (see `go.mod`).
- [golangci-lint](https://golangci-lint.run/welcome/install/) for `make lint` (recommended **v1.64.2** or newer; pin the same version in any CI you add later).

## Layout

| Path | Role |
|------|------|
| `cmd/namenode`, `cmd/datanode` | Entrypoints (stubs in Phase 0) |
| `cmd/hdfs-cli` | CLI: `version`, local `block put` / `block get` (Phase 1) |
| `internal/block` | `BlockStore` interface; disk- and memory-backed implementations (Phase 1) |
| `internal/namenode`, `internal/datanode` | Implementation details (not importable by external modules) |
| `pkg/hdfsclient` | Public client API (stubs in Phase 0) |
| `api/` | Reserved for API specs (protobuf/OpenAPI, etc.) |

`go.mod` declares [`tool golang.org/x/tools/cmd/goimports`](https://pkg.go.dev/golang.org/x/tools/cmd/goimports) so `make fmt` runs `go tool goimports` with a version pinned via the module.

## Build and quality gates

```bash
make build   # writes bin/namenode, bin/datanode, bin/hdfs-cli
make test
make lint    # requires golangci-lint on PATH
make fmt     # go fmt + go tool goimports (version from go.mod `tool` directive)
```

Run binaries:

```bash
./bin/namenode
./bin/datanode
./bin/hdfs-cli
```

## Block store (Phase 1)

Local block blobs are stored under a configurable root directory. Default: `./godfs-data/blocks`. Override with `-block-data-dir` or the environment variable `GODFS_BLOCK_DATA_DIR`. **Global flags must appear before the subcommand.**

```bash
make build

# Store a file; prints the content-addressed block id (lowercase hex SHA-256)
./bin/hdfs-cli -block-data-dir=/tmp/godfs-blocks block put ./README.md

# Fetch by block id into a destination file
./bin/hdfs-cli -block-data-dir=/tmp/godfs-blocks block get <block-id> ./out/README.md
```

## Metadata & Client Library (Phase 2)

Phase 2 adds in-memory metadata management and a client library:

- `internal/namenode/metadata.MetadataStore` + `MemoryStore` for namespace and block mappings
- `internal/namenode/service.NameNodeService` for business logic and block ID allocation
- `pkg/hdfsclient.FileSystemClient` coordinating metadata and block storage

Key concepts:
- Write-once-read-many: files are created, written to via blocks, then completed
- Hierarchical namespace with directories
- Files start in `UnderConstruction` state and become immutable after `CompleteFile`

Example usage (in Go):

```go
meta := metadata.NewMemoryStore()
nn := service.NewNameNodeService(meta)
bs := block.NewMemoryStore()
client := hdfsclient.NewFileSystemClient(nn, bs)

client.CreateFile(ctx, "/docs/readme.txt", 3)
client.WriteBlock(ctx, "/docs/readme.txt", []byte("content..."))
client.CompleteFile(ctx, "/docs/readme.txt")
data, _ := client.ReadFile(ctx, "/docs/readme.txt")
```

See [docs/CHANGELOG.md](docs/CHANGELOG.md) and [docs/spec.md](docs/spec.md) for details.

## Continuous integration

There is no workflow committed in this repository yet. Before pushing, run:

```bash
make fmt lint test
```

When you add GitHub Actions or GitLab CI, mirror the same steps on `ubuntu-latest`: install Go (from `go.mod`), cache modules, install `golangci-lint`, then `make lint test` (and optionally `make build`).

## License

Apache License 2.0 — see [LICENSE](LICENSE).
