# godfs

Production-oriented distributed file system in Go, inspired by [HDFS](https://hadoop.apache.org/docs/r1.2.1/hdfs_design.html): NameNode (master), DataNodes (workers), large replicated blocks, write-once-read-many semantics, and streaming I/O.

## Architecture (overview)

- **NameNode** — Namespace and metadata; file → blocks, block → replica locations; no file bytes on the master.
- **DataNode** — Stores block files on local disk; serves client block I/O; heartbeats and block reports (later phases).
- **Client** — Metadata via NameNode gRPC; data directly from DataNodes (`pkg/hdfsclient`).

Full requirements, phases, and workflows: [docs/spec.md](docs/spec.md).

## Prerequisites

- [Go](https://go.dev/dl/) 1.25+ (see `go.mod`).
- [Protocol Buffers compiler](https://protobuf.dev/installation/) (`protoc`) and Go plugins `protoc-gen-go` / `protoc-gen-go-grpc` on your `PATH` when regenerating RPC stubs (`make proto`).
- [golangci-lint](https://golangci-lint.run/welcome/install/) for `make lint` (recommended **v1.64.2** or newer; pin the same version in any CI you add later).

## Layout

| Path | Role |
|------|------|
| `cmd/namenode`, `cmd/datanode` | gRPC servers (Phase 3+) |
| `cmd/hdfs-cli` | CLI: `version`, local `block put` / `block get`, cluster `fs` commands |
| `proto/godfs/v1` | Protobuf service definitions |
| `internal/gen/godfs/v1` | Generated Go + gRPC code (`make proto`) |
| `internal/block` | `BlockStore`; disk- and memory-backed implementations |
| `internal/namenode` | Metadata, `NameNodeService`, gRPC transport |
| `internal/datanode` | DataNode gRPC transport |
| `internal/grpcutil` | gRPC status ↔ domain errors |
| `pkg/hdfsclient` | Network `FileSystemClient` |

`go.mod` declares [`tool golang.org/x/tools/cmd/goimports`](https://pkg.go.dev/golang.org/x/tools/cmd/goimports) so `make fmt` runs `go tool goimports` with a version pinned via the module.

## Build and quality gates

```bash
make proto  # regenerate internal/gen from proto (needs protoc + plugins)
make build  # writes bin/namenode, bin/datanode, bin/hdfs-cli
make test
make lint   # requires golangci-lint on PATH
make fmt    # go fmt + go tool goimports
```

## Run a single DataNode cluster (Phase 3)

Start **NameNode**, then **DataNode** (registration runs on DataNode startup). Use **hdfs-cli** with `-namenode` pointing at the NameNode.

```bash
make build

# Terminal 1 — NameNode
./bin/namenode -listen :50051

# Terminal 2 — DataNode (registers with NameNode; clients use -advertise-addr if bind is 0.0.0.0)
./bin/datanode -listen :50052 -namenode localhost:50051 -block-data-dir ./godfs-data/blocks

# Terminal 3 — CLI (cluster filesystem)
./bin/hdfs-cli -namenode localhost:50051 fs put ./README.md /readme.md
./bin/hdfs-cli -namenode localhost:50051 fs cat /readme.md | head
```

Environment variables (see flags in `cmd/namenode/main.go` and `cmd/datanode/main.go`):

- `GODFS_NAMENODE_LISTEN` — NameNode bind address.
- `GODFS_NAMENODE` — NameNode address for DataNode registration and for CLI.
- `GODFS_DATANODE_LISTEN`, `GODFS_DATANODE_ADVERTISE`, `GODFS_DATANODE_ID`, `GODFS_BLOCK_DATA_DIR`.

If the DataNode binds to `0.0.0.0`, set `-advertise-addr` to a host:port **clients** can dial (often `localhost:<port>` for local dev).

## Block store (Phase 1, local CLI only)

Local block blobs bypass the cluster. Default root: `./godfs-data/blocks`. Override with `-block-data-dir` or `GODFS_BLOCK_DATA_DIR`. **Global flags must appear before the subcommand.**

```bash
./bin/hdfs-cli -block-data-dir=/tmp/godfs-blocks block put ./README.md
./bin/hdfs-cli -block-data-dir=/tmp/godfs-blocks block get <block-id> ./out/README.md
```

## Metadata and client library (Phase 2–3)

- `internal/namenode/metadata` — `MetadataStore`, `MemoryStore`.
- `internal/namenode/service` — `NameNodeService` (block IDs `blk-N`, DataNode registration, allocation with replica IDs).
- `pkg/hdfsclient` — `NewFileSystemClient(namenodeAddr)`; talks to NameNode and DataNodes over gRPC.

Example (Go, against a running NameNode; DataNode must be registered):

```go
client, err := hdfsclient.NewFileSystemClient("localhost:50051")
if err != nil { /* ... */ }
defer client.Close()

client.CreateFile(ctx, "/docs/readme.txt", 1)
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
