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
| `cmd/namenode`, `cmd/datanode`, `cmd/hdfs-cli` | Entrypoints (stubs in Phase 0) |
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

## Continuous integration

There is no workflow committed in this repository yet. Before pushing, run:

```bash
make fmt lint test
```

When you add GitHub Actions or GitLab CI, mirror the same steps on `ubuntu-latest`: install Go (from `go.mod`), cache modules, install `golangci-lint`, then `make lint test` (and optionally `make build`).

## License

Apache License 2.0 — see [LICENSE](LICENSE).
