---
name: Phase 3 gRPC networking
overview: Split godfs into separate NameNode and DataNode processes using gRPC, add registration so block allocation returns reachable replica addresses, refactor `pkg/hdfsclient` to use control-plane and data-plane RPCs, and extend `hdfs-cli` with filesystem commands that exercise the full path.
todos:
  - id: proto-codegen
    content: Add proto/godfs/v1 (NameNode + DataNode services), buf or go generate, internal gen package + grpc deps
    status: completed
  - id: nn-grpc
    content: NameNode registry + grpcserver wrapping NameNodeService; AllocateBlock sets DataNodeIDs; map errors to status codes
    status: completed
  - id: dn-grpc
    content: DataNode grpcserver (streaming Read/Write, DeleteBlock); cmd/datanode wiring + Register on startup
    status: completed
  - id: hdfsclient
    content: Refactor pkg/hdfsclient to gRPC; connection cache to DataNodes; integration-style tests
    status: completed
  - id: cli-fs
    content: "hdfs-cli: -namenode, fs subcommands using new client; document local block vs cluster fs"
    status: completed
  - id: docs-changelog
    content: README runbook + docs/CHANGELOG.md for Phase 3
    status: completed
isProject: false
---

# Phase 3: Network split (gRPC) — implementation plan

## Context from spec and code

- [docs/spec.md](docs/spec.md) §3.3.1–3.3.2: reads flow **Client → NameNode (locations) → DataNode (bytes)**; writes flow **allocate on NameNode → write to DataNode → update NameNode**.
- Today `[NameNodeService.AllocateBlock](internal/namenode/service/service.go)` creates `[BlockMeta](internal/namenode/metadata/store.go)` with **empty** `DataNodeIDs`, so the client has no data-plane target after Phase 3 unless registration and allocation are extended.
- `[BlockStore](internal/block/store.go)` is **full-block** `Get`/`Put`/`Delete` (no offset API). DataNode RPCs can still expose **offset/length** by slicing the result of `Get` inside the handler (acceptable for Phase 3; true streaming-from-disk can follow later).
- `[cmd/namenode/main.go](cmd/namenode/main.go)` and `[cmd/datanode/main.go](cmd/datanode/main.go)` are placeholders; `[cmd/hdfs-cli](cmd/hdfs-cli/main.go)` only implements **local** `block put|get` — new `**fs`** (or similar) commands are needed to satisfy “CLI uses the updated client across the network.”

## Architecture (Phase 3)

```mermaid
flowchart LR
  subgraph control [Control plane]
    CLI[hdfs-cli]
    NN[NameNode gRPC]
    CLI --> NN
  end
  subgraph data [Data plane]
    DN[DataNode gRPC]
    CLI --> DN
  end
  DN -->|"RegisterDataNode on startup"| NN
```



**DataNode identity (your clarification):** use a **stable string ID** (default: flag `--datanode-id`, e.g. hostname-based or user-supplied UUID) **plus** a separate **gRPC advertise address** (`host:port` reachable by **clients**, not necessarily the bind address). NameNode stores `id -> rpc_address` in an in-memory registry (single node: reject or replace a second registration — pick **replace** for simpler dev restarts, or **reject** for stricter semantics; recommend **replace** with a structured log warning).

## 1. Protocol buffers and codegen

**Location:** add versioned protos under e.g. `[proto/godfs/v1/](proto/godfs/v1/)` (matches spec’s `internal/proto/` intent while keeping `internal/` for Go-only implementation; generated Go can still land in `internal/gen/...` or `internal/proto/godfs/v1`).

**Suggested files:**

- `namenode.proto` — service `NameNode`:
  - `RegisterDataNode` — `datanode_id`, `rpc_address` (client-visible endpoint).
  - `Mkdir`, `CreateFile`, `CompleteFile`, `DeletePath`, `ListDir`, `GetFileInfo`.
  - `AllocateBlock` — `file_path` → `block_id` + `replicas` (populate from registry; **fail** with `FailedPrecondition` if no DataNode registered).
  - `UpdateBlock` — `file_path`, `block_id`, `size`, `checksum`.
  - `GetBlockLocations` — `file_path` → repeated `BlockLocation { block_id, size, checksum, repeated Replica { datanode_id, rpc_address } }` (addresses from registry lookup by id; if id missing, surface error).
- `datanode.proto` — service `DataNode`:
  - `ReadBlock(ReadBlockRequest)` — **server-streaming** response chunks (`ReadBlockRequest`: `block_id`, `offset`, `length`; stream `data` chunks) to avoid hard-coding huge unary limits and to align with large blocks.
  - `WriteBlock` — **client-streaming**: first message carries `block_id`; following messages carry `data`; final `WriteBlockResponse` echoes `bytes_written` / error. Handler assembles payload and calls `BlockStore.Put` once (Phase 3 simplicity; still uses streaming on the wire).

**Dependencies:** add `google.golang.org/grpc`, `google.golang.org/protobuf`, and a small codegen story (`buf generate` **or** `go generate` with `protoc` + `protoc-gen-go` + `protoc-gen-go-grpc`). Document the chosen path in README/Makefile.

**Alignment:** map domain errors (`[metadata` sentinel errors](internal/namenode/metadata/store.go), `[block` errors](internal/block/store.go)) to `google.golang.org/grpc/status` codes (`NotFound`, `AlreadyExists`, `FailedPrecondition`, etc.) in a shared helper (e.g. `internal/grpcutil/status.go`).

## 2. NameNode server

**Entrypoint:** expand `[cmd/namenode/main.go](cmd/namenode/main.go)`:

- Flags/env: listen address (`-listen` / `GODFS_NAMENODE_LISTEN`, default e.g. `:50051`), optional log level.
- Construct `metadata.NewMemoryStore()`, `service.NewNameNodeService`, wrap in a **gRPC registrar** that also holds the **DataNode registry** (mutex-protected `map[string]string` id→address).
- Start `grpc.NewServer` with **structured logging** (`log/slog`) on RPC boundaries (method, path, block_id, datanode_id per [.cursor/rules/ops-and-safety.mdc](.cursor/rules/ops-and-safety.mdc)).
- **Graceful shutdown:** `signal.Notify` + `GracefulStop` with context timeout.

**Implementation package:** e.g. `internal/namenode/grpcserver/` (or `transport/grpc/`):

- Type embedding or wrapping `*service.NameNodeService`.
- `AllocateBlock`: after generating block id via existing service logic, **set** `BlockMeta.DataNodeIDs` to the registered id(s) — Phase 3 only the **single** registered node — before `AddBlock` (either extend `NameNodeService` with an optional “placement hook” or pass pre-filled `DataNodeIDs` into metadata — cleanest: add `RegisterDataNode` + `RegisteredReplica() (id string, addr string, ok bool)` on a small **coordinator** type used by both gRPC and `AllocateBlock`, avoiding leaking registry into `MemoryStore`).

**Concrete recommendation:** add methods on `NameNodeService` (or a new `internal/namenode/coordinator.go`):

- `RegisterDataNode(ctx, id, rpcAddr string) error`
- `AllocateBlock` updated to fill `DataNodeIDs` when registering the single replica (keep block ID generation in service).

`GetBlockLocations` gRPC handler: read `[]metadata.BlockMeta` from existing service, **attach** `rpc_address` from registry for each `datanode_id`.

## 3. DataNode server

**Entrypoint:** expand `[cmd/datanode/main.go](cmd/datanode/main.go)`:

- Flags/env: **bind** listen (`-listen`), **advertise** address (`-advertise-addr` / `GODFS_DATANODE_ADVERTISE`, default = listen if not set), block data dir (`GODFS_BLOCK_DATA_DIR`), **NameNode dial target** (`-namenode` / `GODFS_NAMENODE`), **datanode id** (`-datanode-id` / `GODFS_DATANODE_ID`).
- Open `block.NewDiskStore(root)` (same as Phase 1).
- Dial NameNode gRPC, call `RegisterDataNode`, log result; exit non-zero on failure (startup registration is required for a usable cluster).
- Serve `DataNode` gRPC, delegating to `BlockStore`; enforce `context` cancellation on long streams.

**Implementation package:** e.g. `internal/datanode/grpcserver/` — streaming read/write as above.

## 4. Client library (`pkg/hdfsclient`)

**Refactor** `[pkg/hdfsclient/fsclient.go](pkg/hdfsclient/fsclient.go)`:

- Replace `NewFileSystemClient(nn *service.NameNodeService, bs block.BlockStore)` with something like `NewFileSystemClient(nnConn *grpc.ClientConn, dialDataNode func(ctx, addr string) (*grpc.ClientConn, error))` **or** hold a `namenode` stub + a small **connection cache** keyed by `rpc_address` for DataNode stubs.
- Implement existing methods using:
  - NameNode RPCs for metadata and `AllocateBlock` / `UpdateBlock` / `GetBlockLocations`.
  - For `WriteBlock` / `ReadFile` / `DeleteFile`: use **replica address** from `GetBlockLocations` / `AllocateBlock` response (not local `BlockStore`).
- **DeleteFile:** NameNode `DeletePath` then best-effort `DataNode.DeleteBlock` RPC (add proto RPC `DeleteBlock` mirroring `BlockStore.Delete`) for each block’s primary replica address from metadata; tolerate failures with structured client-side logs (mirrors current “continue” behavior but over network).

**Tests:** `[pkg/hdfsclient/fsclient_test.go](pkg/hdfsclient/fsclient_test.go)` should stop wiring in-process `NameNodeService` + `MemoryStore` for the main lifecycle test, or split:

- **Integration-style:** start in-process gRPC servers on `bufconn` or `127.0.0.1:0` with `MemoryStore` + `MemStore`/`DiskStore` temp dir, register DataNode, run existing scenarios.
- Keep unit tests fast; optional `-short` skip for heavier tests.

## 5. CLI integration

Update `[cmd/hdfs-cli/main.go](cmd/hdfs-cli/main.go)`:

- Global flag `GODFS_NAMENODE` / `-namenode` (required for fs commands).
- Add subcommands that construct `hdfsclient` over gRPC, e.g.:
  - `fs mkdir <path>`, `fs create <path>`, `fs put <local-src> <dst-path>` (create + one or more blocks + complete), `fs cat <path>`, `fs rm <path>`, `fs ls <path>`, `fs stat <path>`.

Keep existing `**block put|get`** as **local disk** debugging tools (document that they bypass NameNode/DataNode), unless you explicitly want them to target a DataNode — default plan: **leave local block commands**, add **network fs commands**.

## 6. Configuration and operability

- Centralize defaults (block dir, ports) in a tiny `internal/config` or package-level constants; **validate on startup** (empty advertise addr, invalid paths).
- **Logging:** slog with component=`namenode`/`datanode`, fields `datanode_id`, `block_id`, `path`.
- **Metrics (lightweight for Phase 3):** optional `grpc_prometheus` or a few counters — rules ask for Prometheus-compatible exposition; minimum viable: one `/metrics` HTTP listener on NameNode only, or defer with a TODO — recommend **registering basic gRPC interceptors + process metrics** if time permits, otherwise document as Phase 8 follow-up and still log RPC errors.

## 7. Docs and changelog

- Update [docs/CHANGELOG.md](docs/CHANGELOG.md) per workspace rule after implementation.
- README: how to run three processes (order: NameNode → DataNode → CLI), env vars, and example `fs put` / `fs cat`.

## 8. Implementation order (step-by-step)

1. Add module deps + proto definitions + codegen pipeline.
2. Implement DataNode gRPC server + unit tests (bufconn) against `block.MemStore`.
3. Implement NameNode registry + gRPC server wrapping `NameNodeService` + error mapping; extend allocation to set replica id.
4. DataNode `main`: disk store + register + serve.
5. NameNode `main`: memory metadata + serve.
6. Refactor `pkg/hdfsclient` to gRPC; rewrite/extend tests.
7. Extend `hdfs-cli` with `fs` commands and flags.
8. Add one **integration test** (script or Go test) that starts NN+DN (or uses testcontainers pattern with subprocess — simplest: `go test` with dynamic ports).
9. CHANGELOG + README.

## Key risks / explicit tradeoffs

- **Large blocks:** streaming RPCs for read/write avoid default 4 MB gRPC limits without giant unary config.
- **Advertise vs bind:** without `-advertise-addr`, clients on another host will break — document clearly.
- `**pkg` importing `internal`:** already true today for metadata/block; acceptable within this repo; generated pb Go should live under `internal/...` if you want to hide generated types from external consumers later — for now hdfsclient can import the same generated package.

