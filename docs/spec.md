# HDFS-in-Go – Complete Specification

## 1 Project Overview

### 1.1 Goals

- Build a production-oriented, distributed file system inspired by HDFS, implemented in Go.
- Support:
  - Large files (GB–TB).
  - Write-once-read-many access model.
  - High throughput streaming reads/writes.
  - Fault tolerance via replication and automatic recovery.

### 1.2 Non-goals (for this version)

- Full POSIX semantics.
- Low-latency random read/write workloads.
- Multi-tenant SaaS features (billing, quotas, multi-cluster federation) beyond basic per-file replication.

---

## 2 Core Concepts & Requirements

### 2.1 HDFS Alignment

- Inspired by HDFS architecture:
  - Master/slave: NameNode (master) and DataNodes (workers).
  - Files split into large blocks (e.g., 128 MB).
  - Each block replicated across multiple DataNodes.
  - Write-once-read-many files; once written and closed, files are immutable except appends/truncates.
  - Single writer per file at any time.

### 2.2 Consistency Model

- Write-once-read-many:
  - A file is created, written, and closed; after that it is immutable except appends/truncates.
- Single writer per file:
  - At most one client may write to a file at any given time.
- Readers:
  - Multiple readers can read the same file concurrently.
  - Readers may see partially written data only before the file is closed.

### 2.3 Fault Tolerance & Availability

- Hardware failure is the norm; system must detect and recover automatically.
- Data availability via replication:
  - Configurable replication factor (default 3).
  - Automatic re-replication when replicas are lost.
- NameNode metadata must be persistent and recoverable.

### 2.4 Performance & Scale

- Optimize for high throughput streaming I/O, not low latency.
- Support large files and high aggregate bandwidth across hundreds of nodes.

---

## 3 Architecture Overview

### 3.1 Components

- NameNode
  - Manages file system namespace and metadata.
  - Maintains:
    - File → block list mapping.
    - Block → DataNode IDs mapping.
  - Does not store file data content.
  - Coordinates block placement and replication.
- DataNode
  - Stores actual data blocks on local disk.
  - Serves read/write requests from clients.
  - Sends heartbeats and block reports to NameNode.
  - Replicates blocks on NameNode instruction.
- Client
  - Talks to NameNode for metadata operations.
  - Talks directly to DataNodes for block I/O.

### 3.2 Data Model

- File metadata
  - Path, name, permissions, owner, group.
  - Size, creation/modification time.
  - List of block IDs.
  - Replication factor.
- Block metadata
  - Block ID.
  - File ID.
  - Size, checksum.
  - List of DataNode IDs currently storing replicas.
- Block data
  - On disk: one file per block.
  - Optional metadata file for checksums and block info.

### 3.3 Workflows

#### 3.3.1 Read Path

1. Client asks NameNode for block locations of a file.
2. NameNode returns list of blocks and DataNode locations for each.
3. Client reads block data directly from a DataNode.

#### 3.3.2 Write Path

1. Client asks NameNode to create a file and allocate a new block.
2. NameNode:
  - Creates file metadata.
  - Chooses DataNodes for replicas and returns them to client.
3. Client writes data to the first DataNode.
4. DataNode writes locally and forwards data to the next DataNode in the pipeline.
5. Last DataNode acknowledges back along the pipeline.
6. Client notifies NameNode when block is complete.
7. NameNode updates block state and may trigger re-replication if needed.

---

## 4 Phase‑by‑phase development plan

This is tuned for a *production‑oriented* Go implementation of an HDFS‑like system, aligned with HDFS’ core design: write‑once‑read‑many, large blocks, master–worker (NameNode/DataNode), and heavy emphasis on fault detection and automatic recovery.

### Phase 0 – Project skeleton & CI

Goal: Create a clean repo and tooling foundation that all later phases build on.

Scope:

- Go module and basic project layout.
- Make / just / scripts for common tasks.
- Linting and CI (GitHub Actions or similar).
- Initial README and CONTRIBUTING.

Key deliverables:

- `go mod init` and directory structure:
  - `cmd/namenode/`, `cmd/datanode/`, `cmd/hdfs-cli/`
  - `internal/namenode/`, `internal/datanode/`, `internal/block/`, `internal/proto/`, etc.
- `Makefile` or `justfile` with targets: `build`, `test`, `lint`, `fmt`.
- CI workflow that runs `make lint test` on every push.
- README with:
  - Project purpose and architecture overview.
  - How to build, run, and test.

Non‑goals:

- No distributed features yet.
- No HDFS semantics yet—just project plumbing.

---

### Phase 1 – Local block storage (single node)

Goal: Implement a local block store that can store blocks on disk and be used by later phases.

Scope:

- Define a `BlockStore` interface in `internal/block`.
- Implement a disk‑backed `BlockStore` using files under a data directory.
- Basic CLI commands `block put` and `block get`.

Key deliverables:

- `internal/block`
  - `store.go` – `BlockStore` interface.
  - `disk_store.go` – disk implementation.
- `cmd/hdfs-cli`
  - Subcommands `block put <src>`, `block get <block-id> <dst>`.
- Unit tests using temp directories.
- README usage examples for the block CLI.

Non‑goals:

- No replication, no network, no NameNode.
- No erasure coding; only simple file storage.

---

### Phase 2 – In‑memory NameNode metadata (single process)

Goal: Implement an in‑memory NameNode that manages the namespace and block map, but without persistence or HA.

Scope:

- Define `MetadataStore` interface.
- In‑memory implementation of:
  - File namespace (directories, files, permissions).
  - File → block list mapping.
  - Block → DataNode IDs mapping.
- Simple client API library (`pkg/hdfsclient`) for:
  - `CreateFile`, `DeleteFile`, `GetFileInfo`.
  - `GetBlockLocations`.

Key deliverables:

- `internal/namenode`
  - `metadata/` – namespace and block map structures.
  - `service/` – core NameNode logic.
- `pkg/hdfsclient`
  - Simple client talking to an in‑process NameNode (no network yet).
- Unit tests for metadata operations.
- Document in README: file system operations supported and limitations.

Non‑goals:

- No persistence, no HA, no heartbeats.
- No multi‑process deployment.

---

### Phase 3 – Single DataNode RPC + basic read/write

Goal: Introduce a single DataNode process and client–DataNode RPC, so you can read/write blocks via the network.

Scope:

- Define a simple RPC/HTTP protocol for DataNode:
  - `ReadBlock(blockID, offset, length)`
  - `WriteBlock(blockID, dataStream)`
- Implement DataNode server in `internal/datanode/service`.
- Update CLI client to:
  - Ask NameNode for block locations.
  - Read/write directly to the DataNode.

Key deliverables:

- `internal/datanode`
  - `service/` – DataNode RPC server.
  - `storage/` – uses `BlockStore` from Phase 1.
- `pkg/hdfsclient`
  - Network client to DataNode.
- Integration test:
  - Start NameNode + DataNode in memory or separate processes.
  - Write a file, read it back, verify contents.

Non‑goals:

- No replication, no heartbeats, no re‑replication.
- Only one DataNode.

---

### Phase 4 – Heartbeats, block reports, and re‑replication

Goal: Add the core fault‑tolerance mechanisms: heartbeats, block reports, and automatic re‑replication when blocks are under‑replicated.

Scope:

- Define heartbeat and block report protocol between DataNode and NameNode.
- NameNode:
  - Track live DataNodes via heartbeats.
  - Maintain block → DataNode mapping from block reports.
  - Detect failed DataNodes (timeout) and mark blocks under‑replicated.
  - Background re‑replication worker to copy blocks from healthy replicas to new DataNodes.
- DataNode:
  - Periodic heartbeat and block report sender.
  - Ability to replicate a block from another DataNode on NameNode instruction.

Key deliverables:

- `internal/namenode`
  - `heartbeat/`, `replication/` packages.
- `internal/datanode`
  - Heartbeat and block report client.
- Integration tests:
  - Simulate DataNode failure and verify re‑replication.
  - Verify block counts and replication factor.

Non‑goals:

- Still single‑leader NameNode (no HA).
- No sophisticated placement policies.

---

### Phase 5 – Multi‑DataNode, replication pipeline, placement policy

Goal: Support multiple DataNodes and proper HDFS‑like write pipeline and rack‑aware placement.

Scope:

- NameNode:
  - Block placement policy interface and default implementation (e.g., rack‑aware: favor different racks for replicas).
  - For each block, choose a pipeline of DataNodes for replication.
- Client:
  - Implement write pipeline: client writes to first DataNode, which forwards to second, etc. (similar to HDFS replication pipelining).
- DataNode:
  - Pipeline logic: receive data, write locally, forward to next DataNode.

Key deliverables:

- `internal/namenode/placement` – block placement policy.
- Updated client and DataNode to support pipeline writes.
- Tests:
  - Multi‑DataNode cluster.
  - Verify replication factor and placement constraints.

Non‑goals:

- No NameNode HA yet.
- No snapshots, quotas, or advanced features.

---

### Phase 6 – NameNode persistence & recovery

Goal: Make NameNode durable: write‑ahead log and snapshots, so it can restart without losing metadata.

Scope:

- NameNode:
  - Write‑ahead log (edit log) for every metadata change.
  - Snapshot (fsimage) of in‑memory metadata.
  - On startup: replay edit log into snapshot.
- DataNode:
  - Persist block metadata on disk (already done in Phase 1).
  - On startup, scan disk and rebuild block report for NameNode.

Key deliverables:

- `internal/namenode`
  - `editlog/`, `snapshot/` packages.
- Integration tests:
  - Restart NameNode and verify metadata recovery.
  - Restart DataNode and verify block reports.

Non‑goals:

- Still single NameNode (HA later).
- No multi‑tenant features.

---

### Phase 7 – NameNode HA via Raft

Goal: Introduce a highly available NameNode cluster using Raft for consensus and failover.

Scope:

- Run a small Raft cluster (3 or 5 nodes) for metadata.
- Leader handles all writes; followers replicate log.
- Automatic leader election on failure.
- DataNodes talk to leader; followers can serve reads (optional optimization).

Key deliverables:

- `internal/namenode/raft` – Raft integration.
- Configuration for multiple NameNode nodes.
- Tests:
  - Kill leader NameNode, verify new leader elected.
  - Ensure no metadata loss.

Non‑goals:

- No multi‑NameNode federation yet.
- No cross‑cluster replication.

---

### Phase 8 – Hardening: metrics, logging, chaos testing, security

Goal: Make the system production‑ready in terms of observability, security, and robustness.

Scope:

- Structured logging and metrics (Prometheus/OpenTelemetry).
- Basic security:
  - TLS for RPC, simple authentication/authorization.
- Chaos tests:
  - Randomly kill DataNodes and NameNodes, verify automatic recovery.
- Documentation:
  - Architecture diagrams.
  - Admin guide and runbooks.

Key deliverables:

- `internal/observability` – logging/metrics.
- Security configuration and docs.
- Chaos test suite.
- Final README and CONTRIBUTING updates.

Non‑goals:

- Advanced features: snapshots, quotas, erasure coding can be later phases.

---

## 5 Non-Functional Requirements

- Language: Go.
- License: (you choose, e.g., Apache 2.0).
- Testing: Unit + integration + chaos tests.
- Observability: Structured logs, metrics, traces.
- Operability: Configuration via files/env vars, graceful shutdown, safe restarts.

---

## 6 Release Strategy

- Each phase corresponds to a milestone branch and release tag.
- CI must be green before merging each phase.
- Documentation updated with each phase.

