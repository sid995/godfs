---
name: Phase 1 Block Store
overview: Add `internal/block` with a `BlockStore` interface, a disk-backed implementation with atomic writes and content-addressable CLI workflow, extend `cmd/hdfs-cli` with `block put` / `block get`, unit tests under temp dirs, README examples, and a Phase 1 changelog entry per project rules.
todos:
  - id: block-interface
    content: "Add internal/block/store.go: BlockStore interface, sentinel errors, ContentAddressID"
    status: pending
  - id: mem-disk-impl
    content: Implement MemoryStore and DiskStore (atomic put, sharded paths, slog)
    status: pending
  - id: block-tests
    content: Add table-driven store_test.go for both backends using t.TempDir()
    status: pending
  - id: cli-block
    content: "Extend cmd/hdfs-cli: -block-data-dir, block put/get, env GODFS_BLOCK_DATA_DIR"
    status: pending
  - id: docs-changelog
    content: README block CLI examples + create docs/CHANGELOG.md Phase 1 entry
    status: pending
isProject: false
---

# Phase 1: Local block storage plan

## Context from spec and repo

- [docs/spec.md](docs/spec.md) §3.2: block data is **one file per block** on disk; block metadata may include checksums later. Phase 1 stays local-only (§4 Phase 1).
- Phase 3 will wire DataNode storage to this package; NameNode will assign **opaque block IDs**, not necessarily content hashes. The store should therefore key blobs by **caller-supplied `blockID` strings**, not only by auto-derived hashes.
- Phase 0 layout: [cmd/hdfs-cli/main.go](cmd/hdfs-cli/main.go) is a version-printing stub; [Makefile](Makefile) builds `bin/hdfs-cli`; `internal/block/` does not exist yet. [README.md](README.md) documents build/test but not block CLI.

## Design decisions (no further questions needed)


| Topic                         | Choice                                                                                                                   | Rationale                                                                                                                                                                          |
| ----------------------------- | ------------------------------------------------------------------------------------------------------------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **BlockStore `Put`**          | `Put(ctx, blockID string, data []byte) error`                                                                            | Matches future DataNode `WriteBlock(blockID, …)`; NameNode owns ID allocation.                                                                                                     |
| **CLI `block put`**           | Read file → `blockID = hex(SHA-256(data))` → `Put`                                                                       | Content-addressable ID, integrity implied, easy to demo; no UUID dependency.                                                                                                       |
| **Immutability**              | If path exists and bytes differ → error; same bytes → success (idempotent)                                               | Write-once semantics aligned with HDFS-style blocks.                                                                                                                               |
| **Disk layout**               | `{root}/blocks/{aa}/{fullBlockID}` for hex IDs (2-char shard)                                                            | Avoids huge flat dirs for SHA-256 hex keys; Phase 1 CLI only uses safe hex IDs. Document that arbitrary IDs may need encoding in a later phase if non-file-safe characters appear. |
| **Atomic write**              | Temp file in target shard dir → `Sync` → `Rename`                                                                        | Crash-safe visible block files.                                                                                                                                                    |
| **Optional strategy backend** | Small `MemoryStore` in `mem_store.go`                                                                                    | Satisfies strategy/testing pattern; table tests can run against both `DiskStore` + `MemoryStore` where useful.                                                                     |
| **CLI config**                | Flag `-block-data-dir` (default e.g. `./godfs-data/blocks` or `$PWD/godfs-blocks`) + optional env `GODFS_BLOCK_DATA_DIR` | Operability rule: env + flag; no new config file for Phase 1.                                                                                                                      |
| **CLI parsing**               | `flag` + manual `os.Args` dispatch for subcommands                                                                       | Keeps [go.mod](go.mod) free of runtime CLI dependencies; sufficient for two subcommands.                                                                                           |


## `BlockStore` interface ([internal/block/store.go](internal/block/store.go))

Suggested surface (all methods respect `ctx` cancellation where practical—e.g. check `ctx.Done()` before/after heavy I/O):

```go
type BlockStore interface {
    Get(ctx context.Context, blockID string) ([]byte, error)
    Put(ctx context.Context, blockID string, data []byte) error
    Delete(ctx context.Context, blockID string) error
}
```

Package-level helpers (not on interface):

- `ContentAddressID(data []byte) string` — returns lowercase hex SHA-256 for CLI and tests.
- Sentinel errors: `ErrBlockNotFound`, `ErrBlockExists` (or `ErrBlockConflict`) for wrong-size/existing ID, `ErrInvalidBlockID` for empty or path-unsafe IDs in disk implementation.

Naming: unexported struct `diskStore` (or `DiskStore` with constructor `NewDiskStore`) per [.cursor/rules/go-style.mdc](.cursor/rules/go-style.mdc); exported constructor and errors for callers.

## Disk implementation ([internal/block/disk_store.go](internal/block/disk_store.go))

- **Constructor**: `NewDiskStore(rootDir string) (*DiskStore, error)` — ensures `rootDir` exists or creates it (policy: create parent dirs as needed, or require existing dir—pick one and test it).
- **Path resolution**: validate `blockID` (non-empty, no `/`, `..`, `\`, NUL) for Phase 1 safety; hex SHA-256 from CLI always passes.
- **Get**: open file, `ReadAll` (or size-capped read with a max block size constant for safety—optional guard e.g. 256MiB+epsilon to match future default block size).
- **Put**: shard path, write temp `*.partial` or use `os.CreateTemp` in shard dir, `Write`, `Sync`, `Rename` to final name; handle `EEXIST` / compare existing bytes.
- **Delete**: `Remove` final path; map `os.IsNotExist` to `ErrBlockNotFound` or success (choose delete-idempotency policy and document in tests).
- **Logging**: use `log/slog` at warn/error for operational failures (open/write/rename), with `block_id` and `root` attributes per [.cursor/rules/ops-and-safety.mdc](.cursor/rules/ops-and-safety.mdc).

## In-memory implementation ([internal/block/mem_store.go](internal/block/mem_store.go))

- `map[string][]byte` protected by `sync.RWMutex` (or `sync.Map`); same semantic as disk for Put/Get/Delete and immutability rules.
- Used to demonstrate strategy swap and to speed up selected tests.

## CLI ([cmd/hdfs-cli/main.go](cmd/hdfs-cli/main.go) and possibly small `cmd/hdfs-cli/block.go`)

- Parse: `hdfs-cli [global flags] block put <src>` and `hdfs-cli [global flags] block get <block-id> <dst>`.
- Globals: `-block-data-dir` (with env override).
- Flow:
  - `put`: read `src`, compute ID via `block.ContentAddressID`, `NewDiskStore`, `Put`, print `block_id` to stdout (single line) for scripting.
  - `get`: `Get`, write `dst` atomically (temp + rename) or write then sync.
- Usage text: print helpful message when args wrong; exit codes non-zero on error.
- Keep [internal/version/version.go](internal/version/version.go) usage for `--version` or `version` subcommand if you add one (optional).

```mermaid
flowchart LR
  subgraph cli [hdfs-cli]
    put[block put]
    get[block get]
  end
  subgraph blockpkg [internal/block]
    IF[BlockStore interface]
    Disk[DiskStore]
    Mem[MemoryStore]
  end
  put --> IF
  get --> IF
  Disk -.-> IF
  Mem -.-> IF
```



## Tests ([internal/block/store_test.go](internal/block/store_test.go) and/or `disk_store_test.go`, `mem_store_test.go`)

- **Table-driven** tests per [.cursor/rules/tests.mdc](.cursor/rules/tests.mdc): round-trip Put/Get, Get missing → `ErrBlockNotFound`, Put conflict (same ID different data), Put idempotent same data, Delete.
- Use `t.TempDir()` for `DiskStore`.
- Run the same cases against `MemoryStore` in a shared test loop (`[]struct{ name string; factory func() (block.BlockStore, cleanup) }`) to verify interface behavior.
- Optional: short benchmark `Put`/`Get` for disk (not required for Phase 1 completion).

## Documentation

- **[README.md](README.md)**: New subsection “Block store (Phase 1)” with build reminder, `-block-data-dir` / env, example `block put` / `block get` session (copy-pasteable paths).
- **[docs/CHANGELOG.md](docs/CHANGELOG.md)**: Create file and add Phase 1 entry (project rule in [.cursor/rules/hdfs-core.mdc](.cursor/rules/hdfs-core.mdc) requires changelog per phase).

## Files to add or touch


| Action | Path                                                                                       |
| ------ | ------------------------------------------------------------------------------------------ |
| Create | [internal/block/store.go](internal/block/store.go) — interface, errors, `ContentAddressID` |
| Create | [internal/block/disk_store.go](internal/block/disk_store.go) — disk `BlockStore`           |
| Create | [internal/block/mem_store.go](internal/block/mem_store.go) — in-memory `BlockStore`        |
| Create | [internal/block/store_test.go](internal/block/store_test.go) (split if long)               |
| Modify | [cmd/hdfs-cli/main.go](cmd/hdfs-cli/main.go) (+ optional `block_cmd.go`) — subcommands     |
| Modify | [README.md](README.md) — usage examples                                                    |
| Create | [docs/CHANGELOG.md](docs/CHANGELOG.md) — Phase 1 notes                                     |


## Dependencies and tooling

- **No new Go module dependencies** (`crypto/sha256`, `context`, `log/slog`, `os`, `path/filepath`, `testing` are stdlib).
- `make fmt` already runs `goimports` on `internal/` — new package is included.

## Alignment checklist

- **Repository / DAO**: `BlockStore` in `internal/block`; CLI depends on interface type where practical (construct `*DiskStore` as `BlockStore`).
- **Strategy**: `MemoryStore` + `DiskStore` implement the same interface.
- **Local-only**: synchronous I/O; no goroutine pools required.
- **Forward compatibility**: explicit `blockID` on `Put` supports future NameNode-assigned IDs without changing the interface.

## Implementation order

1. Define errors, `ContentAddressID`, and `BlockStore` in `store.go`.
2. Implement `MemoryStore` (fast feedback for tests).
3. Implement `DiskStore` with atomic put and validation.
4. Write shared table tests for both backends.
5. Extend `hdfs-cli` with global flag + `block` subcommands.
6. Update README and add `docs/CHANGELOG.md`.

