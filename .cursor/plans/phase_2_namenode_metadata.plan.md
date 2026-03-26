---
name: Phase 2 NameNode Metadata
overview: Implement an in-memory NameNode metadata manager that provides a hierarchical file system namespace, file-to-block mappings, and block metadata tracking, plus a client library that coordinates metadata operations with the existing BlockStore.
todos:
  - id: metadata-interface
    content: "Create `internal/namenode/metadata/store.go`: MetadataStore interface, FileInfo/BlockMeta/DirEntry types, sentinel errors, path validation helper"
    status: completed
  - id: memory-store
    content: "Create `internal/namenode/metadata/memory_store.go`: MemoryStore with flat inode map + child sets, all MetadataStore methods, RWMutex concurrency"
    status: completed
  - id: memory-store-tests
    content: "Create `internal/namenode/metadata/memory_store_test.go`: table-driven tests for all operations including error paths and edge cases"
    status: completed
  - id: namenode-service
    content: "Create `internal/namenode/service/service.go`: thin NameNodeService wrapping MetadataStore with block ID generation and structured logging"
    status: completed
  - id: fsclient
    content: "Create `pkg/hdfsclient/fsclient.go`: FileSystemClient coordinating NameNodeService + BlockStore for full file create/write/read/delete workflows"
    status: completed
  - id: fsclient-tests
    content: "Rewrite `pkg/hdfsclient/fsclient_test.go`: end-to-end tests using MemoryStore + block.MemoryStore for full file lifecycle"
    status: completed
  - id: docs-version
    content: Update docs/CHANGELOG.md, README.md, internal/version/version.go, and package doc.go files
    status: completed
isProject: false
---

# Phase 2: In-Memory NameNode Metadata

## Architecture Overview

```mermaid
graph TD
    CLI["cmd/hdfs-cli"]
    FSClient["pkg/hdfsclient.FileSystemClient"]
    NNService["internal/namenode/service.NameNodeService"]
    MetaStore["internal/namenode/metadata.MetadataStore (interface)"]
    MemImpl["internal/namenode/metadata.MemoryStore"]
    BlockStore["internal/block.BlockStore"]

    CLI --> FSClient
    FSClient --> NNService
    FSClient --> BlockStore
    NNService --> MetaStore
    MetaStore -.-> MemImpl
```



**Three layers:**

- **MetadataStore** (interface + in-memory impl) -- pure metadata CRUD, knows nothing about data
- **NameNodeService** -- thin business logic: block ID generation, file lifecycle enforcement
- **FileSystemClient** -- user-facing coordinator: talks to NameNodeService for metadata, BlockStore for data

---

## Design Decisions

### Directory hierarchy: Hybrid flat map + child sets

Use a flat `map[string]*inode` keyed by absolute path for O(1) lookups. Each directory inode additionally holds a `children map[string]struct{}` for O(1) child listing. This avoids tree-pointer traversal while still supporting efficient `ListDir`.

The root directory `/` is created automatically when the store is initialized.

### File lifecycle: Create -> AddBlock(s) -> Complete

Per the write-once-read-many model:

```mermaid
stateDiagram-v2
    [*] --> UnderConstruction: CreateFile
    UnderConstruction --> UnderConstruction: AddBlock
    UnderConstruction --> Complete: CompleteFile
    Complete --> [*]: Delete
    UnderConstruction --> [*]: Delete
```



- **UnderConstruction**: File is open for writing. Blocks can be added. Cannot be read (returns error).
- **Complete**: File is sealed. No more blocks can be added. Reads are allowed. File is immutable.
- A file can be deleted in either state.

### Block ID generation

The `NameNodeService` generates block IDs using a UUID (via `crypto/rand`) rather than content-addressing. This matches HDFS semantics where the NameNode assigns block IDs *before* data is written. The `block.ContentAddressID` from Phase 1 remains available for the CLI's `block put` command but is not used in the metadata flow.

---

## Files to Create

### 1. `internal/namenode/metadata/store.go` -- Interface + Types

```go
package metadata

type FileState int
const (
    FileUnderConstruction FileState = iota
    FileComplete
)

type FileInfo struct {
    Path        string
    Size        int64
    Replication int
    State       FileState
    BlockIDs    []string
    CreatedAt   time.Time
    ModifiedAt  time.Time
}

type BlockMeta struct {
    BlockID     string
    Size        int64
    Checksum    string
    DataNodeIDs []string
}

type DirEntry struct {
    Name  string
    IsDir bool
}

// Sentinel errors
var (
    ErrNotFound       = errors.New("path not found")
    ErrAlreadyExists  = errors.New("path already exists")
    ErrNotDirectory   = errors.New("not a directory")
    ErrNotFile        = errors.New("not a file")
    ErrFileNotOpen    = errors.New("file not open for writing")
    ErrFileComplete   = errors.New("file is complete and immutable")
    ErrDirNotEmpty    = errors.New("directory not empty")
    ErrInvalidPath    = errors.New("invalid path")
    ErrParentNotFound = errors.New("parent directory not found")
)

type MetadataStore interface {
    // Namespace
    Mkdir(ctx context.Context, path string) error
    ListDir(ctx context.Context, path string) ([]DirEntry, error)
    Stat(ctx context.Context, path string) (*FileInfo, error)

    // File lifecycle
    CreateFile(ctx context.Context, path string, replication int) error
    CompleteFile(ctx context.Context, path string) error
    Delete(ctx context.Context, path string) error

    // Block management
    AddBlock(ctx context.Context, filePath string, blk BlockMeta) error
    GetBlocks(ctx context.Context, filePath string) ([]BlockMeta, error)
}
```

Key design notes:

- `Stat` returns `*FileInfo` for files; for directories it returns a `FileInfo` with `State` unset and `BlockIDs` nil (or we can make it return a distinct `NodeInfo` -- simpler to reuse `FileInfo` with an `IsDir` field added).
- `Delete` works on both files and empty directories (consistent with most FS APIs).
- `AddBlock` only succeeds on files in `FileUnderConstruction` state.
- `GetBlocks` only succeeds on files in `FileComplete` state (enforces read-after-close).
- All paths are absolute (start with `/`).

### 2. `internal/namenode/metadata/memory_store.go` -- In-Memory Implementation

Internal data structure:

```go
type nodeKind int
const (
    kindDir  nodeKind = iota
    kindFile
)

type inode struct {
    name     string
    kind     nodeKind
    parent   string        // parent path (for upward traversal)

    // dir-only
    children map[string]struct{}

    // file-only
    state       FileState
    replication int
    blocks      []BlockMeta
    size        int64
    createdAt   time.Time
    modifiedAt  time.Time
}
```

Storage:

```go
type MemoryStore struct {
    mu    sync.RWMutex
    nodes map[string]*inode   // path -> inode
}
```

Constructor initializes with root `/` as a directory node. All mutating methods acquire a write lock; read methods acquire a read lock.

Path validation helper: reject empty, non-absolute, trailing slashes (except `/`), `..` components, double slashes.

Method-by-method behavior:

- **Mkdir**: Validates parent exists and is a dir, creates dir inode, adds to parent's children.
- **ListDir**: Returns sorted `[]DirEntry` from directory's children map.
- **Stat**: Looks up inode, returns `FileInfo` (with `IsDir` field -- I'll add this to the struct).
- **CreateFile**: Validates parent exists, path doesn't exist, creates file inode in `UnderConstruction`.
- **CompleteFile**: Validates file exists and is `UnderConstruction`, transitions to `Complete`.
- **Delete**: For files: removes inode and parent's child entry. For dirs: fails if non-empty (except if the dir has no children).
- **AddBlock**: Validates file exists and is `UnderConstruction`, appends block, updates size and modifiedAt.
- **GetBlocks**: Validates file exists and is `Complete`, returns a copy of the block list.

### 3. `internal/namenode/metadata/memory_store_test.go` -- Unit Tests

Table-driven tests covering:

- **Mkdir**: create root-level dir, nested dirs, duplicate dir error, parent-not-found error
- **CreateFile**: create file, duplicate error, parent-not-found error, create inside non-dir error
- **AddBlock**: add to open file, reject add to complete file, reject add to nonexistent file
- **CompleteFile**: complete an open file, reject double-complete, reject complete on nonexistent
- **GetBlocks**: retrieve blocks from complete file, reject on open file, reject on nonexistent
- **Stat**: stat file, stat dir, stat nonexistent
- **ListDir**: list empty dir, list populated dir, list nonexistent
- **Delete**: delete file, delete empty dir, reject non-empty dir delete, delete nonexistent (idempotent or error -- decide: error for consistency)
- **Path validation**: various invalid paths rejected

### 4. `internal/namenode/service/service.go` -- NameNode Service

```go
type NameNodeService struct {
    meta   metadata.MetadataStore
    logger *slog.Logger
    mu     sync.Mutex
    nextID uint64  // monotonic block ID counter
}
```

Methods:

- **CreateFile(ctx, path, replication)** -- delegates to `meta.CreateFile`, logs event
- **AllocateBlock(ctx, filePath)** -- generates a block ID (`blk_<counter>`), calls `meta.AddBlock` with empty `BlockMeta` (size/checksum filled later), returns the block ID
- **CompleteBlock(ctx, filePath, blockID, size, checksum)** -- updates the block's metadata (size, checksum) after data is written. This requires adding an `UpdateBlock` method to `MetadataStore` or handling it via `AddBlock` semantics where the block is first registered, then updated.
- **CompleteFile(ctx, path)** -- delegates to `meta.CompleteFile`
- **GetFileInfo(ctx, path)** -- delegates to `meta.Stat`
- **GetBlockLocations(ctx, path)** -- delegates to `meta.GetBlocks`
- **DeleteFile(ctx, path)** -- delegates to `meta.Delete`
- **Mkdir(ctx, path)** -- delegates to `meta.Mkdir`
- **ListDir(ctx, path)** -- delegates to `meta.ListDir`

The service is intentionally thin for Phase 2. It will grow significantly in Phase 4+ (heartbeats, replication, placement).

### 5. `pkg/hdfsclient/fsclient.go` -- FileSystem Client

```go
type FileSystemClient struct {
    nn    *service.NameNodeService
    bs    block.BlockStore
}
```

Methods:

- **CreateFile(ctx, path, replication)** -- calls `nn.CreateFile`
- **WriteBlock(ctx, path, data)** -- calls `nn.AllocateBlock` to get a blockID, then `bs.Put(blockID, data)`, then `nn.CompleteBlock(path, blockID, len(data), checksum)`. Returns blockID.
- **CompleteFile(ctx, path)** -- calls `nn.CompleteFile`
- **ReadFile(ctx, path)** -- calls `nn.GetBlockLocations`, reads each block from `bs.Get`, concatenates into `[]byte` (or returns an `io.Reader` that streams blocks sequentially).
- **DeleteFile(ctx, path)** -- calls `nn.GetBlockLocations` (if complete) to get block IDs, then `bs.Delete` for each block, then `nn.DeleteFile`.
- **GetFileInfo(ctx, path)** -- delegates to `nn.GetFileInfo`
- **Mkdir(ctx, path)** -- delegates to `nn.Mkdir`
- **ListDir(ctx, path)** -- delegates to `nn.ListDir`

### 6. `pkg/hdfsclient/fsclient_test.go` -- Client Integration Tests

Replace the placeholder test. Test full workflows using `MemoryStore` + `block.MemoryStore`:

- Create file -> write blocks -> complete -> read back -> verify data
- Create file -> delete while open
- Create nested dirs -> create files inside -> list -> verify
- Attempt to read incomplete file -> error
- Attempt to write to complete file -> error
- Delete file -> verify blocks also removed from block store

---

## Files to Modify

### 7. `internal/namenode/doc.go`

Update package doc to reflect that it now contains `metadata/` and `service/` subpackages.

### 8. `pkg/hdfsclient/doc.go`

Update package doc to reflect the new `FileSystemClient`.

### 9. `cmd/hdfs-cli/main.go` + new `cmd/hdfs-cli/file.go`

Add file-level CLI commands:

- `file create <path>` -- creates a file
- `file write <path> <src>` -- writes a local file as a block
- `file complete <path>` -- seals the file
- `file read <path> <dst>` -- reads file content to local path
- `file info <path>` -- prints file metadata
- `file delete <path>` -- deletes a file
- `mkdir <path>` -- creates a directory
- `ls <path>` -- lists directory contents

Since there's no persistence or network yet, the CLI will need to accept both `-block-data-dir` (for BlockStore) and operate against an in-memory NameNode. This means file operations within a single CLI invocation can demonstrate the workflow, but state is lost between invocations. Document this limitation clearly.

**Alternative**: Skip CLI integration for Phase 2 and defer it to Phase 3 when the NameNode becomes a persistent server. This avoids a confusing ephemeral-state CLI. The unit/integration tests in `pkg/hdfsclient` demonstrate the functionality instead.

I recommend **deferring CLI integration to Phase 3** and focusing Phase 2 on the library and tests.

### 10. `internal/version/version.go`

Bump from `0.1.0` to `0.2.0`.

### 11. `docs/CHANGELOG.md`

Add Phase 2 section documenting new packages, interfaces, and capabilities.

### 12. `README.md`

Add a "Phase 2 -- Metadata" section documenting the namespace model, file lifecycle, and current limitations (no persistence, no network).

---

## Refinement: `MetadataStore` interface addition

After further analysis, the `MetadataStore` needs one more method to support the service layer's `CompleteBlock` flow:

```go
UpdateBlock(ctx context.Context, filePath string, blockID string, size int64, checksum string) error
```

This updates an already-registered block's metadata after data has been written. Without it, `AddBlock` would need to be called with final metadata, which isn't known at allocation time.

---

## Dependency Graph (build order)

```mermaid
graph LR
    A["1. metadata/store.go (types + interface)"]
    B["2. metadata/memory_store.go"]
    C["3. metadata/memory_store_test.go"]
    D["4. service/service.go"]
    E["5. pkg/hdfsclient/fsclient.go"]
    F["6. pkg/hdfsclient/fsclient_test.go"]
    G["7. docs + version bump"]

    A --> B --> C
    A --> D
    B --> D --> E --> F
    F --> G
```



