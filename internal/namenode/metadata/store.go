package metadata

import (
	"context"
	"errors"
	"time"
)

// FileState represents the lifecycle state of a file in the write-once-read-many model.
type FileState int

const (
	// FileUnderConstruction indicates a file is open for writing.
	FileUnderConstruction FileState = iota
	// FileComplete indicates a file has been closed and is now immutable.
	FileComplete
)

// FileInfo describes metadata for both files and directories.
type FileInfo struct {
	Path        string
	IsDir       bool
	Size        int64
	Replication int
	State       FileState
	BlockIDs    []string
	CreatedAt   time.Time
	ModifiedAt  time.Time
}

// BlockMeta holds metadata for a single block.
type BlockMeta struct {
	BlockID     string
	Size        int64
	Checksum    string
	DataNodeIDs []string
}

// DirEntry represents an entry in a directory listing.
type DirEntry struct {
	Name  string
	IsDir bool
}

// Sentinel errors for metadata operations.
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

// MetadataStore defines the interface for managing file system namespace
// and block mappings. It follows the repository pattern and enforces
// the HDFS write-once-read-many consistency model.
type MetadataStore interface {
	// Namespace operations
	Mkdir(ctx context.Context, path string) error
	ListDir(ctx context.Context, path string) ([]DirEntry, error)
	Stat(ctx context.Context, path string) (*FileInfo, error)

	// File lifecycle
	CreateFile(ctx context.Context, path string, replication int) error
	CompleteFile(ctx context.Context, path string) error
	Delete(ctx context.Context, path string) error

	// Block management
	AddBlock(ctx context.Context, filePath string, blk BlockMeta) error
	UpdateBlock(ctx context.Context, filePath, blockID string, size int64, checksum string) error
	GetBlocks(ctx context.Context, filePath string) ([]BlockMeta, error)
}
