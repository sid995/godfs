package block

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
)

// DefaultMaxBlockBytes defines the maximum allowed block size when reading from disk.
const DefaultMaxBlockBytes = 256<<20 + 4096

// DiskStore implements persistent on-disk block storage with sharding and atomic Put.
// It backs the BlockStore interface. Block files are stored under root/blocks/{first2}/{blockID}.
type DiskStore struct {
	root   string       // root directory for block storage
	logger *slog.Logger // structured logger
	maxGet int64        // max bytes allowed in Get
}

// NewDiskStore creates a new DiskStore rooted at root. Automatically creates the block path.
// Returns error if root is empty or blocksDir can't be created.
func NewDiskStore(root string) (*DiskStore, error) {
	if root == "" {
		return nil, fmt.Errorf("disk store: empty root: %w", ErrInvalidBlockID)
	}
	blocksDir := filepath.Join(root, "blocks")

	if err := os.MkdirAll(blocksDir, 0o750); err != nil {
		return nil, fmt.Errorf("disk store: mkdir %q: %w", blocksDir, err)
	}

	return &DiskStore{
		root:   root,
		logger: slog.Default(),
		maxGet: DefaultMaxBlockBytes,
	}, nil
}

// blockPath returns the final path where a given blockID is (or would be) stored on disk.
// Uses a two-character prefix sharding scheme for block files. If blockID is too short, uses '_' as a fallback shard.
func (d *DiskStore) blockPath(blockID string) string {
	var shard string
	switch {
	case len(blockID) >= 2:
		shard = blockID[:2]
	default:
		shard = "_"
	}
	return filepath.Join(d.root, "blocks", shard, blockID)
}

// Get retrieves and returns the block data for blockID from disk (if present).
// It validates the context and blockID, restricts max size, logs errors, and returns ErrBlockNotFound if missing.
func (d *DiskStore) Get(ctx context.Context, blockID string) ([]byte, error) {
	// Check for context cancelation
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// Validate blockID semantics
	if err := validateBlockID(blockID); err != nil {
		return nil, err
	}

	path := d.blockPath(blockID)
	f, err := os.Open(path)
	if err != nil {
		// Not found? Return standardized error
		if os.IsNotExist(err) {
			return nil, ErrBlockNotFound
		}
		// Log and wrap any other open errors
		d.logger.Error("open block", "op", "get", "root", d.root, "block_id", blockID, "err", err)
		return nil, fmt.Errorf("disk store: open %q: %w", path, err)
	}
	defer func() {
		_ = f.Close()
	}()

	st, err := f.Stat()
	if err != nil {
		d.logger.Error("stat block", "op", "get", "root", d.root, "block_id", blockID, "err", err)
		return nil, fmt.Errorf("disk store: stat %q: %w", path, err)
	}

	// Enforce upper limit on block file size
	if st.Size() > d.maxGet {
		return nil, fmt.Errorf("disk store: block %q size %d exceeds max %d", blockID, st.Size(), d.maxGet)
	}

	// Read and return block content
	data, err := io.ReadAll(f)
	if err != nil {
		d.logger.Error("read block", "op", "get", "root", d.root, "block_id", blockID, "err", err)
		return nil, fmt.Errorf("disk store: read %q: %w", path, err)
	}

	return data, nil
}

// Put stores data under blockID atomically and enforces write-once semantics.
//
// Implementation strategy:
//  1. Validate context and block id (filename-component safety).
//  2. If the final file already exists, treat this as an idempotent Put only
//     when the content matches; otherwise return ErrBlockExists.
//  3. Write the data to a temporary file in the same shard directory.
//  4. Sync + rename the temp file into place (atomic on POSIX filesystems).
//
// This is sufficient for Phase 3 (single DataNode, no replication), but the
// atomic rename is also what makes the operation safe for concurrent clients
// that may race to write the same content-addressed block id.
func (d *DiskStore) Put(ctx context.Context, blockID string, data []byte) error {
	// Context and blockID validation
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := validateBlockID(blockID); err != nil {
		return err
	}
	final := d.blockPath(blockID)

	// Ensure the shard directory exists
	if err := os.MkdirAll(filepath.Dir(final), 0o750); err != nil {
		d.logger.Error("mkdir shard", "op", "put", "root", d.root, "block_id", blockID, "err", err)
		return fmt.Errorf("disk store: mkdir shard: %w", err)
	}

	// Check for existing file
	if st, err := os.Stat(final); err == nil {
		if st.Size() != int64(len(data)) {
			return ErrBlockExists
		}
		existing, rerr := os.ReadFile(final)
		if rerr != nil {
			d.logger.Warn("read existing block", "op", "put", "root", d.root, "block_id", blockID, "err", rerr)
			return fmt.Errorf("disk store: read existing %q: %w", final, rerr)
		}
		if bytes.Equal(existing, data) {
			return nil // idempotent put; content matched
		}
		return ErrBlockExists
	} else if !os.IsNotExist(err) {
		d.logger.Error("stat block", "op", "put", "root", d.root, "block_id", blockID, "err", err)
		return fmt.Errorf("disk store: stat %q: %w", final, err)
	}

	// Write to temporary file in the shard dir
	tmp, err := os.CreateTemp(filepath.Dir(final), "blk-*.tmp")
	if err != nil {
		d.logger.Error("create temp", "op", "put", "root", d.root, "block_id", blockID, "err", err)
		return fmt.Errorf("disk store: createtemp: %w", err)
	}
	tmpPath := tmp.Name()
	// Cleanup function to remove temp file and close fd
	cleanup := func() {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
	}
	// Write full data
	if _, err := tmp.Write(data); err != nil {
		cleanup()
		d.logger.Error("write temp", "op", "put", "root", d.root, "block_id", blockID, "err", err)
		return fmt.Errorf("disk store: write temp: %w", err)
	}
	// Ensure on-disk sync
	if err := tmp.Sync(); err != nil {
		cleanup()
		d.logger.Error("sync temp", "op", "put", "root", d.root, "block_id", blockID, "err", err)
		return fmt.Errorf("disk store: sync temp: %w", err)
	}
	// Close file handle
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		d.logger.Error("close temp", "op", "put", "root", d.root, "block_id", blockID, "err", err)
		return fmt.Errorf("disk store: close temp: %w", err)
	}
	// Atomically rename temp file -> final
	if err := os.Rename(tmpPath, final); err != nil {
		_ = os.Remove(tmpPath)
		// If file existed, race: reconcile (probably due to concurrent puts)
		if errors.Is(err, os.ErrExist) {
			return d.reconcileAfterRenameRace(final, data)
		}
		d.logger.Error("rename block", "op", "put", "root", d.root, "block_id", blockID, "err", err)
		return fmt.Errorf("disk store: rename: %w", err)
	}
	return nil
}

// Delete removes the block file for blockID, if present. Logs if removal failed for any reason but nonexistence.
func (d *DiskStore) Delete(ctx context.Context, blockID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := validateBlockID(blockID); err != nil {
		return err
	}
	path := d.blockPath(blockID)
	if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
		d.logger.Error("remove block", "op", "delete", "root", d.root, "block_id", blockID, "err", err)
		return fmt.Errorf("disk store: remove %q: %w", path, err)
	}
	return nil
}

// reconcileAfterRenameRace handles a possible race between parallel Put calls resulting in a rename failure because of pre-existing file.
// Returns nil if contents match, or ErrBlockExists otherwise.
func (d *DiskStore) reconcileAfterRenameRace(final string, data []byte) error {
	existing, err := os.ReadFile(final)
	if err != nil {
		return fmt.Errorf("disk store: read after race %q: %w", final, err)
	}
	if bytes.Equal(existing, data) {
		return nil
	}
	return ErrBlockExists
}

// validateBlockID ensures a block ID is valid for use as a filename component.
// Rejects empty, ".", "..", any blockID containing "/" or "\", NUL, or ".." substring.
func validateBlockID(blockID string) error {
	if blockID == "" || blockID == "." || blockID == ".." {
		return ErrInvalidBlockID
	}
	for i := 0; i < len(blockID); i++ {
		switch blockID[i] {
		case '/', '\\', 0:
			return ErrInvalidBlockID
		}
	}
	if containsDotDot(blockID) {
		return ErrInvalidBlockID
	}
	return nil
}

// containsDotDot returns true if s contains any ".." substring.
func containsDotDot(s string) bool {
	for i := 0; i+2 <= len(s); i++ {
		if s[i] == '.' && s[i+1] == '.' {
			return true
		}
	}
	return false
}
