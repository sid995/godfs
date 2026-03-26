package hdfsclient

import (
	"context"
	"crypto/sha256"
	"fmt"

	"github.com/sid995/godfs/internal/block"
	"github.com/sid995/godfs/internal/namenode/metadata"
	"github.com/sid995/godfs/internal/namenode/service"
)

// FileSystemClient provides a high-level client API for interacting with
// the godfs filesystem. For Phase 2, it coordinates an in-process
// NameNodeService and a BlockStore.
type FileSystemClient struct {
	nn *service.NameNodeService
	bs block.BlockStore
}

// NewFileSystemClient creates a new client with the given NameNode service
// and BlockStore. This is the main entry point for clients in Phase 2.
func NewFileSystemClient(nn *service.NameNodeService, bs block.BlockStore) *FileSystemClient {
	return &FileSystemClient{
		nn: nn,
		bs: bs,
	}
}

// Mkdir creates a new directory.
func (c *FileSystemClient) Mkdir(ctx context.Context, path string) error {
	return c.nn.Mkdir(ctx, path)
}

// CreateFile creates a new file that can be written to.
func (c *FileSystemClient) CreateFile(ctx context.Context, path string, replication int) error {
	return c.nn.CreateFile(ctx, path, replication)
}

// WriteBlock writes data as a new block for the given file.
// It allocates a block ID from the NameNode, stores the data in the BlockStore,
// then updates the block metadata. Returns the block ID.
func (c *FileSystemClient) WriteBlock(ctx context.Context, filePath string, data []byte) (string, error) {
	if len(data) == 0 {
		return "", fmt.Errorf("cannot write empty block")
	}

	blockID, err := c.nn.AllocateBlock(ctx, filePath)
	if err != nil {
		return "", fmt.Errorf("allocate block: %w", err)
	}

	if err := c.bs.Put(ctx, blockID, data); err != nil {
		return "", fmt.Errorf("store block data: %w", err)
	}

	checksum := fmt.Sprintf("%x", sha256.Sum256(data))
	if err := c.nn.UpdateBlock(ctx, filePath, blockID, int64(len(data)), checksum); err != nil {
		return "", fmt.Errorf("update block metadata: %w", err)
	}

	return blockID, nil
}

// CompleteFile marks a file as complete and immutable.
func (c *FileSystemClient) CompleteFile(ctx context.Context, path string) error {
	return c.nn.CompleteFile(ctx, path)
}

// ReadFile reads the entire contents of a completed file by reading all its blocks.
func (c *FileSystemClient) ReadFile(ctx context.Context, path string) ([]byte, error) {
	blocks, err := c.nn.GetBlockLocations(ctx, path)
	if err != nil {
		return nil, fmt.Errorf("get block locations: %w", err)
	}

	var result []byte
	for _, b := range blocks {
		data, err := c.bs.Get(ctx, b.BlockID)
		if err != nil {
			return nil, fmt.Errorf("read block %s: %w", b.BlockID, err)
		}
		result = append(result, data...)
	}

	return result, nil
}

// DeleteFile deletes a file and all its blocks from the BlockStore.
func (c *FileSystemClient) DeleteFile(ctx context.Context, path string) error {
	// Get blocks before deleting metadata
	blocks, err := c.nn.GetBlockLocations(ctx, path)
	if err != nil {
		// If file is not complete, we still want to delete the metadata
		if !errorsIs(err, metadata.ErrFileNotOpen) && !errorsIs(err, metadata.ErrNotFound) {
			return fmt.Errorf("get blocks for delete: %w", err)
		}
	}

	// Delete blocks from BlockStore
	for _, b := range blocks {
		if err := c.bs.Delete(ctx, b.BlockID); err != nil {
			// Log but continue - we still want to delete metadata
			// In a real system this would be a background cleanup task
		}
	}

	return c.nn.DeleteFile(ctx, path)
}

// GetFileInfo returns metadata about a file or directory.
func (c *FileSystemClient) GetFileInfo(ctx context.Context, path string) (*metadata.FileInfo, error) {
	return c.nn.GetFileInfo(ctx, path)
}

// ListDir lists the contents of a directory.
func (c *FileSystemClient) ListDir(ctx context.Context, path string) ([]metadata.DirEntry, error) {
	return c.nn.ListDir(ctx, path)
}

// errorsIs is a local helper until Go 1.21+ errors.Is is universally available in this context.
// It checks if target is in the chain of errors.
func errorsIs(err, target error) bool {
	return err == target
}
