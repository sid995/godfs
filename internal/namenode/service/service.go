package service

import (
	"context"
	"fmt"
	"log/slog"
	"sync/atomic"

	"github.com/sid995/godfs/internal/namenode/metadata"
)

// NameNodeService provides high-level operations for the NameNode.
// It wraps a MetadataStore and adds business logic such as block ID
// generation and structured logging. For Phase 2, it is intentionally
// thin as there is no network, replication, or persistence yet.
type NameNodeService struct {
	meta   metadata.MetadataStore
	logger *slog.Logger
	nextID atomic.Uint64 // for generating block IDs
}

// NewNameNodeService creates a new NameNodeService with the given metadata store.
func NewNameNodeService(meta metadata.MetadataStore) *NameNodeService {
	return &NameNodeService{
		meta:   meta,
		logger: slog.Default(),
	}
}

// Mkdir creates a directory in the namespace.
func (s *NameNodeService) Mkdir(ctx context.Context, path string) error {
	s.logger.Info("mkdir", "path", path)
	return s.meta.Mkdir(ctx, path)
}

// CreateFile creates a new file in the UnderConstruction state.
func (s *NameNodeService) CreateFile(ctx context.Context, path string, replication int) error {
	s.logger.Info("create file", "path", path, "replication", replication)
	return s.meta.CreateFile(ctx, path, replication)
}

// AllocateBlock generates a new block ID and registers it with the file.
// The block starts with size 0 and will be updated after data is written.
func (s *NameNodeService) AllocateBlock(ctx context.Context, filePath string) (string, error) {
	id := fmt.Sprintf("blk-%d", s.nextID.Add(1))

	blk := metadata.BlockMeta{
		BlockID:     id,
		Size:        0,
		Checksum:    "",
		DataNodeIDs: []string{}, // populated in later phases
	}

	if err := s.meta.AddBlock(ctx, filePath, blk); err != nil {
		return "", fmt.Errorf("add block to metadata: %w", err)
	}

	s.logger.Info("allocated block", "path", filePath, "block_id", id)
	return id, nil
}

// UpdateBlock updates the metadata for a block after it has been written.
func (s *NameNodeService) UpdateBlock(ctx context.Context, filePath, blockID string, size int64, checksum string) error {
	if err := s.meta.UpdateBlock(ctx, filePath, blockID, size, checksum); err != nil {
		return fmt.Errorf("update block metadata: %w", err)
	}
	s.logger.Info("updated block", "path", filePath, "block_id", blockID, "size", size)
	return nil
}

// CompleteFile transitions a file to the Complete state.
func (s *NameNodeService) CompleteFile(ctx context.Context, path string) error {
	s.logger.Info("complete file", "path", path)
	return s.meta.CompleteFile(ctx, path)
}

// GetFileInfo returns metadata for a path.
func (s *NameNodeService) GetFileInfo(ctx context.Context, path string) (*metadata.FileInfo, error) {
	return s.meta.Stat(ctx, path)
}

// GetBlockLocations returns the blocks for a completed file.
func (s *NameNodeService) GetBlockLocations(ctx context.Context, path string) ([]metadata.BlockMeta, error) {
	return s.meta.GetBlocks(ctx, path)
}

// DeleteFile removes a file and its block mappings.
func (s *NameNodeService) DeleteFile(ctx context.Context, path string) error {
	s.logger.Info("delete file", "path", path)
	return s.meta.Delete(ctx, path)
}

// ListDir lists entries in a directory.
func (s *NameNodeService) ListDir(ctx context.Context, path string) ([]metadata.DirEntry, error) {
	return s.meta.ListDir(ctx, path)
}
