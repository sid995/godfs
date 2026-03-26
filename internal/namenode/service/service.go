package service

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"

	"github.com/sid995/godfs/internal/namenode/metadata"
)

// ErrNoDataNodeRegistered is returned when AllocateBlock is called before
// any DataNode has registered itself with the NameNode.
var ErrNoDataNodeRegistered = errors.New("no datanode registered")

// ReplicaInfo describes where a block replica is stored (Phase 3: single DataNode).
type ReplicaInfo struct {
	DataNodeID string
	RPCAddress string
}

// NameNodeService provides high-level operations for the NameNode.
// It wraps a MetadataStore and adds business logic such as block ID
// generation and structured logging. For Phase 2, it is intentionally
// thin as there is no network, replication, or persistence yet.
type NameNodeService struct {
	meta   metadata.MetadataStore
	logger *slog.Logger
	nextID atomic.Uint64 // for generating block IDs

	regMu          sync.RWMutex
	registeredID   string
	registeredAddr string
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

// RegisterDataNode records the DataNode identity and the client-routable RPC
// address that should be used for data-plane operations.
//
// Phase 3 limitation: only a single DataNode is supported, but we keep the
// registration shape flexible by allowing subsequent registrations to replace
// the existing entry (useful for dev restarts).
func (s *NameNodeService) RegisterDataNode(ctx context.Context, id, rpcAddr string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if id == "" || rpcAddr == "" {
		return fmt.Errorf("datanode_id and rpc_address required")
	}

	s.regMu.Lock()
	defer s.regMu.Unlock()
	if s.registeredID != "" && s.registeredID != id {
		s.logger.Warn("replacing registered datanode",
			"old_id", s.registeredID, "new_id", id)
	}
	if s.registeredID == id && s.registeredAddr != rpcAddr {
		s.logger.Info("updating datanode rpc address", "datanode_id", id, "rpc_address", rpcAddr)
	}
	s.registeredID = id
	s.registeredAddr = rpcAddr
	s.logger.Info("registered datanode", "datanode_id", id, "rpc_address", rpcAddr)
	return nil
}

// RegisteredReplica returns the currently registered DataNode, if any.
func (s *NameNodeService) RegisteredReplica() (id, addr string, ok bool) {
	s.regMu.RLock()
	defer s.regMu.RUnlock()
	if s.registeredID == "" {
		return "", "", false
	}
	return s.registeredID, s.registeredAddr, true
}

// LookupDataNodeAddr resolves a DataNode ID to its advertised RPC address.
//
// For Phase 3, this is a simple registry lookup for the single registered
// DataNode.
func (s *NameNodeService) LookupDataNodeAddr(id string) (string, bool) {
	s.regMu.RLock()
	defer s.regMu.RUnlock()
	if id == "" || s.registeredID == "" {
		return "", false
	}
	if id != s.registeredID {
		return "", false
	}
	return s.registeredAddr, true
}

// AllocateBlock generates a new block id and registers it with the file.
//
// The returned block metadata is initially incomplete:
//   - `Size` and `Checksum` are placeholders until the client uploads bytes.
//   - `DataNodeIDs` is populated with the currently registered DataNode so the
//     client knows where to send the data-plane write.
func (s *NameNodeService) AllocateBlock(ctx context.Context, filePath string) (string, []ReplicaInfo, error) {
	s.regMu.RLock()
	dnID, dnAddr, ok := s.registeredID, s.registeredAddr, s.registeredID != ""
	s.regMu.RUnlock()
	if !ok {
		return "", nil, ErrNoDataNodeRegistered
	}

	id := fmt.Sprintf("blk-%d", s.nextID.Add(1))

	blk := metadata.BlockMeta{
		BlockID:     id,
		Size:        0,
		Checksum:    "",
		DataNodeIDs: []string{dnID},
	}

	if err := s.meta.AddBlock(ctx, filePath, blk); err != nil {
		return "", nil, fmt.Errorf("add block to metadata: %w", err)
	}

	replicas := []ReplicaInfo{{DataNodeID: dnID, RPCAddress: dnAddr}}
	s.logger.Info("allocated block", "path", filePath, "block_id", id, "datanode_id", dnID)
	return id, replicas, nil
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
