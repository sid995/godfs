package block

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
)

// Package block defines the BlockStore abstraction, which represents local block storage for the DataNode or for testing.
// The interface and errors defined here are the stable contract for reading, writing, and deleting immutable blocks by key.
// Callers (including DataNode and CLI utilities) are responsible for supplying valid block IDs. All storage implementations
// must enforce immutability and reject mutation of existing data, supporting only write-once semantics.
//
// Error values returned by BlockStore implementations:
var (
	// ErrBlockNotFound is returned when a requested block ID does not exist in the store.
	ErrBlockNotFound = errors.New("block not found")
	// ErrBlockExists is returned when attempting to Put a block with an existing key but different data.
	ErrBlockExists = errors.New("block already exists with different content")
	// ErrInvalidBlockID is returned when a caller supplies a syntactically invalid block ID (e.g., path traversal).
	ErrInvalidBlockID = errors.New("invalid block id")
)

// BlockStore abstracts local, immutable block storage keyed by a string blockID.
//
// Implementations must guarantee immutability per block ID (write-once-read-many) and prevent random writes or mutation.
//
// Typical concrete implementations include in-memory (MemStore) or persistent (DiskStore) backends.
// All methods honor context cancellation and validate blockID before action.
type BlockStore interface {
	// Get retrieves the block data by blockID, returning a fresh copy.
	// Returns ErrBlockNotFound if not present, or context and validation errors.
	Get(ctx context.Context, blockID string) ([]byte, error)
	// Put stores a new block under blockID. If blockID exists with different data, returns ErrBlockExists.
	// Returns context and validation errors as appropriate.
	Put(ctx context.Context, blockID string, data []byte) error
	// Delete removes a block by blockID, if present.
	// Always succeeds (even if the block did not exist) unless context is cancelled or blockID is invalid.
	Delete(ctx context.Context, blockID string) error
}

// ContentAddressID returns a lowercase hex-encoded SHA-256 of the provided data,
// suitable for use as a content-addressable Block ID. This ensures strong uniqueness.
func ContentAddressID(data []byte) string {
	sum := sha256.Sum256(data)
	return fmt.Sprintf("%x", sum)
}
