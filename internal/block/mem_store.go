package block

import (
	"bytes"
	"context"
	"sync"
)

// MemoryStore is an in-memory implementation of the BlockStore interface.
// It uses a mutex-guarded map to store opaque blobs by block ID.
// Not safe for persistence but useful for in-memory testing or as a mock.
type MemoryStore struct {
	mu    sync.RWMutex      // guards access to blobs map
	blobs map[string][]byte // underlying storage: map blockID to data blob
}

// NewMemoryStore returns a new, empty MemoryStore ready for use.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{blobs: make(map[string][]byte)}
}

// Get retrieves a *copy* of the stored blob for the provided blockID.
// Returns ErrBlockNotFound if blockID is absent; context or blockID errors as appropriate.
// The returned byte slice is always a copy, to prevent external mutation of the store's data.
func (m *MemoryStore) Get(ctx context.Context, blockID string) ([]byte, error) {
	// Fast-fail if context is already done
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// Validate blockID per store rules
	if err := validateBlockID(blockID); err != nil {
		return nil, err
	}

	// Read-locked access to blobs map
	m.mu.RLock()
	defer m.mu.RUnlock()
	b, ok := m.blobs[blockID]
	if !ok {
		return nil, ErrBlockNotFound
	}
	// Defensive copy: always return a new slice
	out := make([]byte, len(b))
	copy(out, b)
	return out, nil
}

// Put stores a *copy* of the given data for the specified blockID.
// Returns ErrBlockExists if blockID already maps to different content (immutability).
// Returns context or blockID errors as appropriate.
func (m *MemoryStore) Put(ctx context.Context, blockID string, data []byte) error {
	// Fast-fail if context canceled/expired
	if err := ctx.Err(); err != nil {
		return err
	}

	// Ensure blockID is valid
	if err := validateBlockID(blockID); err != nil {
		return err
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	// If block already exists, allow idempotency but no overwrite with differing data
	if existing, ok := m.blobs[blockID]; ok {
		if bytes.Equal(existing, data) {
			return nil // idempotent put
		}
		return ErrBlockExists
	}

	// Store a fresh copy of data to maintain isolation
	cp := make([]byte, len(data))
	copy(cp, data)
	m.blobs[blockID] = cp
	return nil
}

// Delete removes the mapping for blockID, if present.
// Always succeeds unless the context is canceled/invalid or blockID is invalid.
func (m *MemoryStore) Delete(ctx context.Context, blockID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := validateBlockID(blockID); err != nil {
		return err
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	delete(m.blobs, blockID)
	return nil
}
