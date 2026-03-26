package metadata

import (
	"context"
	"fmt"
	"log/slog"
	"path"
	"slices"
	"strings"
	"sync"
	"time"
)

// nodeKind distinguishes between directory and file inodes.
type nodeKind int

const (
	kindDir nodeKind = iota
	kindFile
)

// inode represents a node in the filesystem namespace.
type inode struct {
	name   string
	kind   nodeKind
	parent string // full path of parent directory

	// dir-only fields
	children map[string]struct{}

	// file-only fields
	state       FileState
	replication int
	blocks      []BlockMeta
	size        int64
	createdAt   time.Time
	modifiedAt  time.Time
}

// MemoryStore is an in-memory implementation of MetadataStore.
//
// Design notes:
//   - Paths are stored in a flat map keyed by absolute path for O(1) lookups.
//   - Directory children are tracked as a set to make `ListDir` efficient.
//   - The store uses an RWMutex because RPCs/clients may access the metadata
//     concurrently (even though later phases add persistence/HA).
type MemoryStore struct {
	mu     sync.RWMutex
	nodes  map[string]*inode // absolute path -> inode
	logger *slog.Logger
}

// NewMemoryStore returns a new MemoryStore with a root directory initialized.
func NewMemoryStore() *MemoryStore {
	root := &inode{
		name:       "/",
		kind:       kindDir,
		parent:     "",
		children:   make(map[string]struct{}),
		createdAt:  time.Now(),
		modifiedAt: time.Now(),
	}

	return &MemoryStore{
		nodes:  map[string]*inode{"/": root},
		logger: slog.Default(),
	}
}

// validatePath ensures the path is absolute, normalized, and valid.
//
// The store is intentionally strict because paths are later exposed to the
// network (and used by the block/data plane). Rejecting suspicious patterns
// early avoids namespace inconsistencies and simplifies RPC error handling.
func validatePath(p string) error {
	if p == "" {
		return ErrInvalidPath
	}
	if !path.IsAbs(p) {
		return ErrInvalidPath
	}
	// Normalize and check for invalid patterns
	clean := path.Clean(p)
	if clean != p && p != "/" {
		return ErrInvalidPath
	}
	if strings.Contains(p, "..") {
		return ErrInvalidPath
	}
	if p != "/" && strings.HasSuffix(p, "/") {
		return ErrInvalidPath
	}
	return nil
}

// parentAndName splits a path into its parent directory and base name.
func parentAndName(p string) (string, string) {
	if p == "/" {
		return "", ""
	}
	parent := path.Dir(p)
	name := path.Base(p)
	if parent == "." {
		parent = "/"
	}
	return parent, name
}

// Mkdir creates a new directory at the given path.
// The parent directory must exist and be a directory.
func (m *MemoryStore) Mkdir(ctx context.Context, p string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := validatePath(p); err != nil {
		return err
	}
	if p == "/" {
		return ErrAlreadyExists
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if _, exists := m.nodes[p]; exists {
		return ErrAlreadyExists
	}

	parentPath, name := parentAndName(p)
	parent, ok := m.nodes[parentPath]
	if !ok {
		return ErrParentNotFound
	}
	if parent.kind != kindDir {
		return ErrNotDirectory
	}

	dir := &inode{
		name:       name,
		kind:       kindDir,
		parent:     parentPath,
		children:   make(map[string]struct{}),
		createdAt:  time.Now(),
		modifiedAt: time.Now(),
	}

	m.nodes[p] = dir
	parent.children[name] = struct{}{}
	return nil
}

// ListDir returns the entries in the given directory, sorted by name.
func (m *MemoryStore) ListDir(ctx context.Context, p string) ([]DirEntry, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := validatePath(p); err != nil {
		return nil, err
	}

	m.mu.RLock()
	defer m.mu.RUnlock()

	node, ok := m.nodes[p]
	if !ok {
		return nil, ErrNotFound
	}
	if node.kind != kindDir {
		return nil, ErrNotDirectory
	}

	entries := make([]DirEntry, 0, len(node.children))
	for name := range node.children {
		childPath := path.Join(p, name)
		if child, ok := m.nodes[childPath]; ok {
			entries = append(entries, DirEntry{
				Name:  name,
				IsDir: child.kind == kindDir,
			})
		}
	}

	slices.SortFunc(entries, func(a, b DirEntry) int {
		return strings.Compare(a.Name, b.Name)
	})

	return entries, nil
}

// Stat returns metadata for a file or directory.
func (m *MemoryStore) Stat(ctx context.Context, p string) (*FileInfo, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := validatePath(p); err != nil {
		return nil, err
	}

	m.mu.RLock()
	defer m.mu.RUnlock()

	node, ok := m.nodes[p]
	if !ok {
		return nil, ErrNotFound
	}

	info := &FileInfo{
		Path:       p,
		IsDir:      node.kind == kindDir,
		Size:       node.size,
		CreatedAt:  node.createdAt,
		ModifiedAt: node.modifiedAt,
	}

	if node.kind == kindFile {
		info.Replication = node.replication
		info.State = node.state
		for _, b := range node.blocks {
			info.BlockIDs = append(info.BlockIDs, b.BlockID)
		}
	}

	return info, nil
}

// CreateFile creates a new file in UnderConstruction state.
func (m *MemoryStore) CreateFile(ctx context.Context, p string, replication int) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := validatePath(p); err != nil {
		return err
	}
	if p == "/" {
		return ErrInvalidPath
	}
	if replication < 1 {
		return fmt.Errorf("replication factor must be >= 1: %w", ErrInvalidPath)
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if _, exists := m.nodes[p]; exists {
		return ErrAlreadyExists
	}

	parentPath, name := parentAndName(p)
	parent, ok := m.nodes[parentPath]
	if !ok {
		return ErrParentNotFound
	}
	if parent.kind != kindDir {
		return ErrNotDirectory
	}

	file := &inode{
		name:        name,
		kind:        kindFile,
		parent:      parentPath,
		state:       FileUnderConstruction,
		replication: replication,
		createdAt:   time.Now(),
		modifiedAt:  time.Now(),
	}

	m.nodes[p] = file
	parent.children[name] = struct{}{}
	return nil
}

// CompleteFile transitions a file from UnderConstruction to Complete state.
func (m *MemoryStore) CompleteFile(ctx context.Context, p string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := validatePath(p); err != nil {
		return err
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	node, ok := m.nodes[p]
	if !ok {
		return ErrNotFound
	}
	if node.kind != kindFile {
		return ErrNotFile
	}
	if node.state != FileUnderConstruction {
		return ErrFileComplete
	}

	node.state = FileComplete
	node.modifiedAt = time.Now()
	return nil
}

// Delete removes a file or an empty directory.
func (m *MemoryStore) Delete(ctx context.Context, p string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := validatePath(p); err != nil {
		return err
	}
	if p == "/" {
		return ErrInvalidPath
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	node, ok := m.nodes[p]
	if !ok {
		return ErrNotFound
	}

	parentPath, name := parentAndName(p)
	parent, ok := m.nodes[parentPath]
	if !ok {
		return ErrNotFound // should not happen
	}

	if node.kind == kindDir {
		if len(node.children) > 0 {
			return ErrDirNotEmpty
		}
	}

	delete(m.nodes, p)
	delete(parent.children, name)
	return nil
}

// AddBlock appends a block to an open file.
//
// Constraints enforced here:
// - The target path must be an existing file.
// - The file must be `UnderConstruction` (write-allowed).
// - Block IDs must be unique per file.
func (m *MemoryStore) AddBlock(ctx context.Context, filePath string, blk BlockMeta) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := validatePath(filePath); err != nil {
		return err
	}
	if blk.BlockID == "" {
		return fmt.Errorf("empty block ID: %w", ErrInvalidPath)
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	node, ok := m.nodes[filePath]
	if !ok {
		return ErrNotFound
	}
	if node.kind != kindFile {
		return ErrNotFile
	}
	if node.state != FileUnderConstruction {
		return ErrFileComplete
	}

	// Check for duplicate block ID
	for _, b := range node.blocks {
		if b.BlockID == blk.BlockID {
			return ErrAlreadyExists
		}
	}

	node.blocks = append(node.blocks, blk)
	node.size += blk.Size
	node.modifiedAt = time.Now()
	return nil
}

// GetBlocks returns blocks for a completed file.
func (m *MemoryStore) GetBlocks(ctx context.Context, filePath string) ([]BlockMeta, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := validatePath(filePath); err != nil {
		return nil, err
	}

	m.mu.RLock()
	defer m.mu.RUnlock()

	node, ok := m.nodes[filePath]
	if !ok {
		return nil, ErrNotFound
	}
	if node.kind != kindFile {
		return nil, ErrNotFile
	}
	if node.state != FileComplete {
		return nil, ErrFileNotOpen
	}

	// Return a defensive copy
	blocks := make([]BlockMeta, len(node.blocks))
	copy(blocks, node.blocks)
	return blocks, nil
}

// UpdateBlock updates metadata for an existing block in a file.
// This is typically called after the data has been written to the BlockStore.
func (m *MemoryStore) UpdateBlock(ctx context.Context, filePath, blockID string, size int64, checksum string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := validatePath(filePath); err != nil {
		return err
	}
	if blockID == "" {
		return fmt.Errorf("empty block ID: %w", ErrInvalidPath)
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	node, ok := m.nodes[filePath]
	if !ok {
		return ErrNotFound
	}
	if node.kind != kindFile {
		return ErrNotFile
	}
	if node.state != FileUnderConstruction {
		return ErrFileComplete
	}

	for i, b := range node.blocks {
		if b.BlockID == blockID {
			node.blocks[i].Size = size
			node.blocks[i].Checksum = checksum
			if size > 0 {
				node.size = 0
				for _, blk := range node.blocks {
					node.size += blk.Size
				}
			}
			node.modifiedAt = time.Now()
			return nil
		}
	}

	return ErrNotFound
}
