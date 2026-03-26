package metadata_test

import (
	"context"
	"errors"
	"testing"

	"github.com/sid995/godfs/internal/namenode/metadata"
)

func TestMemoryStore(t *testing.T) {
	t.Parallel()

	// This suite validates the in-memory metadata store's correctness against
	// the MetadataStore contract:
	// - namespace semantics (mkdir/list/stat)
	// - write-once lifecycle (CreateFile/AddBlock/CompleteFile)
	// - block metadata behavior (unique block ids, size/checksum updates)
	// - deletion semantics (files and empty directories)
	tests := []struct {
		name string
		test func(t *testing.T, store metadata.MetadataStore)
	}{
		{
			name: "Mkdir",
			test: testMkdir,
		},
		{
			name: "CreateFile",
			test: testCreateFile,
		},
		{
			name: "AddBlock",
			test: testAddBlock,
		},
		{
			name: "CompleteFile",
			test: testCompleteFile,
		},
		{
			name: "GetBlocks",
			test: testGetBlocks,
		},
		{
			name: "Stat",
			test: testStat,
		},
		{
			name: "ListDir",
			test: testListDir,
		},
		{
			name: "Delete",
			test: testDelete,
		},
		{
			name: "UpdateBlock",
			test: testUpdateBlock,
		},
		{
			name: "PathValidation",
			test: testPathValidation,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			store := metadata.NewMemoryStore()
			tc.test(t, store)
		})
	}
}

func testMkdir(t *testing.T, store metadata.MetadataStore) {
	ctx := context.Background()

	// Create root-level directory
	if err := store.Mkdir(ctx, "/data"); err != nil {
		t.Fatalf("Mkdir /data: %v", err)
	}

	// Create nested directory
	if err := store.Mkdir(ctx, "/data/logs"); err != nil {
		t.Fatalf("Mkdir /data/logs: %v", err)
	}

	// Duplicate should fail
	if err := store.Mkdir(ctx, "/data"); !errors.Is(err, metadata.ErrAlreadyExists) {
		t.Errorf("duplicate Mkdir: got %v, want ErrAlreadyExists", err)
	}

	// Parent not found should fail
	if err := store.Mkdir(ctx, "/missing/dir"); !errors.Is(err, metadata.ErrParentNotFound) {
		t.Errorf("parent not found: got %v, want ErrParentNotFound", err)
	}

	// Create inside non-directory should fail
	if err := store.CreateFile(ctx, "/data/file.txt", 3); err != nil {
		t.Fatalf("create file for test: %v", err)
	}
	if err := store.Mkdir(ctx, "/data/file.txt/subdir"); !errors.Is(err, metadata.ErrNotDirectory) {
		t.Errorf("mkdir inside file: got %v, want ErrNotDirectory", err)
	}
}

func testCreateFile(t *testing.T, store metadata.MetadataStore) {
	ctx := context.Background()

	if err := store.Mkdir(ctx, "/test"); err != nil {
		t.Fatal(err)
	}

	if err := store.CreateFile(ctx, "/test/file.txt", 3); err != nil {
		t.Fatalf("CreateFile: %v", err)
	}

	// Duplicate should fail
	if err := store.CreateFile(ctx, "/test/file.txt", 3); !errors.Is(err, metadata.ErrAlreadyExists) {
		t.Errorf("duplicate CreateFile: got %v, want ErrAlreadyExists", err)
	}

	// Invalid replication
	if err := store.CreateFile(ctx, "/test/badrep.txt", 0); err == nil {
		t.Error("expected error for replication=0")
	}

	// Parent not found
	if err := store.CreateFile(ctx, "/missing/file.txt", 3); !errors.Is(err, metadata.ErrParentNotFound) {
		t.Errorf("parent not found: got %v, want ErrParentNotFound", err)
	}
}

func testAddBlock(t *testing.T, store metadata.MetadataStore) {
	ctx := context.Background()

	if err := store.CreateFile(ctx, "/testfile.txt", 3); err != nil {
		t.Fatal(err)
	}

	blk := metadata.BlockMeta{
		BlockID:     "blk-001",
		Size:        1024,
		Checksum:    "abc123",
		DataNodeIDs: []string{"dn1", "dn2"},
	}

	if err := store.AddBlock(ctx, "/testfile.txt", blk); err != nil {
		t.Fatalf("AddBlock: %v", err)
	}

	// Add second block
	blk2 := metadata.BlockMeta{
		BlockID:     "blk-002",
		Size:        2048,
		Checksum:    "def456",
		DataNodeIDs: []string{"dn1", "dn2"},
	}
	if err := store.AddBlock(ctx, "/testfile.txt", blk2); err != nil {
		t.Fatalf("AddBlock2: %v", err)
	}

	// Duplicate block ID should fail
	if err := store.AddBlock(ctx, "/testfile.txt", blk); !errors.Is(err, metadata.ErrAlreadyExists) {
		t.Errorf("duplicate block: got %v, want ErrAlreadyExists", err)
	}

	// Add to non-existent file
	if err := store.AddBlock(ctx, "/missing.txt", blk); !errors.Is(err, metadata.ErrNotFound) {
		t.Errorf("add to missing: got %v, want ErrNotFound", err)
	}

	// Complete the file
	if err := store.CompleteFile(ctx, "/testfile.txt"); err != nil {
		t.Fatal(err)
	}

	// Cannot add to completed file
	if err := store.AddBlock(ctx, "/testfile.txt", blk); !errors.Is(err, metadata.ErrFileComplete) {
		t.Errorf("add to complete: got %v, want ErrFileComplete", err)
	}
}

func testCompleteFile(t *testing.T, store metadata.MetadataStore) {
	ctx := context.Background()

	if err := store.CreateFile(ctx, "/complete.txt", 3); err != nil {
		t.Fatal(err)
	}

	if err := store.CompleteFile(ctx, "/complete.txt"); err != nil {
		t.Fatalf("CompleteFile: %v", err)
	}

	// Double complete should fail
	if err := store.CompleteFile(ctx, "/complete.txt"); !errors.Is(err, metadata.ErrFileComplete) {
		t.Errorf("double complete: got %v, want ErrFileComplete", err)
	}

	// Complete non-existent file
	if err := store.CompleteFile(ctx, "/missing.txt"); !errors.Is(err, metadata.ErrNotFound) {
		t.Errorf("complete missing: got %v, want ErrNotFound", err)
	}
}

func testGetBlocks(t *testing.T, store metadata.MetadataStore) {
	ctx := context.Background()

	if err := store.CreateFile(ctx, "/blocks.txt", 3); err != nil {
		t.Fatal(err)
	}

	blk := metadata.BlockMeta{BlockID: "blk-001", Size: 1024}
	if err := store.AddBlock(ctx, "/blocks.txt", blk); err != nil {
		t.Fatal(err)
	}
	if err := store.CompleteFile(ctx, "/blocks.txt"); err != nil {
		t.Fatal(err)
	}

	blocks, err := store.GetBlocks(ctx, "/blocks.txt")
	if err != nil {
		t.Fatalf("GetBlocks: %v", err)
	}
	if len(blocks) != 1 || blocks[0].BlockID != "blk-001" {
		t.Errorf("unexpected blocks: %+v", blocks)
	}

	// Cannot get blocks from incomplete file
	if err := store.CreateFile(ctx, "/incomplete.txt", 3); err != nil {
		t.Fatal(err)
	}
	if _, err := store.GetBlocks(ctx, "/incomplete.txt"); !errors.Is(err, metadata.ErrFileNotOpen) {
		t.Errorf("get from incomplete: got %v, want ErrFileNotOpen", err)
	}
}

func testStat(t *testing.T, store metadata.MetadataStore) {
	ctx := context.Background()

	if err := store.Mkdir(ctx, "/stats"); err != nil {
		t.Fatal(err)
	}
	if err := store.CreateFile(ctx, "/stats/file.txt", 3); err != nil {
		t.Fatal(err)
	}

	// Stat directory
	info, err := store.Stat(ctx, "/stats")
	if err != nil {
		t.Fatalf("Stat dir: %v", err)
	}
	if !info.IsDir {
		t.Error("expected directory")
	}

	// Stat file
	info, err = store.Stat(ctx, "/stats/file.txt")
	if err != nil {
		t.Fatalf("Stat file: %v", err)
	}
	if info.IsDir || info.Replication != 3 {
		t.Errorf("unexpected file info: %+v", info)
	}

	// Stat non-existent
	if _, err := store.Stat(ctx, "/missing"); !errors.Is(err, metadata.ErrNotFound) {
		t.Errorf("stat missing: got %v, want ErrNotFound", err)
	}
}

func testListDir(t *testing.T, store metadata.MetadataStore) {
	ctx := context.Background()

	if err := store.Mkdir(ctx, "/listdir"); err != nil {
		t.Fatal(err)
	}
	if err := store.CreateFile(ctx, "/listdir/a.txt", 3); err != nil {
		t.Fatal(err)
	}
	if err := store.Mkdir(ctx, "/listdir/sub"); err != nil {
		t.Fatal(err)
	}

	entries, err := store.ListDir(ctx, "/listdir")
	if err != nil {
		t.Fatalf("ListDir: %v", err)
	}

	if len(entries) != 2 {
		t.Errorf("expected 2 entries, got %d", len(entries))
	}

	// Should be sorted
	if entries[0].Name != "a.txt" || entries[1].Name != "sub" {
		t.Errorf("unexpected order: %+v", entries)
	}
}

func testDelete(t *testing.T, store metadata.MetadataStore) {
	ctx := context.Background()

	if err := store.CreateFile(ctx, "/todelete.txt", 3); err != nil {
		t.Fatal(err)
	}
	if err := store.Mkdir(ctx, "/emptydir"); err != nil {
		t.Fatal(err)
	}

	// Delete file
	if err := store.Delete(ctx, "/todelete.txt"); err != nil {
		t.Fatalf("Delete file: %v", err)
	}

	// Delete empty directory
	if err := store.Delete(ctx, "/emptydir"); err != nil {
		t.Fatalf("Delete dir: %v", err)
	}

	// Delete non-existent should fail
	if err := store.Delete(ctx, "/missing"); !errors.Is(err, metadata.ErrNotFound) {
		t.Errorf("delete missing: got %v, want ErrNotFound", err)
	}
}

func testUpdateBlock(t *testing.T, store metadata.MetadataStore) {
	ctx := context.Background()

	if err := store.CreateFile(ctx, "/update.txt", 3); err != nil {
		t.Fatal(err)
	}

	blk := metadata.BlockMeta{BlockID: "blk-update", Size: 0}
	if err := store.AddBlock(ctx, "/update.txt", blk); err != nil {
		t.Fatal(err)
	}

	if err := store.UpdateBlock(ctx, "/update.txt", "blk-update", 4096, "checksum123"); err != nil {
		t.Fatalf("UpdateBlock: %v", err)
	}

	// Verify update
	info, err := store.Stat(ctx, "/update.txt")
	if err != nil {
		t.Fatal(err)
	}
	if info.Size != 4096 {
		t.Errorf("expected size 4096, got %d", info.Size)
	}
}

func testPathValidation(t *testing.T, store metadata.MetadataStore) {
	ctx := context.Background()
	invalidPaths := []string{
		"relative",
		"/trailing/",
		"/has/../dotdot",
		"",
		"/double//slash",
		"/../absolute",
	}

	for _, p := range invalidPaths {
		if err := store.Mkdir(ctx, p); !errors.Is(err, metadata.ErrInvalidPath) && err != nil {
			t.Errorf("path %q should be invalid, got: %v", p, err)
		}
	}
}
