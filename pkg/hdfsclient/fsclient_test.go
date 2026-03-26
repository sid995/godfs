package hdfsclient_test

import (
	"context"
	"errors"
	"testing"

	"github.com/sid995/godfs/internal/block"
	"github.com/sid995/godfs/internal/namenode/metadata"
	"github.com/sid995/godfs/internal/namenode/service"
	"github.com/sid995/godfs/pkg/hdfsclient"
)

func TestFileSystemClient(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	// Setup in-memory stores
	metaStore := metadata.NewMemoryStore()
	nnService := service.NewNameNodeService(metaStore)
	blockStore := block.NewMemoryStore()
	client := hdfsclient.NewFileSystemClient(nnService, blockStore)

	t.Run("FullFileLifecycle", func(t *testing.T) {
		testFullFileLifecycle(t, ctx, client, blockStore)
	})

	t.Run("DirectoryOperations", func(t *testing.T) {
		testDirectoryOperations(t, ctx, client)
	})

	t.Run("ErrorCases", func(t *testing.T) {
		testErrorCases(t, ctx, client)
	})
}

func testFullFileLifecycle(t *testing.T, ctx context.Context, client *hdfsclient.FileSystemClient, bs block.BlockStore) {
	const testPath = "/testfile.txt"
	const replication = 3

	// 1. Create file
	if err := client.CreateFile(ctx, testPath, replication); err != nil {
		t.Fatalf("CreateFile: %v", err)
	}

	// 2. Write data as blocks
	data1 := []byte("hello from block 1")
	blockID1, err := client.WriteBlock(ctx, testPath, data1)
	if err != nil {
		t.Fatalf("WriteBlock1: %v", err)
	}

	data2 := []byte("and block 2 with more content")
	blockID2, err := client.WriteBlock(ctx, testPath, data2)
	if err != nil {
		t.Fatalf("WriteBlock2: %v", err)
	}

	// 3. Complete the file
	if err := client.CompleteFile(ctx, testPath); err != nil {
		t.Fatalf("CompleteFile: %v", err)
	}

	// 4. Read it back
	readData, err := client.ReadFile(ctx, testPath)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}

	expected := append(data1, data2...)
	if string(readData) != string(expected) {
		t.Errorf("Read mismatch: got %q, want %q", readData, expected)
	}

	// 5. Verify metadata
	info, err := client.GetFileInfo(ctx, testPath)
	if err != nil {
		t.Fatalf("GetFileInfo: %v", err)
	}
	if info.Size != int64(len(expected)) || info.Replication != replication || info.IsDir {
		t.Errorf("unexpected FileInfo: %+v", info)
	}

	// 6. Verify blocks were stored
	if _, err := bs.Get(ctx, blockID1); err != nil {
		t.Errorf("block1 not in BlockStore: %v", err)
	}
	if _, err := bs.Get(ctx, blockID2); err != nil {
		t.Errorf("block2 not in BlockStore: %v", err)
	}
}

func testDirectoryOperations(t *testing.T, ctx context.Context, client *hdfsclient.FileSystemClient) {
	if err := client.Mkdir(ctx, "/docs"); err != nil {
		t.Fatalf("Mkdir: %v", err)
	}

	if err := client.Mkdir(ctx, "/docs/project"); err != nil {
		t.Fatalf("Mkdir nested: %v", err)
	}

	if err := client.CreateFile(ctx, "/docs/project/readme.txt", 2); err != nil {
		t.Fatalf("CreateFile in dir: %v", err)
	}

	// List directory
	entries, err := client.ListDir(ctx, "/docs")
	if err != nil {
		t.Fatalf("ListDir: %v", err)
	}
	if len(entries) != 1 || entries[0].Name != "project" {
		t.Errorf("unexpected dir listing: %+v", entries)
	}

	// Stat directory
	info, err := client.GetFileInfo(ctx, "/docs")
	if err != nil {
		t.Fatalf("Stat dir: %v", err)
	}
	if !info.IsDir {
		t.Error("expected IsDir=true for directory")
	}
}

func testErrorCases(t *testing.T, ctx context.Context, client *hdfsclient.FileSystemClient) {
	// Read non-existent file
	if _, err := client.ReadFile(ctx, "/missing.txt"); !errors.Is(err, metadata.ErrNotFound) {
		t.Errorf("read missing: got %v, want ErrNotFound", err)
	}

	// Create duplicate file
	if err := client.CreateFile(ctx, "/dup.txt", 3); err != nil {
		t.Fatal(err)
	}
	if err := client.CreateFile(ctx, "/dup.txt", 3); !errors.Is(err, metadata.ErrAlreadyExists) {
		t.Errorf("duplicate create: got %v, want ErrAlreadyExists", err)
	}

	// Write to non-existent file
	if _, err := client.WriteBlock(ctx, "/missing.txt", []byte("data")); !errors.Is(err, metadata.ErrNotFound) {
		t.Errorf("write to missing: got %v, want ErrNotFound", err)
	}

	// Complete non-existent file
	if err := client.CompleteFile(ctx, "/missing2.txt"); !errors.Is(err, metadata.ErrNotFound) {
		t.Errorf("complete missing: got %v, want ErrNotFound", err)
	}
}
