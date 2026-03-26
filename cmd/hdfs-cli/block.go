package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/sid995/godfs/internal/block"
)

// runBlock parses CLI arguments and dispatches to the appropriate local block
// storage operation.
//
// These commands are purely local "Phase 1" debugging utilities:
// they bypass the NameNode/DataNode cluster and interact directly with a
// BlockStore implementation on disk.
// Supported subcommands:
//   - put <src-path>   : Stores a block by content-address, prints block ID to stdout
//   - get <block-id> <dst-path> : Retrieves a block by ID, writes to destination file
func runBlock(args []string, root string) error {
	if len(args) < 1 {
		return fmt.Errorf("block: expected subcommand put or get")
	}
	switch args[0] {
	case "put":
		if len(args) != 2 {
			return fmt.Errorf("block put: need exactly one source path")
		}
		// Run blockPut with the provided source path
		return blockPut(context.Background(), root, args[1])
	case "get":
		if len(args) != 3 {
			return fmt.Errorf("block get: need <block-id> and <dst> path")
		}
		// Run blockGet with block ID and destination path
		return blockGet(context.Background(), root, args[1], args[2])
	default:
		return fmt.Errorf("block: unknown subcommand %q", args[0])
	}
}

// blockPut reads the file at src, computes its content-addressable block ID,
// writes it to local block store under root, and prints the ID.
func blockPut(ctx context.Context, root, src string) error {
	data, err := os.ReadFile(src)
	if err != nil {
		return fmt.Errorf("read source: %w", err)
	}
	store, err := block.NewDiskStore(root)
	if err != nil {
		return err
	}
	id := block.ContentAddressID(data)
	if err := store.Put(ctx, id, data); err != nil {
		return err
	}
	fmt.Println(id) // Print resulting block ID to stdout
	return nil
}

// blockGet retrieves a block by ID from the store at root and writes it atomically to dst.
// Handles errors, ensures destination directory exists, and uses a temp file for safety.
func blockGet(ctx context.Context, root, blockID, dst string) error {
	// Open block storage
	store, err := block.NewDiskStore(root)
	if err != nil {
		return err
	}

	// Fetch the block data by blockID
	data, err := store.Get(ctx, blockID)
	if err != nil {
		if errors.Is(err, block.ErrBlockNotFound) {
			return fmt.Errorf("block not found: %s", blockID)
		}
		return err
	}

	// Ensure destination directory exists
	dir := filepath.Dir(dst)
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return fmt.Errorf("mkdir dst: %w", err)
	}

	// Write to a temporary file in the destination directory
	tmp, err := os.CreateTemp(dir, "hdfs-cli-get-*.tmp")
	if err != nil {
		return fmt.Errorf("createtemp: %w", err)
	}
	tmpPath := tmp.Name()

	// cleanup deletes the temp file if a later step fails
	cleanup := func() {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
	}

	// Write the block data
	if _, err := tmp.Write(data); err != nil {
		cleanup()
		return fmt.Errorf("write temp: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		cleanup()
		return fmt.Errorf("sync temp: %w", err)
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("close temp: %w", err)
	}

	// Atomically rename the temp file to dst, so writes are not interrupted or partial
	if err := os.Rename(tmpPath, dst); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("rename to dst: %w", err)
	}
	return nil
}
