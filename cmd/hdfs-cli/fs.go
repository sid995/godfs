package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/sid995/godfs/internal/namenode/metadata"
	"github.com/sid995/godfs/pkg/hdfsclient"
)

// runFS executes cluster filesystem commands against the NameNode and then
// directly against DataNodes for data-plane operations.
//
// This CLI is intentionally "thin": it maps subcommands to calls on
// `pkg/hdfsclient.FileSystemClient`.
func runFS(args []string, namenode string) error {
	if namenode == "" {
		return fmt.Errorf("fs: set -namenode or GODFS_NAMENODE (NameNode gRPC address)")
	}
	if len(args) < 1 {
		return fmt.Errorf("fs: expected subcommand (mkdir, create, put, cat, rm, ls, stat)")
	}

	ctx := context.Background()
	client, err := hdfsclient.NewFileSystemClient(namenode)
	if err != nil {
		return err
	}
	defer func() { _ = client.Close() }()

	switch args[0] {
	case "mkdir":
		if len(args) != 2 {
			return fmt.Errorf("fs mkdir: need <path>")
		}
		return client.Mkdir(ctx, normalizePath(args[1]))
	case "create":
		// create provisions metadata (directory structure + an empty under-construction file).
		// It does not upload bytes; bytes are added via `put` in this simplified Phase 3 CLI.
		if len(args) < 2 || len(args) > 3 {
			return fmt.Errorf("fs create: need <path> [replication]")
		}
		rep := 1
		if len(args) == 3 {
			r, err := strconv.Atoi(args[2])
			if err != nil {
				return fmt.Errorf("replication: %w", err)
			}
			rep = r
		}
		p := normalizePath(args[1])
		if err := ensureParentDirs(ctx, client, p); err != nil {
			return err
		}
		return client.CreateFile(ctx, p, rep)
	case "put":
		// put is the simplest write path for Phase 3:
		// - create metadata for the file (if missing)
		// - allocate a block on the NameNode
		// - upload the whole local file as a single block to the DataNode
		// - mark the file complete so reads are allowed
		if len(args) != 3 {
			return fmt.Errorf("fs put: need <local-src> <dst-path>")
		}
		data, err := os.ReadFile(args[1])
		if err != nil {
			return fmt.Errorf("read local file: %w", err)
		}
		dst := normalizePath(args[2])
		if err := ensureParentDirs(ctx, client, dst); err != nil {
			return err
		}
		if err := client.CreateFile(ctx, dst, 1); err != nil && !errors.Is(err, metadata.ErrAlreadyExists) {
			return err
		}
		if _, err := client.WriteBlock(ctx, dst, data); err != nil {
			return err
		}
		return client.CompleteFile(ctx, dst)
	case "cat":
		if len(args) != 2 {
			return fmt.Errorf("fs cat: need <path>")
		}
		data, err := client.ReadFile(ctx, normalizePath(args[1]))
		if err != nil {
			return err
		}
		_, err = os.Stdout.Write(data)
		return err
	case "rm":
		if len(args) != 2 {
			return fmt.Errorf("fs rm: need <path>")
		}
		return client.DeleteFile(ctx, normalizePath(args[1]))
	case "ls":
		if len(args) != 2 {
			return fmt.Errorf("fs ls: need <path>")
		}
		entries, err := client.ListDir(ctx, normalizePath(args[1]))
		if err != nil {
			return err
		}
		for _, e := range entries {
			suffix := ""
			if e.IsDir {
				suffix = "/"
			}
			fmt.Println(e.Name + suffix)
		}
		return nil
	case "stat":
		if len(args) != 2 {
			return fmt.Errorf("fs stat: need <path>")
		}
		info, err := client.GetFileInfo(ctx, normalizePath(args[1]))
		if err != nil {
			return err
		}
		fmt.Printf("path=%s is_dir=%v size=%d replication=%d state=%v blocks=%d\n",
			info.Path, info.IsDir, info.Size, info.Replication, info.State, len(info.BlockIDs))
		return nil
	default:
		return fmt.Errorf("fs: unknown subcommand %q", args[0])
	}
}

func normalizePath(p string) string {
	// The metadata layer expects absolute, clean, slash-normalized paths.
	// This helper makes CLI input tolerant of `docs/file.txt` by forcing
	// a leading slash and then applying filepath.Clean.
	p = filepath.ToSlash(p)
	if !strings.HasPrefix(p, "/") {
		p = "/" + p
	}
	return filepath.Clean(p)
}

func ensureParentDirs(ctx context.Context, c *hdfsclient.FileSystemClient, filePath string) error {
	dir := filepath.ToSlash(filepath.Dir(filePath))
	if dir == "/" || dir == "." {
		return nil
	}
	dir = strings.TrimPrefix(dir, "/")
	parts := strings.Split(dir, "/")
	var acc string
	for _, part := range parts {
		if part == "" || part == "." {
			continue
		}
		acc += "/" + part
		if err := c.Mkdir(ctx, acc); err != nil && !errors.Is(err, metadata.ErrAlreadyExists) {
			return err
		}
	}
	return nil
}
