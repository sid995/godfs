// Unit tests for the block storage implementations (MemoryStore and DiskStore).
package block_test

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/sid995/godfs/internal/block"
)

// TestBlockStores verifies that all BlockStore implementations (MemoryStore, DiskStore) behave identically
// according to the BlockStore interface contract:
// - Get returns ErrBlockNotFound on missing
// - Put stores data, is idempotent, and rejects conflicting Put
// - Delete is idempotent and actually removes blocks
func TestBlockStores(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	// cases enumerates all BlockStore implementations to test
	cases := []struct {
		name     string
		newStore func(t *testing.T) block.BlockStore
	}{
		{
			name: "MemoryStore",
			newStore: func(t *testing.T) block.BlockStore {
				t.Helper()
				return block.NewMemoryStore()
			},
		},
		{
			name: "DiskStore",
			newStore: func(t *testing.T) block.BlockStore {
				t.Helper()
				// use t.TempDir to avoid leaking files and ensure isolation
				dir := t.TempDir()
				s, err := block.NewDiskStore(dir)
				if err != nil {
					t.Fatal(err)
				}
				return s
			},
		},
	}

	for _, bc := range cases {
		t.Run(bc.name, func(t *testing.T) {
			t.Parallel()
			s := bc.newStore(t)

			id := "deadbeef"
			data := []byte("hello block")

			// Should not find missing block
			if _, err := s.Get(ctx, id); !errors.Is(err, block.ErrBlockNotFound) {
				t.Fatalf("Get missing: got %v want ErrBlockNotFound", err)
			}
			// Put should store successfully
			if err := s.Put(ctx, id, data); err != nil {
				t.Fatal(err)
			}
			// Get should retrieve what was just put
			got, err := s.Get(ctx, id)
			if err != nil {
				t.Fatal(err)
			}
			if string(got) != string(data) {
				t.Fatalf("Get: got %q want %q", got, data)
			}
			// Repeated Put with same data should be idempotent
			if err := s.Put(ctx, id, data); err != nil {
				t.Fatalf("Put idempotent: %v", err)
			}
			// Put with different data for same id must fail with ErrBlockExists
			if err := s.Put(ctx, id, []byte("other")); !errors.Is(err, block.ErrBlockExists) {
				t.Fatalf("Put conflict: got %v want ErrBlockExists", err)
			}
			// Delete must succeed
			if err := s.Delete(ctx, id); err != nil {
				t.Fatal(err)
			}
			// Repeated Delete should be idempotent
			if err := s.Delete(ctx, id); err != nil {
				t.Fatalf("Delete idempotent: %v", err)
			}
			// Get after delete should report not found
			if _, err := s.Get(ctx, id); !errors.Is(err, block.ErrBlockNotFound) {
				t.Fatalf("Get after delete: got %v want ErrBlockNotFound", err)
			}
		})
	}
}

// TestContentAddressID ensures that the content-address function returns the expected hex encoded block ID.
func TestContentAddressID(t *testing.T) {
	t.Parallel()
	data := []byte("abc")
	want := "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad" // known SHA256("abc")
	if got := block.ContentAddressID(data); got != want {
		t.Fatalf("ContentAddressID: got %q want %q", got, want)
	}
}

// TestDiskStoreCreatesBlocksLayout checks that after storing a block, its path on disk is as expected,
// including that the sharding scheme is honored (stored in {blocks}/{first 2 chars}/{blockID}).
func TestDiskStoreCreatesBlocksLayout(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dir := t.TempDir()
	s, err := block.NewDiskStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	id := block.ContentAddressID([]byte("x"))
	if err := s.Put(ctx, id, []byte("x")); err != nil {
		t.Fatal(err)
	}
	shard := id[:2]
	path := filepath.Join(dir, "blocks", shard, id)
	// Validate block file path exists (EvalSymlinks follows symlinks if present)
	if _, err := filepath.EvalSymlinks(path); err != nil {
		t.Fatalf("expected block file at %q: %v", path, err)
	}
}

// TestInvalidBlockID ensures that various obviously invalid block IDs are always rejected
// by both Get and Put (protects against path traversal and bad inputs).
func TestInvalidBlockID(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	s := block.NewMemoryStore()
	// These cases contain empty, slashes (path traversal), backslash, and ".." substring.
	for _, id := range []string{"", "a/b", "a\\b", "x..y"} {
		if _, err := s.Get(ctx, id); !errors.Is(err, block.ErrInvalidBlockID) {
			t.Fatalf("Get(%q): got %v want ErrInvalidBlockID", id, err)
		}
		if err := s.Put(ctx, id, []byte{1}); !errors.Is(err, block.ErrInvalidBlockID) {
			t.Fatalf("Put(%q): got %v want ErrInvalidBlockID", id, err)
		}
	}
}
