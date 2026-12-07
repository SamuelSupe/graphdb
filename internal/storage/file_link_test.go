package storage

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestImmutableFileLinkPreservesCASBytesAndDeletion(t *testing.T) {
	for _, sameBytes := range []bool{true, false} {
		t.Run(map[bool]string{true: "linked", false: "different_bytes_fallback"}[sameBytes], func(t *testing.T) {
			files, err := OpenFileStore(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			defer files.Close()
			ctx := context.Background()
			source, target := "v1/catalogs/hash.parquet", "v1/catalog.parquet"
			if err := files.Put(ctx, source, []byte("original")); err != nil {
				t.Fatal(err)
			}
			data := []byte("original")
			if !sameBytes {
				data = []byte("different encoding")
			}
			ctx = context.WithValue(ctx, immutableFileLinkKey{}, immutableFileLink{files, source, target})
			meta, err := files.PutConditional(ctx, target, data, PutCondition{IfNoneMatch: true})
			if err != nil || meta.ETag != sha256Hex(data) {
				t.Fatalf("link publication: %+v %v", meta, err)
			}
			left, _ := files.path(source)
			right, _ := files.path(target)
			first, e1 := os.Stat(left)
			second, e2 := os.Stat(right)
			if e1 != nil || e2 != nil || os.SameFile(first, second) != sameBytes {
				t.Fatalf("unexpected inode reuse: %v %v", e1, e2)
			}
			if _, err := files.PutConditional(ctx, target, []byte("must not overwrite"), PutCondition{IfNoneMatch: true}); !errors.Is(err, ErrConflict) {
				t.Fatalf("link bypassed CAS: %v", err)
			}
			// Replacement uses rename, so sharing never exposes in-place writes.
			if err := files.Put(ctx, source, []byte("new source")); err != nil {
				t.Fatal(err)
			}
			if err := files.Delete(ctx, source); err != nil {
				t.Fatal(err)
			}
			if got, err := files.Get(ctx, target); err != nil || string(got) != string(data) {
				t.Fatalf("source mutation damaged alias: %q %v", got, err)
			}
		})
	}
}

func TestImmutableFileLinkBatchBarrierProtectsDirectory(t *testing.T) {
	files, err := OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	source, target := "v1/catalogs/hash.parquet", "v1/catalog.parquet"
	data := []byte("catalog")
	ctx := context.Background()
	if err := files.Put(ctx, source, data); err != nil {
		t.Fatal(err)
	}
	ctx = context.WithValue(ctx, immutableFileLinkKey{}, immutableFileLink{files, source, target})
	batch := context.WithValue(ctx, fileBatchKey{}, files)
	if _, err := files.PutConditional(batch, target, data, PutCondition{IfNoneMatch: true}); err != nil {
		t.Fatal(err)
	}
	filename, _ := files.path(target)
	files.runtime.mu.Lock()
	pending := files.runtime.pendingDirectories.pending(filepath.Dir(filename))
	files.runtime.mu.Unlock()
	if !pending {
		t.Fatal("linked catalog skipped its batch durability barrier")
	}
	if release, reason := files.tryBeginDirectoryPrune("v1"); release != nil || reason != "pending_batch_sync" {
		if release != nil {
			release()
		}
		t.Fatalf("cleanup failed to protect pending publication: %s", reason)
	}
	if err := files.Put(ctx, "head", data); err != nil {
		t.Fatal(err)
	}
	files.runtime.mu.Lock()
	pendingCount := files.runtime.pendingDirectories.pendingCount()
	files.runtime.mu.Unlock()
	if pendingCount != 0 {
		t.Fatal("head publication did not drain linked catalog barrier")
	}
}

func TestImmutableFileLinkRejectsSymlinksAndCancellation(t *testing.T) {
	files, err := OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	outside := filepath.Join(t.TempDir(), "outside")
	if err := os.WriteFile(outside, []byte("outside"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(files.root, "source")); err != nil {
		t.Fatal(err)
	}
	ctx := context.WithValue(context.Background(), immutableFileLinkKey{}, immutableFileLink{files, "source", "target"})
	if _, err := files.PutConditional(ctx, "target", []byte("outside"), PutCondition{IfNoneMatch: true}); !errors.Is(err, errFileStoreKey) {
		t.Fatalf("unsafe link source accepted: %v", err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := files.PutConditional(canceled, "target", []byte("outside"), PutCondition{IfNoneMatch: true}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled link accepted: %v", err)
	}
	if _, err := files.Get(context.Background(), "target"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("failed link published a target: %v", err)
	}
}
