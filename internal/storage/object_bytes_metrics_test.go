package storage

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestObjectByteMetricsAccountForPublicationAndRemoval(t *testing.T) {
	for _, tc := range []struct{ kind, key string }{
		{"index_field", "indexes/parquet/versions/v1/fields/host/name/shards/0.parquet"},
		{"index_entity_page", "indexes/parquet/versions/v1/entities/pages/0.parquet"},
		{"index_edge", "indexes/parquet/versions/v1/edges/0.parquet"},
		{"snapshot", "snapshots/sharded/v1/entities/pages/0.parquet"},
		{"commit", "commits/segments/v1.parquet"},
		{"ingest", "ingest/agent/batches/collector/batch.parquet"},
	} {
		t.Run(tc.kind, func(t *testing.T) {
			ctx := context.Background()
			files, err := OpenFileStore(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			defer files.Close()
			store := NewTenantStore(files, "test")
			key := "test/tenants/tenant-a/" + tc.key
			if err := files.Put(ctx, key, []byte(strings.Repeat("a", 100))); err != nil {
				t.Fatal(err)
			}
			if _, err := files.PutConditional(ctx, key, []byte("conflict"), PutCondition{IfNoneMatch: true}); !errors.Is(err, ErrConflict) {
				t.Fatalf("conflict=%v", err)
			}
			// Restore/streamed publication must measure replacements as well.
			if err := files.putReader(ctx, key, strings.NewReader(strings.Repeat("b", 50))); err != nil {
				t.Fatal(err)
			}
			if err := files.putReader(ctx, key, io.MultiReader(strings.NewReader("partial"), inodeFailingReader{})); err == nil {
				t.Fatal("expected failed publication")
			}
			if data, err := files.Get(ctx, key); err != nil || string(data) != strings.Repeat("b", 50) {
				t.Fatalf("failed publication changed object: %q %v", data, err)
			}
			for range 2 {
				if err := files.Delete(ctx, key); err != nil {
					t.Fatal(err)
				}
			}
			text := inodeMetricsText(store)
			for _, line := range []string{
				fmt.Sprintf(`graphdb_local_object_bytes_added_total{kind=%q,method="written"} 150`, tc.kind),
				fmt.Sprintf(`graphdb_local_object_bytes_added_total{kind=%q,method="linked"} 0`, tc.kind),
				fmt.Sprintf(`graphdb_local_object_bytes_removed_total{kind=%q,reason="replaced"} 100`, tc.kind),
				fmt.Sprintf(`graphdb_local_object_bytes_removed_total{kind=%q,reason="deleted"} 50`, tc.kind),
			} {
				requireInodeMetric(t, text, line)
			}
		})
	}
}

func TestObjectByteMetricsObserveHistoricalFilesWithoutInventory(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	key := "test/tenants/tenant-a/commits/historical.parquet"
	name := filepath.Join(root, filepath.FromSlash(key))
	if err := os.MkdirAll(filepath.Dir(name), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(name, make([]byte, 4096), 0600); err != nil {
		t.Fatal(err)
	}
	files, err := OpenFileStore(root)
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	store := NewTenantStore(files, "test")
	if err := files.Delete(ctx, key); err != nil {
		t.Fatal(err)
	}
	text := inodeMetricsText(store)
	requireInodeMetric(t, text, `graphdb_local_object_bytes_added_total{kind="commit",method="written"} 0`)
	requireInodeMetric(t, text, `graphdb_local_object_bytes_removed_total{kind="commit",reason="deleted"} 4096`)
	// Holding every directory permit must not block a metrics scrape.
	unlock, err := files.lockDirectoryIO(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer unlock()
	requireInodeMetric(t, inodeMetricsText(store), `graphdb_local_object_bytes_removed_total{kind="commit",reason="deleted"} 4096`)
}

func TestObjectByteMetricsDistinguishHardLinks(t *testing.T) {
	ctx := context.Background()
	files, err := OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	store := NewTenantStore(files, "test")
	source := "test/tenants/tenant-a/indexes/parquet/versions/v1/catalogs/abc.parquet"
	target := "test/tenants/tenant-a/indexes/parquet/versions/v1/catalog.parquet"
	if err := files.Put(ctx, source, []byte("abcdef")); err != nil {
		t.Fatal(err)
	}
	linkedCtx := context.WithValue(ctx, immutableFileLinkKey{}, immutableFileLink{files: files, source: source, target: target})
	if _, err := files.PutConditional(linkedCtx, target, []byte("abcdef"), PutCondition{IfNoneMatch: true}); err != nil {
		t.Fatal(err)
	}
	kind := inodeObjectKind(source)
	if files.inodes.objectBytes.linked[kind].Load() == 0 {
		t.Skip("filesystem did not support immutable hard links")
	}
	if err := files.Delete(ctx, source); err != nil {
		t.Fatal(err)
	}
	if data, err := files.Get(ctx, target); err != nil || string(data) != "abcdef" {
		t.Fatalf("remaining link lost: %q %v", data, err)
	}
	if err := files.Delete(ctx, target); err != nil {
		t.Fatal(err)
	}
	text := inodeMetricsText(store)
	for _, line := range []string{
		`graphdb_local_object_bytes_added_total{kind="index_catalog",method="written"} 6`,
		`graphdb_local_object_bytes_added_total{kind="index_catalog",method="linked"} 6`,
		`graphdb_local_object_bytes_removed_total{kind="index_catalog",reason="deleted"} 12`,
		`graphdb_local_object_shared_unlink_bytes_total{kind="index_catalog",reason="deleted"} 6`,
	} {
		requireInodeMetric(t, text, line)
	}
}
