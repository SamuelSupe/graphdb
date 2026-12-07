package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func inodeMetricsText(store *TenantStore) string {
	var out bytes.Buffer
	store.WriteInodeMetrics(&out)
	return out.String()
}

func requireInodeMetric(t *testing.T, text, line string) {
	t.Helper()
	if !strings.Contains(text, line+"\n") {
		t.Fatalf("missing metric %q in:\n%s", line, text)
	}
}

func TestInodeMetricsCountActualFileAndDirectoryChanges(t *testing.T) {
	ctx := context.Background()
	files, err := OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	store := NewTenantStore(files, "test")
	key := "test/tenants/tenant-a/indexes/parquet/versions/v1/fields/host/status/shards/online.parquet"
	for _, content := range []string{"first", "replacement"} {
		if err := files.Put(ctx, key, []byte(content)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := files.PutConditional(ctx, key, []byte("conflict"), PutCondition{IfNoneMatch: true}); !errors.Is(err, ErrConflict) {
		t.Fatalf("conditional put = %v", err)
	}
	text := inodeMetricsText(store)
	requireInodeMetric(t, text, `graphdb_local_entries_total{entry="file",kind="index_field",operation="created"} 1`)
	requireInodeMetric(t, text, `graphdb_local_entries_total{entry="file",kind="index_field",operation="replaced"} 1`)
	requireInodeMetric(t, text, `graphdb_local_temp_files_total{outcome="created"} 2`)
	requireInodeMetric(t, text, `graphdb_local_temp_files_total{outcome="published"} 2`)
	var directories uint64
	if err := filepath.WalkDir(files.root, func(path string, entry os.DirEntry, err error) error {
		if err == nil && path != files.root && entry.IsDir() {
			directories++
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	var created uint64
	for k := range inodeKinds {
		created += files.inodes.directories[k][inodeCreated].Load()
	}
	if created != directories || created == 0 {
		t.Fatalf("mkdir count=%d, actual directories=%d", created, directories)
	}
	// Hold an ordinary IO permit. Object removal is allowed, but optional
	// empty-directory pruning must defer without blocking behind this permit.
	unlock, err := files.lockDirectoryIO(ctx)
	if err != nil {
		t.Fatal(err)
	}
	release := sync.OnceFunc(unlock)
	defer release()
	for range 2 {
		if err := files.Delete(ctx, key); err != nil {
			t.Fatal(err)
		}
	}
	text = inodeMetricsText(store)
	requireInodeMetric(t, text, `graphdb_local_entries_total{entry="file",kind="index_field",operation="deleted"} 1`)
	requireInodeMetric(t, text, `graphdb_local_parent_prune_total{outcome="busy"} 1`)
	requireInodeMetric(t, text, `graphdb_local_parent_prune_pending 1`)
	release()
	for range 30 {
		if err := files.pruneEmptyObjectParents(ctx, nil); err != nil {
			t.Fatal(err)
		}
		if len(files.runtime.pendingPrunes) == 0 {
			break
		}
	}
	var removed uint64
	for k := range inodeKinds {
		removed += files.inodes.directories[k][inodeDeleted].Load()
	}
	if removed != created {
		t.Fatalf("directory reclamation mismatch: created=%d removed=%d", created, removed)
	}
	requireInodeMetric(t, inodeMetricsText(store), `graphdb_local_parent_prune_pending 0`)
}

type inodeFailingReader struct{}

func (inodeFailingReader) Read([]byte) (int, error) { return 0, errors.New("injected write failure") }

func TestInodeMetricsFailedPublicationCleansTemporaryFile(t *testing.T) {
	files, err := OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	store := NewTenantStore(files, "test")
	key := "test/tenants/a/indexes/parquet/versions/v1/entities/pages/0.parquet"
	path, err := files.path(key)
	if err != nil {
		t.Fatal(err)
	}
	if err := files.ensureSafeParent(path, nil); err != nil {
		t.Fatal(err)
	}
	ctx := context.WithValue(context.Background(), filePublicationKey{}, filePublication{files: files, key: key})
	if err := writeReaderAtomicContext(ctx, nil, path, inodeFailingReader{}, nil, false); err == nil {
		t.Fatal("expected injected write failure")
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("failed publication created destination: %v", err)
	}
	entries, err := os.ReadDir(filepath.Dir(path))
	if err != nil || len(entries) != 0 {
		t.Fatalf("temporary file leaked: %v %v", entries, err)
	}
	text := inodeMetricsText(store)
	requireInodeMetric(t, text, `graphdb_local_entries_total{entry="file",kind="index_entity_page",operation="created"} 0`)
	requireInodeMetric(t, text, `graphdb_local_temp_files_total{outcome="created"} 1`)
	requireInodeMetric(t, text, `graphdb_local_temp_files_total{outcome="removed"} 1`)
	requireInodeMetric(t, text, `graphdb_local_temp_files_total{outcome="published"} 0`)
}

func TestInodeMetricsScrapeDoesNotWaitForFilesystemOrExposeKeys(t *testing.T) {
	files, err := OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	store := NewTenantStore(files, "test")
	for i := range maxPendingParentPrunes + 7 {
		files.deferParentPrunes([]string{fmt.Sprintf("test/tenants/secret-tenant/indexes/parquet/versions/v%d/field-secret/key", i)})
	}
	unlock, err := files.lockDirectoryIOWeight(context.Background(), directoryIOCapacity)
	if err != nil {
		t.Fatal(err)
	}
	release := sync.OnceFunc(unlock)
	defer release()
	done := make(chan string, 1)
	go func() { done <- inodeMetricsText(store) }()
	select {
	case text := <-done:
		requireInodeMetric(t, text, `graphdb_local_parent_prune_pending 1024`)
		requireInodeMetric(t, text, `graphdb_local_parent_prune_dropped_total 7`)
		for _, secret := range []string{"secret-tenant", "field-secret", "versions/v", files.root} {
			if strings.Contains(text, secret) {
				t.Fatalf("unbounded identity leaked into metrics: %q", secret)
			}
		}
	case <-time.After(time.Second):
		t.Fatal("metric scrape waited for directory IO")
	}
}

func TestInodeMetricsConcurrentWritesViewsAndScrapes(t *testing.T) {
	files, err := OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	store := NewTenantStore(files, "test")
	var workers sync.WaitGroup
	for i := range 4 {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for n := range 12 {
				ctx, release, err := store.ReadViewContext(context.Background(), fmt.Sprintf("tenant-%d", i))
				if err != nil {
					t.Error(err)
					return
				}
				key := fmt.Sprintf("test/tenants/tenant-%d/commits/%d.parquet", i, n)
				if err := files.Put(ctx, key, []byte("data")); err != nil {
					t.Error(err)
				}
				store.WriteInodeMetrics(io.Discard)
				if err := files.Delete(ctx, key); err != nil {
					t.Error(err)
				}
				release()
			}
		}()
	}
	workers.Wait()
	text := inodeMetricsText(store)
	requireInodeMetric(t, text, `graphdb_local_entries_total{entry="file",kind="commit",operation="created"} 48`)
	requireInodeMetric(t, text, `graphdb_local_entries_total{entry="file",kind="commit",operation="deleted"} 48`)
	requireInodeMetric(t, text, `graphdb_local_read_views_active 0`)
}
