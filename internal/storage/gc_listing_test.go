package storage

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
)

type blockedGCListingStore struct {
	ObjectStore
	prefix  string
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (s *blockedGCListingStore) UnwrapObjectStore() ObjectStore { return s.ObjectStore }

func (s *blockedGCListingStore) ListPage(ctx context.Context, prefix, after string, limit int) ([]ObjectInfo, string, error) {
	if prefix == s.prefix {
		// Model the FileStore permit held by one stalled filesystem call,
		// in addition to the surrounding GC locks.
		if files := exclusiveFileStore(s.ObjectStore); files != nil {
			release, err := files.beginOperation(ctx, prefix)
			if err != nil {
				return nil, "", err
			}
			defer release()
		}
		s.once.Do(func() { close(s.entered) })
		select {
		case <-s.release:
		case <-ctx.Done():
			return nil, "", ctx.Err()
		}
	}
	return listObjectPage(ctx, s.ObjectStore, prefix, after, limit)
}

func TestGCListingAllowsCommitAndWALBarrierProgress(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	files, err := OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	objects := &blockedGCListingStore{ObjectStore: files, entered: make(chan struct{}), release: make(chan struct{})}
	store := NewTenantStore(objects, "test")
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:seed", Kind: "host"}}}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.RebuildIndexes(ctx, "tenant-a"); err != nil {
		t.Fatal(err)
	}
	// An old, initially unreferenced page becomes reachable while enumeration
	// is blocked. A resumed batch must load the new catalog before deleting it.
	reusedKey := store.parquetEntityPageVersionKey("tenant-a", 0, "reused")
	data, err := marshalParquetEntityPage(ctx, EntityPageData{TenantID: "tenant-a", Shard: "reused", Version: 0,
		Entities: []graph.Entity{{ID: "host:old", Kind: "host"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := files.Put(ctx, reusedKey, data); err != nil {
		t.Fatal(err)
	}
	objects.prefix = store.parquetVersionRootPrefix("tenant-a")
	config := testIngestServiceConfig(t)
	config.FlushInterval = time.Hour
	service, err := OpenIngestService(store, config)
	if err != nil {
		t.Fatal(err)
	}
	defer closeIngestService(t, service)
	gcCtx, cancelGC := context.WithCancel(ctx)
	done := make(chan struct{})
	var gcErr error
	go func() {
		_, gcErr = store.RunGC(gcCtx, "tenant-a", GCOptions{CleanupIndexOrphans: true})
		close(done)
	}()
	unblock := sync.OnceFunc(func() { close(objects.release) })
	defer func() { unblock(); cancelGC(); <-done }()
	select {
	case <-objects.entered:
	case <-ctx.Done():
		t.Fatal("GC never reached index listing")
	}
	accepted, err := service.Accept(ctx, "tenant-a", ingestEntityRequest("pending", "host:wal"))
	if err != nil {
		t.Fatal(err)
	}
	foreground, cancelForeground := context.WithTimeout(ctx, 3*time.Second)
	defer cancelForeground()
	committed, err := store.Commit(foreground, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:direct", Kind: "host"}}}, CommitOptions{})
	if err != nil {
		t.Fatalf("commit/WAL barrier waited for GC directory listing: %v", err)
	}
	ingested, err := service.Wait(foreground, accepted)
	if err != nil {
		t.Fatalf("accepted WAL did not complete before commit: %v", err)
	}
	if committed.Version != ingested.Version+1 {
		t.Fatalf("commit bypassed accepted WAL: commit=%d ingest=%d", committed.Version, ingested.Version)
	}
	if err := func() error {
		unlock, err := store.lockTenantForeground(foreground, "tenant-a")
		if err != nil {
			return err
		}
		defer unlock()
		catalog, meta, err := store.getIndexCatalogWithMeta(foreground, "tenant-a")
		if err != nil {
			return err
		}
		catalog.EntityPages = append(catalog.EntityPages, EntityPageSpec{Shard: "reused", Format: IndexFormatParquet, Objects: []IndexObject{{Key: reusedKey}}})
		_, err = store.putIndexCatalogWithMeta(foreground, "tenant-a", catalog, meta)
		return err
	}(); err != nil {
		t.Fatal(err)
	}
	unblock()
	select {
	case <-done:
		if gcErr != nil {
			t.Fatal(gcErr)
		}
	case <-ctx.Done():
		t.Fatal("GC did not finish")
	}
	cold := NewTenantStore(files, "test")
	g, _, err := cold.Load(ctx, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"host:seed", "host:wal", "host:direct"} {
		if _, ok := g.GetEntity(id); !ok {
			t.Fatalf("GC removed concurrently published data %q", id)
		}
	}
	catalog, err := cold.GetIndexCatalog(ctx, "tenant-a")
	if err != nil || len(catalog.EntityPages) == 0 {
		t.Fatalf("published index lost after GC: %+v %v", catalog, err)
	}
	if _, err := files.Get(ctx, reusedKey); err != nil {
		t.Fatalf("GC removed newly referenced old page: %v", err)
	}
}

func TestLocalGCListingRetentionAndResume(t *testing.T) {
	for _, dryRun := range []bool{false, true} {
		for _, budget := range []int{0, 1} {
			t.Run(fmt.Sprintf("dry_%t_budget_%d", dryRun, budget), func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cancel()
				files, err := OpenFileStore(t.TempDir())
				if err != nil {
					t.Fatal(err)
				}
				defer files.Close()
				store := NewTenantStore(files, "test")
				defer store.ShutdownTasks(ctx)
				want := make(map[string]bool)
				for i := 1; i <= 3; i++ {
					if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: fmt.Sprintf("host:%d", i), Kind: "host"}}}, CommitOptions{}); err != nil {
						t.Fatal(err)
					}
					manifest, err := store.Compact(ctx, "tenant-a")
					if err != nil {
						t.Fatal(err)
					}
					if i < 3 {
						want[manifest.SnapshotKey] = true
						objects, err := files.List(ctx, store.snapshotVersionPrefix("tenant-a", manifest.SnapshotVersion)+"/")
						if err != nil {
							t.Fatal(err)
						}
						for _, object := range objects {
							want[object.Key] = true
						}
					}
				}
				for _, key := range putExpiredTaskObjectGroup(t, ctx, store, files) {
					want[key] = true
				}
				want[putExpiredDeadLetter(t, ctx, store, "tenant-a", "agent", "old")] = true
				seen := make(map[string]bool)
				options := GCOptions{KeepSnapshots: 1, DeadLetterMaxAge: time.Hour, TaskMaxAge: time.Hour, DryRun: dryRun, MaxDeletes: budget}
				for attempt := 0; ; attempt++ {
					if attempt > len(want)+10 {
						t.Fatal("GC did not finish")
					}
					report, err := store.RunGC(ctx, "tenant-a", options)
					if err != nil {
						t.Fatal(err)
					}
					keys := report.Checkpoint.DeletedKeys
					if dryRun {
						keys = report.Checkpoint.PlannedKeys
					}
					for _, key := range keys {
						if seen[key] {
							t.Fatalf("candidate processed twice across listing handoffs: %s", key)
						}
						seen[key] = true
					}
					if report.Checkpoint.Completed {
						break
					}
					if !report.Checkpoint.Paused || report.Checkpoint.NextCursor == "" || (len(keys) == 0 && report.Checkpoint.NextCursor == options.CheckpointCursor) {
						t.Fatalf("checkpoint did not advance: %+v", report.Checkpoint)
					}
					// Snapshot phases can move back to their flat anchor; task
					// groups can reuse a cursor while deleting different children.
					options.CheckpointCursor = report.Checkpoint.NextCursor
				}
				for key := range want {
					if !seen[key] {
						t.Fatalf("retention skipped %s", key)
					}
					_, err := files.Get(ctx, key)
					if (dryRun && err != nil) || (!dryRun && !errors.Is(err, ErrNotFound)) {
						t.Fatalf("candidate %s dry=%t: %v", key, dryRun, err)
					}
				}
				cold := NewTenantStore(files, "test")
				g, _, err := cold.Load(ctx, "tenant-a")
				if err != nil {
					t.Fatal(err)
				}
				for i := 1; i <= 3; i++ {
					if _, ok := g.GetEntity(fmt.Sprintf("host:%d", i)); !ok {
						t.Fatalf("current snapshot lost entity %d", i)
					}
				}
			})
		}
	}
}

func TestGCListingCancellationReleasesLocks(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	files, err := OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	objects := &blockedGCListingStore{ObjectStore: files, entered: make(chan struct{}), release: make(chan struct{})}
	store := NewTenantStore(objects, "test")
	if _, err := store.InitTenant(ctx, "tenant-a"); err != nil {
		t.Fatal(err)
	}
	objects.prefix = store.commitPrefix("tenant-a")
	gcCtx, cancelGC := context.WithCancel(ctx)
	defer cancelGC()
	done := make(chan error, 1)
	go func() { _, err := store.RunGC(gcCtx, "tenant-a", GCOptions{}); done <- err }()
	select {
	case <-objects.entered:
	case <-ctx.Done():
		t.Fatal("GC did not start listing")
	}
	cancelGC()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled listing: %v", err)
	}
	if len(files.gcEnumeration.sessions) != 0 || files.gcEnumeration.bytes != 0 {
		t.Fatal("canceled GC retained continuation state")
	}
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:1", Kind: "host"}}}, CommitOptions{}); err != nil {
		t.Fatalf("canceled GC leaked a lock: %v", err)
	}
}

func TestGCListingHandoffDoesNotHideSyncFailure(t *testing.T) {
	ctx := context.Background()
	files, err := OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	store := NewTenantStore(files, "test")
	if _, err := store.InitTenant(ctx, "tenant-a"); err != nil {
		t.Fatal(err)
	}
	parent := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(parent, []byte("not a directory"), 0600); err != nil {
		t.Fatal(err)
	}
	missing := filepath.Join(parent, "child")
	files.runtime.pendingDeleteDirectories.mark(missing)
	defer clearTestPendingDir(&files.runtime.pendingDeleteDirectories, missing)
	report, err := store.RunGC(ctx, "tenant-a", GCOptions{})
	var pathErr *os.PathError
	if !errors.As(err, &pathErr) || pathErr.Path != missing || report.Checkpoint.Completed {
		t.Fatalf("directory sync failure was hidden by listing handoff: %+v %v", report.Checkpoint, err)
	}
	if len(files.gcEnumeration.sessions) != 0 || files.gcEnumeration.bytes != 0 {
		t.Fatal("failed GC retained continuation state")
	}
}

func TestLocalGCListingRetainsCatalogFailure(t *testing.T) {
	ctx := context.Background()
	files, err := OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	store := NewTenantStore(files, "test")
	if _, err := store.CreateTenant(ctx, "tenant-a", TenantCreateOptions{}); err != nil {
		t.Fatal(err)
	}
	key := putExpiredDeadLetter(t, ctx, store, "tenant-a", "agent", "expired")
	if err := files.Put(ctx, store.indexCatalogKey("tenant-a"), []byte("corrupt catalog")); err != nil {
		t.Fatal(err)
	}
	report, err := store.RunGC(ctx, "tenant-a", GCOptions{CleanupIndexOrphans: true, DeadLetterMaxAge: time.Hour})
	if err == nil || report.IndexCleanupError == "" || report.Checkpoint.Completed {
		t.Fatalf("catalog error was hidden across listing handoffs: %+v %v", report, err)
	}
	if _, err := files.Get(ctx, key); !errors.Is(err, ErrNotFound) {
		t.Fatalf("catalog error starved independent retention: %v", err)
	}
}
