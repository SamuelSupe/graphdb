package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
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
	files := NewMemoryStore()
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
				files := NewMemoryStore()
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
					} else if manifest.SnapshotCatalogKey != "" {
						// Incremental dirty-shard compaction (INV-43) legitimately reuses
						// unchanged v1/v2 shards inside the live v3 snapshot catalog;
						// exclude those live reused keys from deletion expectations.
						if liveCat, catErr := store.getShardedSnapshotCatalog(ctx, "tenant-a", manifest.SnapshotCatalogKey); catErr == nil {
							delete(want, liveCat.Schema.Key)
							for _, p := range liveCat.EntityPages {
								delete(want, p.Key)
							}
							for _, es := range liveCat.EdgeShards {
								delete(want, es.Key)
							}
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
	files := NewMemoryStore()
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
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:1", Kind: "host"}}}, CommitOptions{}); err != nil {
		t.Fatalf("canceled GC leaked a lock: %v", err)
	}
}

func TestLocalGCListingRetainsCatalogFailure(t *testing.T) {
	ctx := context.Background()
	files := NewMemoryStore()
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

type observedGCPageStore struct {
	*MemoryStore
	observe    string
	calls      int
	beforePage func(string) error
}

func (s *observedGCPageStore) ListPage(ctx context.Context, prefix, after string, limit int) ([]ObjectInfo, string, error) {
	if s.beforePage != nil {
		if err := s.beforePage(prefix); err != nil {
			return nil, "", err
		}
	}
	if prefix == s.observe {
		s.calls++
	}
	return s.MemoryStore.ListPage(ctx, prefix, after, limit)
}

func TestS3GCResumesCandidatePageButRevalidatesBeforeDeleting(t *testing.T) {
	for _, invalidate := range []bool{false, true} {
		t.Run(fmt.Sprintf("new_owner_%t", invalidate), func(t *testing.T) {
			const tenant = "tenant-a"
			ctx := t.Context()
			files := &observedGCPageStore{MemoryStore: NewMemoryStore()}
			store := NewTenantStore(files, "test")
			store.s3IndexOptimizations = true
			if _, err := store.CreateTenant(ctx, tenant, TenantCreateOptions{}); err != nil {
				t.Fatal(err)
			}
			files.observe = store.tenantObjectPrefix(tenant) + "ingest/"
			for i := range 5 {
				putExpiredDeadLetter(t, ctx, store, tenant, "src", fmt.Sprintf("b%d", i))
			}
			options := GCOptions{DeadLetterMaxAge: time.Hour, MaxDeletes: 1}
			first, err := store.RunGC(ctx, tenant, options)
			if err != nil || first.DeletedDeadLetters != 1 || !first.Checkpoint.Paused {
				t.Fatalf("first %+v %v", first, err)
			}
			key := store.deadLetterKey(tenant, "src", "src/b3")
			meta, err := files.Head(ctx, key)
			if err != nil {
				t.Fatal(err)
			}
			// A later update is visible even when its key came from the previous page.
			now := time.Now().UTC()
			updated := DeadLetter{ID: "src/b3", TenantID: tenant, Source: "src", BatchID: "b3", Status: "pending", CreatedAt: now, UpdatedAt: now}
			if _, err := store.putDeadLetterWithMeta(ctx, tenant, key, updated, meta); err != nil {
				t.Fatal(err)
			}
			if invalidate {
				store.InvalidateTenantCaches(tenant)
			}
			report := first
			total := 1
			for n := 0; n < 10 && report.Checkpoint.Paused; n++ {
				options.CheckpointCursor = report.Checkpoint.NextCursor
				report, err = store.RunGC(ctx, tenant, options)
				if err != nil {
					t.Fatal(err)
				}
				total += report.DeletedDeadLetters
			}
			want := 1
			if invalidate {
				want++
			}
			if !report.Checkpoint.Completed || files.calls != want || total != 4 {
				t.Fatalf("list calls %d (want %d), deleted %d, checkpoint %+v", files.calls, want, total, report.Checkpoint)
			}
			if _, err := files.Get(ctx, key); err != nil {
				t.Fatalf("updated object lost: %v", err)
			}
		})
	}
}

func TestS3GCReaderScanFollowsTheListingHandoff(t *testing.T) {
	ctx := t.Context()
	const tenant = "tenant-a"
	files := &observedGCPageStore{MemoryStore: NewMemoryStore()}
	store := NewTenantStore(files, "test")
	store.s3IndexOptimizations = true
	if _, err := store.InitTenant(ctx, tenant); err != nil {
		t.Fatal(err)
	}
	files.observe = store.readerHeartbeatPrefix(tenant)
	options := GCOptions{SkipSnapshotCleanup: true, CleanupIndexOrphans: true}
	if _, err := store.RunGC(ctx, tenant, options); err != nil || files.calls != 1 {
		t.Fatalf("empty prefix handoffs required %d reader scans: %v", files.calls, err)
	}
	catalog, err := json.Marshal(ReverseIndexCatalog{LayoutVersion: reverseIndexLayoutVersion, TenantID: tenant, Version: 2})
	if err != nil {
		t.Fatal(err)
	}
	if err := files.Put(ctx, store.reverseIndexCatalogKey(tenant), catalog); err != nil {
		t.Fatal(err)
	}
	old := store.reverseEdgeShardVersionKey(tenant, 1, "rel", "old")
	if err := files.Put(ctx, old, []byte("data")); err != nil {
		t.Fatal(err)
	}
	// A reader arrives after the entry check, while the mutation lock is released.
	files.beforePage = func(prefix string) error {
		if prefix != store.reverseIndexPrefix(tenant) {
			return nil
		}
		files.beforePage = nil
		_, err := store.PutReaderHeartbeat(ctx, tenant, ReaderHeartbeat{ReaderID: "slow", VisibleVersion: 1, ManifestVersion: 2})
		return err
	}
	report, err := store.RunGC(ctx, tenant, options)
	if err != nil || report.ReaderWatermarkVersion != 1 || report.Checkpoint.DeferredFiles == 0 {
		t.Fatalf("late reader was not observed: %+v %v", report, err)
	}
	if _, err := files.Get(ctx, old); err != nil {
		t.Fatalf("old reverse page lost: %v", err)
	}
}

func TestS3GCReusesSegmentSuffixAndPreservesContinuation(t *testing.T) {
	ctx := t.Context()
	const tenant = "tenant-a"
	files := &observedGCPageStore{MemoryStore: NewMemoryStore()}
	store := NewTenantStore(files, "test")
	store.s3IndexOptimizations = true
	if _, err := store.InitTenant(ctx, tenant); err != nil {
		t.Fatal(err)
	}
	files.observe = store.commitSegmentPrefix(tenant)
	// The 64-key recursive page already contains the first segment page.
	// Invalid payloads must still be visited and retained across the boundary.
	for v := int64(1); v <= 70; v++ {
		key := store.commitSegmentKey(tenant, v, v, "invalid")
		if err := files.Put(ctx, key, []byte("invalid")); err != nil {
			t.Fatal(err)
		}
	}
	report, err := store.RunGC(ctx, tenant, GCOptions{MaxDeletes: 3, SkipSnapshotCleanup: true})
	if err != nil || files.calls != 1 || len(report.CommitCleanup.InvalidKeys) != 70 || report.CommitCleanup.Deleted != 0 {
		t.Fatalf("segment LISTs=%d invalid=%d deleted=%d err=%v", files.calls, len(report.CommitCleanup.InvalidKeys), report.CommitCleanup.Deleted, err)
	}
}

func TestS3ContinuedCleanupListsOnlyThePagesItNeeds(t *testing.T) {
	ctx := t.Context()
	const tenant = "tenant-a"
	files := &observedGCPageStore{MemoryStore: NewMemoryStore()}
	store := NewTenantStore(files, "test")
	store.s3IndexOptimizations = true
	if _, err := store.InitTenant(ctx, tenant); err != nil {
		t.Fatal(err)
	}
	prefix := store.tenantObjectPrefix(tenant) + "ingest/"
	files.observe = store.readerHeartbeatPrefix(tenant)
	pages := 0
	files.beforePage = func(p string) error {
		if p == prefix {
			pages++
		}
		return nil
	}
	// A dead-letter sweep has to pass these successful batch keys, but
	// nothing on this page can authorize a deletion or needs a reader scan.
	for i := range 1750 {
		if err := files.Put(ctx, store.ingestBatchKey(tenant, "s", "c", fmt.Sprintf("b-%04d", i)), []byte("retained")); err != nil {
			t.Fatal(err)
		}
	}
	options := GCOptions{SkipSnapshotCleanup: true, DeadLetterMaxAge: time.Hour, CheckpointCursor: prefix}
	report, err := store.RunMaintenanceGC(ctx, tenant, options)
	if err != nil || !report.Checkpoint.Completed || report.Checkpoint.VisitedObjects != 1750 || pages != 2 || files.calls != 0 {
		t.Fatalf("visited %d in %d pages and %d reader listings: %+v %v", report.Checkpoint.VisitedObjects, pages, files.calls, report.Checkpoint, err)
	}
	// A real delete must fail closed on an unreadable reader inventory
	// even if a previous invocation had none.
	putExpiredDeadLetter(t, ctx, store, tenant, "a", "expire")
	unavailable := errors.New("reader listing unavailable")
	files.beforePage = func(p string) error {
		if p == files.observe {
			return unavailable
		}
		return nil
	}
	report, err = store.RunMaintenanceGC(ctx, tenant, options)
	if !errors.Is(err, unavailable) || report.DeletedDeadLetters != 0 {
		t.Fatalf("cleanup ignored reader listing failure: %+v %v", report, err)
	}
	files.beforePage = nil
	report, err = store.RunMaintenanceGC(ctx, tenant, options)
	if err != nil || report.DeletedDeadLetters != 1 || files.calls != 1 {
		t.Fatalf("retry after failed inventory: %+v %v, listings %d", report, err, files.calls)
	}
}
func TestS3MaintenanceGCDefersLaggingIndexPrefixAndResumes(t *testing.T) {
	ctx := t.Context()
	const tenant = "tenant-a"
	files := &observedGCPageStore{MemoryStore: NewMemoryStore()}
	store := NewTenantStore(files, "test")
	store.s3IndexOptimizations = true
	if _, err := store.InitTenant(ctx, tenant); err != nil {
		t.Fatal(err)
	}
	catalog, err := json.Marshal(ReverseIndexCatalog{LayoutVersion: reverseIndexLayoutVersion, TenantID: tenant, Version: 2})
	if err != nil {
		t.Fatal(err)
	}
	if err = files.Put(ctx, store.reverseIndexCatalogKey(tenant), catalog); err != nil {
		t.Fatal(err)
	}
	files.observe = store.reverseIndexPrefix(tenant)
	for i := 0; i < gcRemotePageSize+2; i++ {
		key := store.reverseEdgeShardVersionKey(tenant, 1, "rel", fmt.Sprintf("old-%04d", i))
		if err := files.Put(ctx, key, []byte("old")); err != nil {
			t.Fatal(err)
		}
	}
	beat := func(version int64) {
		t.Helper()
		if _, err := store.PutReaderHeartbeat(ctx, tenant, ReaderHeartbeat{ReaderID: "slow", VisibleVersion: version, ManifestVersion: 2, LastSeenAt: time.Now().UTC()}); err != nil {
			t.Fatal(err)
		}
	}
	beat(1)
	putExpiredDeadLetter(t, ctx, store, tenant, "src", "failed")
	options := GCOptions{SkipSnapshotCleanup: true, CleanupIndexOrphans: true, DeadLetterMaxAge: time.Hour}
	r, err := store.RunMaintenanceGC(ctx, tenant, options)
	if err != nil || r.ReaderWatermarkVersion != 1 || r.Checkpoint.DeferredFiles == 0 || r.DeletedDeadLetters != 1 || files.calls > 1 {
		t.Fatalf("blocked sweep reader=%d deferred=%d expired=%d lists=%d err=%v", r.ReaderWatermarkVersion, r.Checkpoint.DeferredFiles, r.DeletedDeadLetters, files.calls, err)
	}
	last := store.reverseEdgeShardVersionKey(tenant, 1, "rel", fmt.Sprintf("old-%04d", gcRemotePageSize+1))
	if _, err := files.Get(ctx, last); err != nil {
		t.Fatalf("protected object missing: %v", err)
	}
	beat(2)
	for i := 0; i < 50; i++ {
		r, err = store.RunMaintenanceGC(ctx, tenant, options)
		if err != nil {
			t.Fatal(err)
		}
		if !r.Checkpoint.Paused {
			break
		}
		options.CheckpointCursor = r.Checkpoint.NextCursor
	}
	if _, err := files.Get(ctx, last); !errors.Is(err, ErrNotFound) {
		t.Fatalf("orphan still present after the reader caught up: %v", err)
	}
}
