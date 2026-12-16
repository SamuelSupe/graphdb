package storage

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

// Exercise actual publication and file deletion while making any fallback to
// historical directory enumeration visible to these targeted-GC tests.
type indexCandidateTestStore struct {
	*MemoryStore
	denyList       atomic.Bool
	listCalls      atomic.Int64
	failCatalog    atomic.Bool
	failDeleteOnce atomic.Bool
	catalogKey     string
	beforeDelete   func(context.Context, string) error
	deleteBatch    func(context.Context, []string) error
}

func (s *indexCandidateTestStore) UnwrapObjectStore() ObjectStore { return s.MemoryStore }

func (s *indexCandidateTestStore) List(ctx context.Context, prefix string) ([]ObjectInfo, error) {
	if s.denyList.Load() {
		s.listCalls.Add(1)
		return nil, errors.New("targeted GC attempted a directory listing")
	}
	return s.MemoryStore.List(ctx, prefix)
}

func (s *indexCandidateTestStore) ListPage(ctx context.Context, prefix, after string, limit int) ([]ObjectInfo, string, error) {
	if s.denyList.Load() {
		s.listCalls.Add(1)
		return nil, "", errors.New("targeted GC attempted a paged directory listing")
	}
	return s.MemoryStore.ListPage(ctx, prefix, after, limit)
}

func (s *indexCandidateTestStore) PutConditional(ctx context.Context, key string, data []byte, condition PutCondition) (ObjectMeta, error) {
	if key == s.catalogKey && s.failCatalog.Load() {
		return ObjectMeta{}, ErrConflict
	}
	return s.MemoryStore.PutConditional(ctx, key, data, condition)
}

func (s *indexCandidateTestStore) DeleteBatch(ctx context.Context, keys []string) error {
	if s.deleteBatch != nil {
		return s.deleteBatch(ctx, keys)
	}
	return s.MemoryStore.DeleteBatch(ctx, keys)
}

func (s *indexCandidateTestStore) Delete(ctx context.Context, key string) error {
	return s.DeleteConditional(ctx, key, PutCondition{})
}

func (s *indexCandidateTestStore) DeleteConditional(ctx context.Context, key string, condition PutCondition) error {
	if s.failDeleteOnce.CompareAndSwap(true, false) {
		return errors.New("injected candidate deletion failure")
	}
	if s.beforeDelete != nil {
		if err := s.beforeDelete(ctx, key); err != nil {
			return err
		}
	}
	return s.MemoryStore.DeleteConditional(ctx, key, condition)
}

func indexCandidateFixture(t *testing.T) (context.Context, *TenantStore, *indexCandidateTestStore, IndexCatalog) {
	t.Helper()
	return indexCandidateFixtureWithLayout(t, false)
}

func indexCandidateFixtureWithLayout(t *testing.T, flat bool) (context.Context, *TenantStore, *indexCandidateTestStore, IndexCatalog) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	files := NewMemoryStore()
	objects := &indexCandidateTestStore{MemoryStore: files, catalogKey: "test/tenants/tenant-a/indexes/catalog.parquet"}
	store := NewTenantStore(objects, "test")
	t.Cleanup(func() { _ = store.ShutdownTasks(context.Background()) })
	store.WriteIndexFlatLayout = flat
	store.WriteEntityRecords = false
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertCITypes: []graph.CIType{{Name: "host", Fields: map[string]graph.FieldSpec{
			"last_report_at": {Type: "number", Indexed: true},
			"hostname":       {Type: "string", Indexed: true},
		}}},
		UpsertEntities: []graph.Entity{{ID: "host:heartbeat", Kind: "host", Fields: graph.Fields{
			"last_report_at": float64(1), "hostname": "unchanged-name",
		}}},
	}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	previous, err := store.RebuildIndexes(ctx, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	// A rebuild can replace a catalog generated during the initial commit.
	// Start each scenario after that unrelated publication has been collected.
	if _, err := store.RunIndexCandidateGC(ctx, "tenant-a", GCOptions{MaxDeletes: 128}); err != nil {
		t.Fatal(err)
	}
	return ctx, store, objects, previous
}

func indexCandidateHeartbeat(t *testing.T, ctx context.Context, store *TenantStore, timestamp float64) IndexCatalog {
	t.Helper()
	result, err := store.CommitWithReport(ctx, "tenant-a", graph.Mutations{
		ConditionalEntities: []graph.ConditionalEntityMutation{{
			ID: "host:heartbeat", Kind: "host", Source: "catalog",
			Condition: &graph.EntityCondition{Field: "last_report_at", Op: "lt", Value: timestamp},
			SetFields: graph.Fields{"last_report_at": timestamp},
		}},
	}, CommitOptions{})
	if err != nil || len(result.IndexWarnings) != 0 {
		t.Fatalf("heartbeat publication: result=%+v err=%v", result, err)
	}
	catalog, err := store.GetIndexCatalog(ctx, "tenant-a")
	if err != nil || catalog.Version != result.Version {
		t.Fatalf("heartbeat index did not reach published graph: catalog=%+v result=%+v err=%v", catalog, result, err)
	}
	return catalog
}

func indexCandidateReplacedKeys(t *testing.T, store *TenantStore, previous, current IndexCatalog) []string {
	t.Helper()
	keep := indexObjectKeys(store, "tenant-a", current)
	var keys []string
	fields, pages := 0, 0
	for key, target := range indexObjectTargets(store, "tenant-a", previous) {
		if _, live := keep[key]; live {
			continue
		}
		if target.Type == "parquet_secondary_index" && target.Field == "last_report_at" {
			fields++
			keys = append(keys, key)
		}
		if target.Type == "parquet_entity_page" {
			pages++
			keys = append(keys, key)
		}
	}
	if fields == 0 || pages == 0 {
		t.Fatalf("fixture did not replace both heartbeat index and entity page: fields=%d pages=%d", fields, pages)
	}
	return keys
}

// Snapshot the published keys before running GC. GC marks both hash aliases,
// but publication only creates the alias selected by the current layout.
func indexCandidatePublishedKeys(t *testing.T, ctx context.Context, store *TenantStore, catalog IndexCatalog) map[string]struct{} {
	t.Helper()
	hash, err := indexCatalogContentHash(catalog)
	if err != nil {
		t.Fatal(err)
	}
	keys := indexObjectKeys(store, catalog.TenantID, catalog)
	written := store.indexCatalogVersionHashKey(catalog.TenantID, catalog.Version, hash)
	for _, key := range store.indexCatalogVersionHashKeys(catalog.TenantID, catalog.Version, hash) {
		if _, err := store.Objects.Get(ctx, key); err != nil {
			if key == written || !errors.Is(err, ErrNotFound) {
				t.Fatalf("reading published catalog alias %q: %v", key, err)
			}
			delete(keys, key)
		}
	}
	return keys
}

func TestIndexCandidateGCHeartbeatPublicationReclaimsWithoutListing(t *testing.T) {
	for _, previousFlat := range []bool{false, true} {
		t.Run(fmt.Sprintf("previous_flat=%v", previousFlat), func(t *testing.T) {
			testIndexCandidateGCHeartbeatPublication(t, previousFlat)
		})
	}
}

func testIndexCandidateGCHeartbeatPublication(t *testing.T, previousFlat bool) {
	t.Helper()
	ctx, store, objects, previous := indexCandidateFixtureWithLayout(t, previousFlat)
	store.WriteIndexFlatLayout = !previousFlat
	current := indexCandidateHeartbeat(t, ctx, store, 2)
	liveKeys := indexCandidatePublishedKeys(t, ctx, store, current)
	keys := indexCandidateReplacedKeys(t, store, previous, current)
	for _, key := range keys {
		if _, err := objects.Get(ctx, key); err != nil {
			t.Fatalf("foreground publication deleted old object %q: %v", key, err)
		}
	}
	if tenants := store.PendingIndexGCTenants(); !reflect.DeepEqual(tenants, []string{"tenant-a"}) {
		t.Fatalf("successful publication did not enqueue tenant: %v", tenants)
	}
	objects.denyList.Store(true)
	report, err := store.RunIndexCandidateGC(ctx, "tenant-a", GCOptions{MaxDeletes: 128})
	if err != nil || report.Pending != 0 || report.Checkpoint.Deleted < len(keys) {
		t.Fatalf("targeted cleanup: report=%+v err=%v", report, err)
	}
	if objects.listCalls.Load() != 0 {
		t.Fatal("candidate cleanup enumerated historical directories")
	}
	for _, key := range keys {
		if _, err := objects.Get(ctx, key); !errors.Is(err, ErrNotFound) {
			t.Fatalf("replaced object %q survived cleanup: %v", key, err)
		}
	}
	for key := range liveKeys {
		if _, err := objects.Get(ctx, key); err != nil {
			t.Fatalf("cleanup removed live object %q: %v", key, err)
		}
	}
	lookup := &PersistedIndexLookup{Store: store, TenantID: "tenant-a", Version: current.Version, Catalog: current}
	entity, ok, err := lookup.GetEntity(ctx, "host:heartbeat", nil)
	if err != nil || !ok || entity.Fields["last_report_at"] != float64(2) {
		t.Fatalf("entity page no longer readable: entity=%+v ok=%v err=%v", entity, ok, err)
	}
	ids, ok, err := lookup.MatchFieldIndex(ctx, "host", "last_report_at", []any{float64(2)})
	if err != nil || !ok || !reflect.DeepEqual(ids, []string{"host:heartbeat"}) {
		t.Fatalf("current heartbeat index no longer readable: ids=%v ok=%v err=%v", ids, ok, err)
	}
}

func TestS3IndexCandidateGraceDoesNotPollReaderDirectory(t *testing.T) {
	ctx, store, objects, previous := indexCandidateFixture(t)
	store.s3IndexOptimizations = true
	store.GCGracePeriod = 4 * time.Second
	current := indexCandidateHeartbeat(t, ctx, store, 2)
	keys := indexCandidateReplacedKeys(t, store, previous, current)
	options := GCOptions{ReaderMaxAge: time.Minute}
	now := time.Now()
	run := func() (IndexCandidateGCReport, error) {
		return store.runIndexCandidateGC(WithMutationTime(ctx, now), "tenant-a", options, func() time.Time { return now })
	}
	checkDeferred := func() {
		t.Helper()
		objects.denyList.Store(true)
		defer objects.denyList.Store(false)
		report, err := run()
		if err != nil || report.Ready || report.Deferred < len(keys) || !report.NextRetryAt.After(now) || objects.listCalls.Load() != 0 {
			t.Fatalf("expected an idle queue until grace expires: %+v, err=%v", report, err)
		}
	}
	checkDeferred()
	now = now.Add(store.GCGracePeriod + 2*time.Second)
	// The first eligible sweep establishes the actual unreferenced time.
	// This cannot delete anything yet and needs no reader LIST.
	objects.denyList.Store(true)
	report, err := run()
	objects.denyList.Store(false)
	if err != nil || report.DeletedIndexObjects != 0 || report.Pending < len(keys) || objects.listCalls.Load() != 0 {
		t.Fatalf("first observation must retain retired keys: %+v, err=%v", report, err)
	}
	now = now.Add(3 * time.Second)
	checkDeferred()
	now = now.Add(store.GCGracePeriod)
	report, err = run()
	if err != nil || report.DeletedIndexObjects < len(keys) || report.Pending != 0 {
		t.Fatalf("eligible objects not reclaimed: %+v, err=%v", report, err)
	}
}

func TestIndexCandidateGCPinnedReaderDefersThenRetries(t *testing.T) {
	ctx, store, objects, previous := indexCandidateFixture(t)
	release, err := store.PinReadView(ctx, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	current := indexCandidateHeartbeat(t, ctx, store, 2)
	keys := indexCandidateReplacedKeys(t, store, previous, current)
	objects.denyList.Store(true)
	blocked, err := store.RunIndexCandidateGC(ctx, "tenant-a", GCOptions{MaxDeletes: 128})
	if err != nil || blocked.Pending < len(keys) || blocked.Checkpoint.Deleted != 0 || blocked.Checkpoint.DeferredReadViews == 0 {
		t.Fatalf("pinned candidates were not deferred: report=%+v err=%v", blocked, err)
	}
	for _, key := range keys {
		if _, err := objects.Get(ctx, key); err != nil {
			t.Fatalf("pinned object %q removed: %v", key, err)
		}
	}
	// A newer reader cannot perpetually extend a proven orphan's retirement.
	newRelease, err := store.PinReadView(ctx, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	defer newRelease()
	release()
	report, err := store.RunIndexCandidateGC(ctx, "tenant-a", GCOptions{MaxDeletes: 128})
	if err != nil || report.Pending != 0 || report.Checkpoint.Deleted < len(keys) {
		t.Fatalf("released candidates did not resume: report=%+v err=%v", report, err)
	}
}

func TestIndexCandidateGCRechecksReintroducedReference(t *testing.T) {
	ctx, store, objects, previous := indexCandidateFixture(t)
	current := indexCandidateHeartbeat(t, ctx, store, 2)
	indexCandidateReplacedKeys(t, store, previous, current)
	key := previous.EntityPages[0].Objects[0].Key
	catalog, meta, err := store.getIndexCatalogWithMeta(ctx, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	catalog.EntityPages = append([]EntityPageSpec(nil), previous.EntityPages...)
	if _, err := store.putIndexCatalogWithMeta(ctx, "tenant-a", catalog, meta); err != nil {
		t.Fatal(err)
	}
	objects.denyList.Store(true)
	report, err := store.RunIndexCandidateGC(ctx, "tenant-a", GCOptions{MaxDeletes: 128})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := objects.Get(ctx, key); err != nil {
		t.Fatalf("stale candidate deleted a reintroduced reference: report=%+v err=%v", report, err)
	}
	if report.Pending != 0 {
		t.Fatalf("live references should leave the candidate queue: %+v", report)
	}
}

func TestIndexCandidateGCFailedPublicationDoesNotEnqueue(t *testing.T) {
	ctx, store, objects, previous := indexCandidateFixture(t)
	liveKeys := indexCandidatePublishedKeys(t, ctx, store, previous)
	if tenants := store.PendingIndexGCTenants(); len(tenants) != 0 {
		t.Fatalf("fixture has stale candidates: %v", tenants)
	}
	objects.failCatalog.Store(true)
	result, err := store.CommitWithReport(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{
		ID: "host:heartbeat", Kind: "host", Fields: graph.Fields{"last_report_at": float64(2), "hostname": "unchanged-name"},
	}}}, CommitOptions{})
	objects.failCatalog.Store(false)
	if err == nil && len(result.IndexWarnings) == 0 {
		t.Fatalf("injected catalog failure was not observed: %+v", result)
	}
	if tenants := store.PendingIndexGCTenants(); len(tenants) != 0 {
		t.Fatalf("failed index publication queued live files: %v", tenants)
	}
	for key := range liveKeys {
		if _, err := objects.Get(ctx, key); err != nil {
			t.Fatalf("failed publication lost prior object %q: %v", key, err)
		}
	}
}

func TestIndexCandidateGCDeleteFailureRetainsRetry(t *testing.T) {
	ctx, store, objects, previous := indexCandidateFixture(t)
	current := indexCandidateHeartbeat(t, ctx, store, 2)
	keys := indexCandidateReplacedKeys(t, store, previous, current)
	objects.failDeleteOnce.Store(true)
	now := time.Now()
	clock := func() time.Time { return now }
	failed, err := store.runIndexCandidateGC(ctx, "tenant-a", GCOptions{MaxDeletes: 128}, clock)
	if err == nil || failed.Pending == 0 || failed.CandidateErrors != 1 || !failed.CandidateErrorsOnly {
		t.Fatalf("delete failure lost candidate: report=%+v err=%v", failed, err)
	}
	// Even if the execution budget yielded, all unaffected hints can drain
	// immediately without retrying the failed key before its own deadline.
	for attempts := 0; attempts < 128 && failed.Ready; attempts++ {
		failed, err = store.runIndexCandidateGC(ctx, "tenant-a", GCOptions{MaxDeletes: 128}, clock)
		if err != nil {
			t.Fatal(err)
		}
	}
	if failed.Pending != 1 || failed.NextRetryAt.IsZero() {
		t.Fatalf("failed head blocked healthy candidates: %+v", failed)
	}
	cooling, err := store.runIndexCandidateGC(ctx, "tenant-a", GCOptions{}, clock)
	if err != nil || cooling.Checkpoint.VisitedObjects != 0 || cooling.Pending != 1 {
		t.Fatalf("candidate ignored error backoff: %+v %v", cooling, err)
	}
	now = failed.NextRetryAt
	retry, err := store.runIndexCandidateGC(ctx, "tenant-a", GCOptions{MaxDeletes: 128}, clock)
	if err != nil || retry.Pending != 0 {
		t.Fatalf("delete retry failed: report=%+v err=%v", retry, err)
	}
	for _, key := range keys {
		if _, err := objects.Get(ctx, key); !errors.Is(err, ErrNotFound) {
			t.Fatalf("retry failed to remove %q: %v", key, err)
		}
	}
}

func TestIndexCandidateGCDryRunAndDeleteBudget(t *testing.T) {
	ctx, store, objects, previous := indexCandidateFixture(t)
	current := indexCandidateHeartbeat(t, ctx, store, 2)
	keys := indexCandidateReplacedKeys(t, store, previous, current)
	plan, err := store.RunIndexCandidateGC(ctx, "tenant-a", GCOptions{DryRun: true, MaxDeletes: 1})
	if err != nil || plan.Checkpoint.Planned != 1 || plan.Checkpoint.Deleted != 0 {
		t.Fatalf("dry run budget: report=%+v err=%v", plan, err)
	}
	for _, key := range keys {
		if _, err := objects.Get(ctx, key); err != nil {
			t.Fatalf("dry run removed %q: %v", key, err)
		}
	}
	deleted := 0
	for i := 0; i < 128; i++ {
		report, err := store.RunIndexCandidateGC(ctx, "tenant-a", GCOptions{MaxDeletes: 1})
		if err != nil || report.Checkpoint.Deleted > 1 {
			t.Fatalf("delete budget: report=%+v err=%v", report, err)
		}
		deleted += report.Checkpoint.Deleted
		if report.Pending == 0 {
			if deleted < len(keys) {
				t.Fatalf("dry run consumed candidates: deleted=%d want at least %d", deleted, len(keys))
			}
			return
		}
	}
	t.Fatal("bounded candidate drain did not finish")
}

func TestIndexCandidateGCDurationBudgetYieldsWithProgress(t *testing.T) {
	ctx, store, _, previous := indexCandidateFixture(t)
	current := indexCandidateHeartbeat(t, ctx, store, 2)
	indexCandidateReplacedKeys(t, store, previous, current)
	report, err := store.RunIndexCandidateGC(ctx, "tenant-a", GCOptions{MaxDeletes: 128, MaxDuration: time.Nanosecond})
	if err != nil || report.Checkpoint.VisitedObjects != 1 || report.Checkpoint.Deleted != 1 || report.Pending == 0 {
		t.Fatalf("cooperative budget did not yield after making progress: report=%+v err=%v", report, err)
	}
}

func TestIndexCandidateGCIgnoresMissingAndInvalidFiles(t *testing.T) {
	ctx, store, objects, _ := indexCandidateFixture(t)
	current := indexCandidateHeartbeat(t, ctx, store, 2)
	if _, err := store.RunIndexCandidateGC(ctx, "tenant-a", GCOptions{MaxDeletes: 128}); err != nil {
		t.Fatal(err)
	}
	var previous IndexCatalog
	previous.Version = 1
	var invalid string
	for i := 0; i < 2; i++ {
		key := store.parquetEntityPageVersionKey("tenant-a", 1, fmt.Sprintf("invalid-%d", i))
		previous.EntityPages = append(previous.EntityPages, EntityPageSpec{Shard: fmt.Sprintf("invalid-%d", i), Format: IndexFormatParquet, Objects: []IndexObject{{Key: key}}})
		if i == 0 {
			invalid = key
			if err := objects.Put(ctx, key, []byte("invalid parquet payload")); err != nil {
				t.Fatal(err)
			}
		}
	}
	store.enqueueObsoleteIndexObjects(ctx, "tenant-a", previous, current)
	report, err := store.RunIndexCandidateGC(ctx, "tenant-a", GCOptions{MaxDeletes: 128})
	if err != nil || report.Pending != 0 || report.Checkpoint.Deleted != 0 {
		t.Fatalf("missing/invalid candidate handling: report=%+v err=%v", report, err)
	}
	if _, err := objects.Get(ctx, invalid); err != nil {
		t.Fatalf("invalid payload was deleted without successful validation: %v", err)
	}
}

func TestIndexCandidateGCRootChangesBetweenValidationAndDelete(t *testing.T) {
	ctx, store, objects, previous := indexCandidateFixture(t)
	current := indexCandidateHeartbeat(t, ctx, store, 2)
	keys := indexCandidateReplacedKeys(t, store, previous, current)
	var published atomic.Bool
	var protected string
	objects.beforeDelete = func(ctx context.Context, key string) error {
		if !published.CompareAndSwap(false, true) {
			return nil
		}
		protected = key
		catalog, meta, err := store.getIndexCatalogWithMeta(ctx, "tenant-a")
		if err != nil {
			return err
		}
		catalog.EntityPages = append(append([]EntityPageSpec(nil), catalog.EntityPages...), EntityPageSpec{
			Shard: "concurrent-publication", Format: IndexFormatParquet, Objects: []IndexObject{{Key: key}},
		})
		_, err = store.putIndexCatalogWithMeta(ctx, "tenant-a", catalog, meta)
		return err
	}
	report, err := store.RunIndexCandidateGC(ctx, "tenant-a", GCOptions{MaxDeletes: 128})
	if err != nil || !published.Load() || report.Checkpoint.DeferredRootChanges == 0 || report.Checkpoint.Deleted != 0 {
		t.Fatalf("delete-time root fence was bypassed: report=%+v published=%v err=%v", report, published.Load(), err)
	}
	for _, key := range keys {
		if _, err := objects.Get(ctx, key); err != nil {
			t.Fatalf("stale root proof deleted %q: %v", key, err)
		}
	}
	objects.beforeDelete = nil
	if _, err := store.RunIndexCandidateGC(ctx, "tenant-a", GCOptions{MaxDeletes: 128}); err != nil {
		t.Fatal(err)
	}
	if _, err := objects.Get(ctx, protected); err != nil {
		t.Fatalf("fresh proof missed concurrently reintroduced object: %v", err)
	}
}

func TestIndexCandidateQueueBoundsAndPublicationGeneration(t *testing.T) {
	t.Run("dedup_and_new_publication", func(t *testing.T) {
		var queue indexGCCandidateQueue
		queue.add("tenant-a", "old-key")
		first := queue.batch("tenant-a", 1)[0]
		queue.add("tenant-a", "old-key")
		queue.finish("tenant-a", first, true)
		if pending, _ := queue.stats("tenant-a"); pending != 1 {
			t.Fatal("acknowledging an old batch lost a newer publication")
		}
		queue.finish("tenant-a", queue.batch("tenant-a", 1)[0], true)
		if queue.count != 0 || queue.bytes != 0 || len(queue.tenants) != 0 {
			t.Fatalf("queue retained drained entries: count=%d bytes=%d tenants=%d", queue.count, queue.bytes, len(queue.tenants))
		}
	})
	t.Run("per_tenant", func(t *testing.T) {
		var queue indexGCCandidateQueue
		for i := 0; i < maxIndexGCCandidatesPerTenant+7; i++ {
			queue.add("large-tenant", fmt.Sprint(i))
		}
		queue.add("small-tenant", "still-admitted")
		if pending, dropped := queue.stats("large-tenant"); pending != maxIndexGCCandidatesPerTenant || dropped != 7 {
			t.Fatalf("per-tenant bound: pending=%d dropped=%d", pending, dropped)
		}
		if pending, _ := queue.stats("small-tenant"); pending != 1 {
			t.Fatal("one tenant exhausted capacity for all other tenants")
		}
	})
	t.Run("global_count", func(t *testing.T) {
		// Isolate the count boundary: the independent byte budget can fill
		// before real entries reach the configured process-wide count limit.
		queue := indexGCCandidateQueue{count: maxIndexGCCandidates - 1}
		for i := 0; i < 10; i++ {
			queue.add("tenant-a", fmt.Sprint(i))
		}
		if queue.count != maxIndexGCCandidates || queue.dropped != 9 {
			t.Fatalf("global bound: count=%d dropped=%d", queue.count, queue.dropped)
		}
		if pending, _ := queue.stats("tenant-a"); pending != 1 {
			t.Fatalf("count limit admitted %d entries, want 1", pending)
		}
	})
	t.Run("global_bytes", func(t *testing.T) {
		// Leave a small amount of capacity to exercise the byte boundary
		// without allocating the entire configured process-wide budget.
		queue := indexGCCandidateQueue{bytes: maxIndexGCCandidateBytes - (1 << 20)}
		largeKey := strings.Repeat("x", 256<<10)
		for i := 0; i < 8; i++ {
			queue.add("tenant-a", fmt.Sprintf("%d/%s", i, largeKey))
		}
		if queue.bytes > maxIndexGCCandidateBytes || queue.dropped == 0 || queue.count == 0 {
			t.Fatalf("byte bound: bytes=%d count=%d dropped=%d", queue.bytes, queue.count, queue.dropped)
		}
	})
}

func TestIndexCandidateGCSharedPhysicalObjectsRemainReferenced(t *testing.T) {
	ctx, store, _, _ := indexCandidateFixture(t)
	key := store.parquetSecondaryIndexVersionKey("tenant-a", 1, "host", "last_report_at")
	previous := IndexCatalog{Version: 1, Indexes: []IndexSpec{{Kind: "host", Field: "last_report_at", Objects: []IndexObject{
		{Role: "shard:a", Key: key}, {Role: "shard:b", Key: key},
	}}}}
	current := IndexCatalog{Version: 2, Indexes: []IndexSpec{{Kind: "host", Field: "last_report_at", Objects: []IndexObject{{Role: "shard:b", Key: key}}}}}
	store.enqueueObsoleteIndexObjects(ctx, "tenant-a", previous, current)
	if pending, _ := store.indexGCCandidates.stats("tenant-a"); pending != 0 {
		t.Fatal("removing one logical shard retired a physical file still used by another shard")
	}
	store.enqueueObsoleteIndexObjects(ctx, "tenant-a", previous, IndexCatalog{Version: 2})
	if pending, _ := store.indexGCCandidates.stats("tenant-a"); pending != 1 {
		t.Fatalf("shared physical file was not deduplicated: pending=%d", pending)
	}
}

func TestIndexCandidateGCUnsortedPagesKeepCrossSpecReferences(t *testing.T) {
	ctx, store, _, _ := indexCandidateFixture(t)
	page := func(shard string, version int64) EntityPageSpec {
		return EntityPageSpec{Shard: shard, Format: IndexFormatParquet,
			Objects: []IndexObject{{Key: store.parquetEntityPageVersionKey("tenant-a", version, shard)}}}
	}
	// Both catalogs intentionally violate sorted shard order, and retained
	// pages move positions. Candidate discovery cannot rely on binary search
	// finding these logical specs or on old/new slice positions matching.
	previous := IndexCatalog{Version: 1, EntityPages: []EntityPageSpec{
		page("z", 1), page("a", 1), page("m", 1), page("b", 1), page("r", 1),
	}}
	current := IndexCatalog{Version: 2, EntityPages: []EntityPageSpec{
		page("m", 1), page("z", 2), page("r", 2), page("b", 2), page("a", 1),
	}}
	// A physical key may be retained outside the corresponding entity-page
	// spec. Always honor the complete catalog's references, even for legacy
	// or unexpected cross-spec sharing.
	current.Indexes = []IndexSpec{{Kind: "host", Field: "last_report_at",
		Objects: []IndexObject{{Key: previous.EntityPages[0].Objects[0].Key}}}}
	current.EdgeShards = []EdgeShard{{RelationType: "runs_on", Shard: "shared",
		Objects: []IndexObject{{Key: previous.EntityPages[3].Objects[0].Key}}}}
	store.enqueueObsoleteIndexObjects(ctx, "tenant-a", previous, current)
	candidates := store.indexGCCandidates.batch("tenant-a", 128)
	want := previous.EntityPages[4].Objects[0].Key
	if len(candidates) != 1 || candidates[0].key != want {
		t.Fatalf("unsorted catalogs lost live references or the actual replacement: candidates=%+v want=%q", candidates, want)
	}
}

func TestIndexCandidateGCQueuesObsoleteObjectsOnObjectStore(t *testing.T) {
	ctx := context.Background()
	remote := NewTenantStore(NewMemoryStore(), "test")
	defer remote.ShutdownTasks(context.Background())
	previous := IndexCatalog{Version: 1, EntityPages: []EntityPageSpec{{Objects: []IndexObject{{Key: remote.parquetEntityPageVersionKey("tenant-a", 1, "retired")}}}}}
	current := IndexCatalog{Version: 2}
	remote.enqueueObsoleteIndexObjects(ctx, "tenant-a", previous, current)
	if len(remote.PendingIndexGCTenants()) != 1 {
		t.Fatalf("expected obsolete index candidate queued on object store, got %v", remote.PendingIndexGCTenants())
	}
}

func BenchmarkIndexCandidateEnqueueLargeCatalog(b *testing.B) {
	for _, pages := range []int{1024, 16384} {
		b.Run(fmt.Sprintf("entity_pages_%d", pages), func(b *testing.B) {
			ctx := context.Background()
			store := NewTenantStore(NewMemoryStore(), "test")
			b.Cleanup(func() { _ = store.ShutdownTasks(context.Background()) })
			previous := IndexCatalog{Version: 1, TenantID: "tenant-a", EntityPages: make([]EntityPageSpec, pages)}
			for i := range previous.EntityPages {
				shard := fmt.Sprintf("page-%05d", i)
				previous.EntityPages[i] = EntityPageSpec{Shard: shard, Format: IndexFormatParquet,
					Objects: []IndexObject{{Key: store.parquetEntityPageVersionKey("tenant-a", 1, shard)}}}
			}
			previous.Indexes = []IndexSpec{{Kind: "host", Field: "last_report_at", Format: IndexFormatParquet,
				Objects: []IndexObject{{Key: store.parquetSecondaryIndexVersionKey("tenant-a", 1, "host", "last_report_at")}}}}
			current := previous
			current.Version = 2
			current.EntityPages = append([]EntityPageSpec(nil), previous.EntityPages...)
			current.EntityPages[pages/2].Objects = []IndexObject{{Key: store.parquetEntityPageVersionKey("tenant-a", 2, current.EntityPages[pages/2].Shard)}}
			current.Indexes = append([]IndexSpec(nil), previous.Indexes...)
			current.Indexes[0].Objects = []IndexObject{{Key: store.parquetSecondaryIndexVersionKey("tenant-a", 2, "host", "last_report_at")}}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				store.enqueueObsoleteIndexObjects(ctx, "tenant-a", previous, current)
				candidates := store.indexGCCandidates.batch("tenant-a", 128)
				if len(candidates) != 2 {
					b.Fatalf("one page and one field replacement queued %d candidates", len(candidates))
				}
				for _, candidate := range candidates {
					store.indexGCCandidates.finish("tenant-a", candidate, true)
				}
			}
		})
	}
}

func TestS3CandidateChecksModificationTimeFromValidatedRead(t *testing.T) {
	ctx, fixture, files, previous := indexCandidateFixture(t)
	current := indexCandidateHeartbeat(t, ctx, fixture, 2)
	key := indexCandidateReplacedKeys(t, fixture, previous, current)[0]
	data, err := files.Get(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	const grace = time.Minute
	for _, mode := range []string{"inline", "range", "cached"} {
		t.Run(mode, func(t *testing.T) {
			srv := newFakeS3Server(t, "graphdb-candidate", false)
			if err := srv.newStore(t).Put(ctx, key, data); err != nil {
				t.Fatal(err)
			}
			backend := srv.newStore(t, func(cfg *S3Config) {
				if mode == "range" {
					cfg.MaxInlineObjectBytes = 1
				} else if mode == "cached" {
					cache, err := NewImmutableBlockCache(ImmutableBlockCacheConfig{MaxMemBytes: 1 << 20})
					if err != nil {
						t.Fatal(err)
					}
					cfg.BlockCache = cache
				}
			})
			if mode == "cached" {
				if _, err := backend.Get(ctx, key); err != nil {
					t.Fatal(err)
				}
			}
			store := NewTenantStore(NewMeteredObjectStore(backend, nil, nil), "test")
			defer store.StopBackground()
			store.s3IndexOptimizations = true
			now := time.Now().UTC()
			old := now.Add(-2 * grace)
			store.gcRetirementDeadline(key, time.Time{}, old, grace, false)
			for _, expired := range []bool{false, true} {
				at := now
				if expired {
					at = now.Add(2 * grace)
				}
				srv.resetCounters()
				item := indexGCDisposition{candidate: indexGCCandidate{key: key, objectSize: int64(len(data)), retiredAt: old}}
				cp := newGCCheckpointRunner(GCOptions{remoteCandidates: true, MinObjectAge: grace})
				remove, err := store.prepareIndexCandidate(WithMutationTime(ctx, at), "tenant-a", &item, current, nil, cp)
				if err != nil || remove || item.readyToDelete != expired || (!expired && !item.notBefore.After(now)) {
					t.Fatalf("expired=%t ready=%t retry=%v remove=%t err=%v", expired, item.readyToDelete, item.notBefore, remove, err)
				}
				if mode == "cached" {
					if h := srv.headRequests.Load(); h != 1 {
						t.Fatalf("cached page lacks modification time, expected one HEAD, got %d", h)
					}
				} else if h, g := srv.headRequests.Load(), srv.rangeRequests.Load(); h != 0 || g != 1 {
					t.Fatalf("expected validation and age check to share one GET, got HEAD=%d range=%d", h, g)
				}
			}
		})
	}
}

func TestS3IndexCandidateWaveChecksReadersBeforeDeleting(t *testing.T) {
	ctx, store, objects, previous := indexCandidateFixture(t)
	store.s3IndexOptimizations = true
	current := indexCandidateHeartbeat(t, ctx, store, 2)
	keys := indexCandidateReplacedKeys(t, store, previous, current)
	if len(keys) < 2 {
		t.Fatal("need multiple candidates")
	}
	options := GCOptions{ReaderMaxAge: time.Minute}
	objects.denyList.Store(true)
	report, err := store.RunIndexCandidateGC(ctx, "tenant-a", options)
	if err == nil || report.DeletedIndexObjects != 0 || objects.listCalls.Load() != 1 || report.Pending < len(keys) {
		t.Fatalf("incomplete reader scan must fail the entire wave once: %+v, %v, calls=%d", report, err, objects.listCalls.Load())
	}
	objects.denyList.Store(false)
	if _, err := store.PutReaderHeartbeat(ctx, "tenant-a", ReaderHeartbeat{ReaderID: "reader", VisibleVersion: previous.Version, ManifestVersion: current.Version, LastSeenAt: time.Now().UTC()}); err != nil {
		t.Fatal(err)
	}
	report, err = store.RunIndexCandidateGC(ctx, "tenant-a", options)
	if err != nil || report.ReaderWatermarkVersion != previous.Version || report.DeletedIndexObjects != 0 || report.Pending < len(keys) || report.RetryAfter <= 0 {
		t.Fatalf("lagging reader lost protection: %+v %v", report, err)
	}
	for _, key := range keys {
		if _, err := objects.Get(ctx, key); err != nil {
			t.Fatalf("reader lost %s: %v", key, err)
		}
	}
}

func TestS3IndexCandidatePartialDeleteRetriesWithoutDroppingLivePages(t *testing.T) {
	ctx, store, objects, previous := indexCandidateFixture(t)
	store.s3IndexOptimizations = true
	current := indexCandidateHeartbeat(t, ctx, store, 2)
	keys := indexCandidateReplacedKeys(t, store, previous, current)
	kept := indexCandidatePublishedKeys(t, ctx, store, current)
	partial := &partialGCDeleteStore{MemoryStore: objects.MemoryStore, rejectOne: true}
	objects.deleteBatch = partial.DeleteBatch
	options := GCOptions{ReaderMaxAge: time.Minute}
	first, err := store.RunIndexCandidateGC(ctx, "tenant-a", options)
	if !errors.Is(err, ErrObjectStoreUnavailable) || first.Pending < len(keys) || first.DeletedIndexObjects != 0 || len(partial.waves) != 1 {
		t.Fatalf("partial response acknowledged or lost candidates: %+v, %v", first, err)
	}
	second, err := store.RunIndexCandidateGC(ctx, "tenant-a", options)
	if err != nil || second.Pending != 0 {
		t.Fatalf("retry: %+v, %v", second, err)
	}
	for _, key := range keys {
		if _, err := objects.Get(ctx, key); !errors.Is(err, ErrNotFound) {
			t.Fatalf("obsolete %s: %v", key, err)
		}
	}
	for key := range kept {
		if _, err := objects.Get(ctx, key); err != nil {
			t.Fatalf("lost current %s: %v", key, err)
		}
	}
}
