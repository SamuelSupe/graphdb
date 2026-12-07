package storage

import (
	"bytes"
	"context"
	"io"
	"math"
	"os"
	"path/filepath"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
	"gitlab.jiagouyun.com/guance/graphdb/internal/storage/admission"
	"gitlab.jiagouyun.com/guance/graphdb/internal/storage/codec"
	"gitlab.jiagouyun.com/guance/graphdb/internal/storage/parquetio"
)

func TestWriteReaderAtomicContextCrossStoreBatchIsolation(t *testing.T) {
	ctx := context.Background()
	storeNilRuntime := NewFileStore(t.TempDir())
	defer storeNilRuntime.Close()

	storeA, err := OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatalf("open storeA: %v", err)
	}
	defer storeA.Close()
	storeB, err := OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatalf("open storeB: %v", err)
	}
	defer storeB.Close()

	// Case 1: batch context carrying a non-exclusive FileStore (nil runtime)
	// must not panic when writing to itself or to storeB.
	nilBatchCtx := context.WithValue(ctx, fileBatchKey{}, storeNilRuntime)
	if err := storeNilRuntime.Put(nilBatchCtx, "tenants/t1/probe0.bin", []byte("payload-0")); err != nil {
		t.Fatalf("storeNilRuntime Put under own batch ctx: %v", err)
	}
	if err := storeB.Put(nilBatchCtx, "tenants/t1/probe1.bin", []byte("payload-1")); err != nil {
		t.Fatalf("storeB Put under nil-runtime batch ctx: %v", err)
	}

	// Case 2: batch context carrying storeA (initialized runtime) must NOT defer
	// storeB's directory sync into storeA's or storeB's pending directories.
	batchCtx := context.WithValue(ctx, fileBatchKey{}, storeA)
	if err := storeB.Put(batchCtx, "tenants/t1/probe2.bin", []byte("payload-2")); err != nil {
		t.Fatalf("storeB Put under storeA batch ctx: %v", err)
	}
	storeA.runtime.pendingDirectories.mu.Lock()
	pendingA := len(storeA.runtime.pendingDirectories.dirs)
	storeA.runtime.pendingDirectories.mu.Unlock()
	if pendingA != 0 {
		t.Fatalf("expected storeA pendingDirs to remain empty, got %d", pendingA)
	}
	storeB.runtime.pendingDirectories.mu.Lock()
	pendingB := len(storeB.runtime.pendingDirectories.dirs)
	storeB.runtime.pendingDirectories.mu.Unlock()
	if pendingB != 0 {
		t.Fatalf("expected storeB pendingDirs to remain empty (synced eagerly), got %d", pendingB)
	}
}

func TestIndexDiskCacheOversizedObjectDoesNotEvictWarmEntries(t *testing.T) {
	dir := t.TempDir()
	cache := newIndexDiskCache(dir, 8, 200, time.Hour)
	small := cachedIndexObject{
		data: []byte("small-payload"),
		meta: ObjectMeta{Key: "k-small", ETag: "etag-1", Exists: true},
	}
	cache.put("cache-small", small)
	if _, ok, err := cache.get("cache-small", "k-small"); err != nil || !ok {
		t.Fatalf("expected small entry to be cached, ok=%v err=%v", ok, err)
	}

	oversized := cachedIndexObject{
		data: bytes.Repeat([]byte("x"), 512),
		meta: ObjectMeta{Key: "k-huge", ETag: "etag-2", Exists: true},
	}
	cache.put("cache-huge", oversized)

	if _, ok, err := cache.get("cache-small", "k-small"); err != nil || !ok {
		t.Fatalf("oversized put evicted warm small entry: ok=%v err=%v", ok, err)
	}
	if _, ok, err := cache.get("cache-huge", "k-huge"); err != nil || ok {
		t.Fatalf("oversized entry should not be cached: ok=%v err=%v", ok, err)
	}
	if _, err := os.Stat(filepath.Join(dir, indexDiskCacheID("cache-huge"))); !os.IsNotExist(err) {
		t.Fatalf("oversized entry file should not be left on disk: err=%v", err)
	}
}

func TestCodecCITypeRowsPropagatesEncodingErrors(t *testing.T) {
	_, err := codec.CITypeRows(0, graph.CIType{
		Name: "Service",
		Fields: map[string]graph.FieldSpec{
			"bad_default": {Type: "number", Default: math.NaN()},
		},
	})
	if err == nil {
		t.Fatal("expected error when encoding CIType with NaN default")
	}
	_, err = codec.CITypeRows(0, graph.CIType{
		Name: "Service",
		Fields: map[string]graph.FieldSpec{
			"bad_enum": {Type: "number", Enum: []any{math.Inf(1)}},
		},
	})
	if err == nil {
		t.Fatal("expected error when encoding CIType with Inf enum")
	}
}

func TestGCSkipSnapshotCleanupPreservesExtraSnapshots(t *testing.T) {
	ctx := context.Background()
	store := NewTenantStore(NewMemoryStore(), "")
	tenantID := "t-keep-snaps"

	for i := 0; i < 4; i++ {
		if _, err := store.Commit(ctx, tenantID, graph.Mutations{
			UpsertEntities: []graph.Entity{{
				ID:   "svc-1",
				Kind: "Service",
				Fields: map[string]any{
					"step": float64(i),
				},
			}},
		}, CommitOptions{}); err != nil {
			t.Fatalf("commit %d: %v", i, err)
		}
		if _, err := store.Compact(ctx, tenantID); err != nil {
			t.Fatalf("compact %d: %v", i, err)
		}
	}

	beforeSnaps, err := store.Objects.List(ctx, "tenants/"+tenantID+"/snapshots/")
	if err != nil {
		t.Fatalf("list snapshots before GC: %v", err)
	}
	if len(beforeSnaps) < 4 {
		t.Fatalf("expected at least 4 snapshot objects, got %d", len(beforeSnaps))
	}

	report, err := store.RunGC(ctx, tenantID, GCOptions{SkipSnapshotCleanup: true})
	if err != nil {
		t.Fatalf("RunGC with SkipSnapshotCleanup: %v", err)
	}
	if report.DeletedSnapshots != 0 {
		t.Fatalf("expected DeletedSnapshots=0, got %d", report.DeletedSnapshots)
	}

	afterSnaps, err := store.Objects.List(ctx, "tenants/"+tenantID+"/snapshots/")
	if err != nil {
		t.Fatalf("list snapshots after GC: %v", err)
	}
	if len(afterSnaps) != len(beforeSnaps) {
		t.Fatalf("SkipSnapshotCleanup deleted snapshots: before=%d after=%d", len(beforeSnaps), len(afterSnaps))
	}
}

func TestWriterObjectCacheExistsOpenReaderAndSortedList(t *testing.T) {
	ctx := context.Background()
	inner := NewFileStore(t.TempDir())
	defer inner.Close()

	cache := NewWriterObjectCache(inner, WriterObjectCacheConfig{
		MaxBytes:    1 << 20,
		MaxKeys:     128,
		NegativeTTL: time.Minute,
	})

	if exists, err := cache.Exists(ctx, "tenants/t1/missing"); err != nil || exists {
		t.Fatalf("expected missing=false, got exists=%v err=%v", exists, err)
	}
	if err := cache.Put(ctx, "tenants/t1/b.txt", []byte("beta")); err != nil {
		t.Fatalf("put b: %v", err)
	}
	if err := cache.Put(ctx, "tenants/t1/a.txt", []byte("alpha")); err != nil {
		t.Fatalf("put a: %v", err)
	}
	if exists, err := cache.Exists(ctx, "tenants/t1/a.txt"); err != nil || !exists {
		t.Fatalf("expected a.txt to exist, exists=%v err=%v", exists, err)
	}

	reader, err := cache.OpenReader(ctx, "tenants/t1/a.txt")
	if err != nil {
		t.Fatalf("OpenReader hit: %v", err)
	}
	buf := make([]byte, 5)
	n, err := reader.ReadAt(buf, 0)
	if err != nil && err != io.EOF {
		t.Fatalf("ReadAt: %v", err)
	}
	_ = reader.Close()
	if string(buf[:n]) != "alpha" {
		t.Fatalf("unexpected ReadAt content %q", string(buf[:n]))
	}

	items1, err := cache.List(ctx, "tenants/t1/")
	if err != nil || len(items1) != 2 || items1[0].Key != "tenants/t1/a.txt" || items1[1].Key != "tenants/t1/b.txt" {
		t.Fatalf("unexpected first list: %+v err=%v", items1, err)
	}
	// Cached hit returns sorted copy; caller mutation must not corrupt cache.
	items2, err := cache.List(ctx, "tenants/t1/")
	if err != nil || len(items2) != 2 || items2[0].Key != "tenants/t1/a.txt" {
		t.Fatalf("unexpected cached list: %+v err=%v", items2, err)
	}
	items2[0].Key = "mutated"

	items3, err := cache.List(ctx, "tenants/t1/")
	if err != nil || len(items3) != 2 || items3[0].Key != "tenants/t1/a.txt" {
		t.Fatalf("cached list corrupted by caller: %+v err=%v", items3, err)
	}
	if err := cache.Delete(ctx, "tenants/t1/a.txt"); err != nil {
		t.Fatalf("delete a: %v", err)
	}
	if exists, err := cache.Exists(ctx, "tenants/t1/a.txt"); err != nil || exists {
		t.Fatalf("expected deleted a.txt negative hit, exists=%v err=%v", exists, err)
	}
	items4, err := cache.List(ctx, "tenants/t1/")
	if err != nil || len(items4) != 1 || items4[0].Key != "tenants/t1/b.txt" {
		t.Fatalf("expected list invalidated after delete: %+v err=%v", items4, err)
	}
}

func TestRound2StorageRegressions(t *testing.T) {
	ctx := context.Background()

	t.Run("LargeEntityIngestRoundTrip", func(t *testing.T) {
		store := NewTenantStore(NewMemoryStore(), "test")
		req := ingestEntityRequest("history-0", "history-0")
		req.Items[0].Entity.Fields = map[string]any{"payload": string(bytes.Repeat([]byte("x"), 1<<20))}
		_, err := store.IngestDurableBatchWithHooks(ctx, "tenant-a", []IngestBatchEntry{{
			Request:    req,
			AcceptedAt: time.Now().UTC(),
		}}, IngestBatchHooks{})
		if err != nil {
			t.Fatalf("IngestDurableBatchWithHooks failed: %v", err)
		}
	})

	t.Run("WriteCacheBytesWeightedOnLoad", func(t *testing.T) {
		store := NewTenantStore(NewMemoryStore(), "test")
		if _, err := store.Commit(ctx, "tenant-weight", graph.Mutations{
			UpsertEntities: []graph.Entity{{
				ID:     "e:1",
				Kind:   "host",
				Fields: graph.Fields{"k": "v"},
			}},
		}, CommitOptions{}); err != nil {
			t.Fatal(err)
		}
		store.ResetCaches()
		loaded, err := store.loadWithMeta(ctx, "tenant-weight")
		if err != nil {
			t.Fatal(err)
		}
		if loaded.CacheBytes < minimumWriteCacheBytes {
			t.Fatalf("expected CacheBytes >= %d, got %d", minimumWriteCacheBytes, loaded.CacheBytes)
		}
	})

	t.Run("WritePressureSupportsErrorThresholdAbove128", func(t *testing.T) {
		wp := admission.NewWritePressure(admission.BackpressureConfig{
			ObjectErrorThreshold: 200,
			ObjectErrorWindow:    time.Minute,
		})
		for range 200 {
			wp.RecordObjectOperation(time.Millisecond, context.DeadlineExceeded)
		}
		reasons := wp.Reasons("t1")
		if len(reasons) == 0 || reasons[0].Code != "object_store_errors_high" {
			t.Fatalf("expected object_store_errors_high at 200 errors, got %+v", reasons)
		}
	})

	t.Run("ParquetAcquireDecodeChecksCanceledContext", func(t *testing.T) {
		canceled, cancel := context.WithCancel(ctx)
		cancel()
		if _, err := parquetio.AcquireDecode(canceled); err == nil {
			t.Fatal("expected AcquireDecode to reject canceled context immediately")
		}
	})

	t.Run("ReaderCacheCloseUnregistersAndBlocksPublish", func(t *testing.T) {
		store := NewTenantStore(NewMemoryStore(), "test")
		rc := NewReaderCache(store, time.Second)
		if len(store.readerCaches()) != 1 {
			t.Fatalf("expected 1 registered reader cache, got %d", len(store.readerCaches()))
		}
		rc.Close()
		if len(store.readerCaches()) != 0 {
			t.Fatalf("expected reader cache unregistered on Close, got %d", len(store.readerCaches()))
		}
		if rc.publishGraph("tenant-a", loadedGraph{Graph: graph.New()}) {
			t.Fatal("expected publishGraph to return false after Close")
		}
	})

	t.Run("ResetCachesClearsIndexAndDecodedCaches", func(t *testing.T) {
		store := NewTenantStore(NewMemoryStore(), "test")
		store.ConfigureIndexObjectCache(IndexObjectCacheConfig{MaxEntries: 16, MaxBytes: 1 << 20})
		store.putCachedIndexObject("entity_page", "t1", 1, "k1", "h1", "s1", []byte("data"), ObjectMeta{Key: "k1", ETag: "e1", Exists: true})
		store.putCachedEntityPage("t1", 1, "k1", "h1", "s1", EntityPageData{TenantID: "t1", Shard: "00"}, "e1")
		store.edgeLookupCache.put("ek", map[string][]graph.Edge{"a": {{ID: "e1"}}})
		store.fieldLookupCache.put("fk", map[string][]string{"v": {"a"}})

		store.ResetCaches()

		if store.indexCache.has(indexObjectCacheKey("entity_page", "t1", 1, "k1", "h1", "s1")) {
			t.Fatal("expected indexCache cleared by ResetCaches")
		}
		if _, _, ok := store.borrowCachedEntityPage("t1", 1, "k1", "h1", "s1"); ok {
			t.Fatal("expected entityPageCache cleared by ResetCaches")
		}
		if store.edgeLookupCache.has("ek") || store.fieldLookupCache.has("fk") {
			t.Fatal("expected edge/field lookup caches cleared by ResetCaches")
		}
	})

	t.Run("IndexDiskCacheCleansOrphanTmpAndMetaFiles", func(t *testing.T) {
		dir := t.TempDir()
		tmpPath := filepath.Join(dir, "abc.parquet.tmp-123")
		orphanMeta := filepath.Join(dir, "missing.parquet.meta")
		if err := os.WriteFile(tmpPath, []byte("tmp"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(orphanMeta, []byte(`{"key":"k"}`), 0o644); err != nil {
			t.Fatal(err)
		}
		_ = newIndexDiskCache(dir, 8, 1<<20, time.Hour)
		if _, err := os.Stat(tmpPath); !os.IsNotExist(err) {
			t.Fatalf("expected orphan tmp file removed, err=%v", err)
		}
		if _, err := os.Stat(orphanMeta); !os.IsNotExist(err) {
			t.Fatalf("expected orphan meta file removed, err=%v", err)
		}
	})

	t.Run("MergeGCReportAccumulatesCoordinatorAndWriteContexts", func(t *testing.T) {
		total := GCReport{TenantID: "t1", DeletedCoordinatorManifests: 1, DeletedWriteContexts: 2}
		mergeGCReport(&total, GCReport{TenantID: "t1", DeletedCoordinatorManifests: 3, DeletedWriteContexts: 4})
		if total.DeletedCoordinatorManifests != 4 || total.DeletedWriteContexts != 6 {
			t.Fatalf("unexpected merged counts: coord=%d ctx=%d", total.DeletedCoordinatorManifests, total.DeletedWriteContexts)
		}
	})
}
