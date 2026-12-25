package storage

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v2/internal/graph"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

func TestLoadForWriteTracingWriteCacheMutexRace(t *testing.T) {
	prev := otel.GetTracerProvider()
	tp := sdktrace.NewTracerProvider()
	otel.SetTracerProvider(tp)
	defer func() {
		otel.SetTracerProvider(prev)
		_ = tp.Shutdown(context.Background())
	}()

	ctx := context.Background()
	store := NewTenantStore(NewMemoryStore(), "test")
	defer store.StopBackground()

	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertCITypes: []graph.CIType{{Name: "host"}},
	}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Commit(ctx, "tenant-b", graph.Mutations{
		UpsertCITypes: []graph.CIType{{Name: "service"}},
	}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for range 100 {
			if _, err := store.loadForWriteLocked(ctx, "tenant-a"); err != nil {
				t.Errorf("loadForWriteLocked: %v", err)
				return
			}
		}
	}()
	go func() {
		defer wg.Done()
		for i := range 100 {
			tenant := "tenant-c"
			if i%2 == 0 {
				tenant = "tenant-b"
			}
			store.setWriteCache(tenant, loadedGraph{Manifest: Manifest{TenantID: tenant, Version: int64(i + 1)}})
			store.deleteWriteCache(tenant)
		}
	}()
	wg.Wait()
}

func TestCITypeCatalogResetCachesInvalidationAndGenerationFence(t *testing.T) {
	ctx := context.Background()
	files, err := OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	store := NewTenantStore(files, "test")
	defer store.StopBackground()

	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertCITypes: []graph.CIType{{Name: "host"}},
	}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Compact(ctx, "tenant-a"); err != nil {
		t.Fatal(err)
	}

	// Warm ciTypeCatalogCache.
	items, manifest, err := store.ListCITypesAtLeast(ctx, "tenant-a", 0)
	if err != nil || manifest.Version != 1 || len(items) != 1 || items[0].Name != "host" {
		t.Fatalf("warm ListCITypesAtLeast: manifest=%+v items=%+v err=%v", manifest, items, err)
	}

	// 1. ResetCaches must evict ciTypeCatalogCache and bump generation so an
	// in-flight load from before ResetCaches cannot resurrect stale CI types.
	staleGen := store.ciTypeCatalogGen("tenant-a")
	staleEntry, ok := store.getCachedCITypeCatalog("tenant-a")
	if !ok {
		t.Fatal("expected cached CI type catalog before ResetCaches")
	}
	store.ResetCaches()
	if _, ok := store.getCachedCITypeCatalog("tenant-a"); ok {
		t.Fatal("ResetCaches left stale entry in ciTypeCatalogCache")
	}
	store.setCachedCITypeCatalogIfGeneration("tenant-a", staleGen, staleEntry)
	if _, ok := store.getCachedCITypeCatalog("tenant-a"); ok {
		t.Fatal("stale generation write resurrected ciTypeCatalogCache after ResetCaches")
	}

	// 2. Re-warm and verify metadata replacement (e.g. restore/recreate) invalidates ciTypeCatalogCache.
	if _, _, err := store.ListCITypesAtLeast(ctx, "tenant-a", 0); err != nil {
		t.Fatal(err)
	}
	if _, ok := store.getCachedCITypeCatalog("tenant-a"); !ok {
		t.Fatal("expected cached CI type catalog after re-warm")
	}
	store.localFileChangedContext(ctx, store.tenantMetadataKey("tenant-a"))
	if _, ok := store.getCachedCITypeCatalog("tenant-a"); ok {
		t.Fatal("metadata localFileChangedContext did not clear ciTypeCatalogCache")
	}

	// 3. Refresh after StopBackground must not leak goroutines or leave loading stuck.
	store.StopBackground()
	if scheduled := store.startCITypeCatalogSnapshotRefresh(ctx, "tenant-a"); scheduled {
		t.Fatal("startCITypeCatalogSnapshotRefresh scheduled refresh on closed store")
	}
	wait, leader := store.beginCITypeCatalogLoad("tenant-a")
	if !leader {
		t.Fatal("ciTypeCatalogLoading stuck after refused StartBackground")
	}
	store.finishCITypeCatalogLoad("tenant-a", wait)
}

type blockingReadFailPutStore struct {
	ObjectStore
	key         string
	getStarted  chan struct{}
	releaseGet  chan struct{}
	listStarted chan struct{}
	releaseList chan struct{}
	putErr      error
}

func (s *blockingReadFailPutStore) GetWithMeta(ctx context.Context, key string) ([]byte, ObjectMeta, error) {
	data, meta, err := s.ObjectStore.GetWithMeta(ctx, key)
	if key == s.key && s.getStarted != nil {
		close(s.getStarted)
		<-s.releaseGet
	}
	return data, meta, err
}

func (s *blockingReadFailPutStore) List(ctx context.Context, prefix string) ([]ObjectInfo, error) {
	items, err := s.ObjectStore.List(ctx, prefix)
	if s.listStarted != nil {
		close(s.listStarted)
		<-s.releaseList
	}
	return items, err
}

func (s *blockingReadFailPutStore) PutConditional(ctx context.Context, key string, data []byte, cond PutCondition) (ObjectMeta, error) {
	if key == s.key && s.putErr != nil {
		// Simulate remote mutation succeeding before transport timeout/error.
		_, _ = s.ObjectStore.PutConditional(ctx, key, data, PutCondition{})
		return ObjectMeta{}, s.putErr
	}
	return s.ObjectStore.PutConditional(ctx, key, data, cond)
}

func TestWriterObjectCacheInvalidateMutationPreventsStaleFill(t *testing.T) {
	ctx := context.Background()
	mem := NewMemoryStore()
	const key = "tenants/tenant-a/obj.parquet"
	if err := mem.Put(ctx, key, []byte("old-value")); err != nil {
		t.Fatal(err)
	}

	blocked := &blockingReadFailPutStore{
		ObjectStore: mem,
		key:         key,
		getStarted:  make(chan struct{}),
		releaseGet:  make(chan struct{}),
		listStarted: make(chan struct{}),
		releaseList: make(chan struct{}),
		putErr:      errors.New("ambiguous transport timeout"),
	}
	cache := NewWriterObjectCache(blocked, WriterObjectCacheConfig{MaxBytes: 1 << 20, MaxKeys: 32})

	getDone := make(chan struct{})
	go func() {
		defer close(getDone)
		_, _, _ = cache.GetWithMeta(ctx, key)
	}()
	listDone := make(chan struct{})
	go func() {
		defer close(listDone)
		_, _ = cache.List(ctx, "tenants/tenant-a/")
	}()

	<-blocked.getStarted
	<-blocked.listStarted
	// Disable further blocking for subsequent verification reads.
	blocked.getStarted = nil
	blocked.listStarted = nil

	if _, err := cache.PutConditional(ctx, key, []byte("new-value"), PutCondition{}); err == nil {
		t.Fatal("expected injected put error")
	}
	close(blocked.releaseGet)
	close(blocked.releaseList)
	<-getDone
	<-listDone

	got, _, err := cache.GetWithMeta(ctx, key)
	if err != nil {
		t.Fatalf("GetWithMeta after failed PutConditional: %v", err)
	}
	if string(got) != "new-value" {
		t.Fatalf("cache served stale value %q after invalidateMutation, want %q", string(got), "new-value")
	}
	items, err := cache.List(ctx, "tenants/tenant-a/")
	if err != nil {
		t.Fatalf("List after failed PutConditional: %v", err)
	}
	if len(items) != 1 || items[0].Key != key || items[0].Size != int64(len("new-value")) {
		t.Fatalf("cache served stale list %+v after invalidateMutation", items)
	}
}

func TestPackedIngestReceiptEqualAliasNoDeadlockAndClosedExists(t *testing.T) {
	ctx := context.Background()
	files, err := OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := files.EnableLocalReceiptPacking(ctx, "test"); err != nil {
		files.Close()
		t.Fatal(err)
	}
	batchKey := "test/tenants/tenant-a/ingest/src/batches/b1.parquet"
	aliasKey := "test/tenants/tenant-a/ingest/src/idempotency/i1.parquet"
	payload := []byte("receipt-bytes")

	// Equal batchKey and aliasKey in putNewIngestReceiptPair must not self-deadlock.
	if _, ok, err := files.putNewIngestReceiptPair(ctx, batchKey, batchKey, payload); err != nil || ok {
		files.Close()
		t.Fatalf("putNewIngestReceiptPair(same, same) = ok:%v err:%v, want false, nil", ok, err)
	}

	// Equal batchKey and aliasKey in 1-item putNewIngestReceiptBatch must not self-deadlock.
	metas, ok, err := files.putNewIngestReceiptBatch(ctx, []packedIngestReceiptItem{
		{batchKey: batchKey, aliasKey: batchKey, data: payload},
	})
	if err != nil || !ok || len(metas) != 1 {
		files.Close()
		t.Fatalf("putNewIngestReceiptBatch(same alias) = metas:%+v ok:%v err:%v", metas, ok, err)
	}

	// Reversed order pair (aliasKey > batchKey passed first) must succeed with sorted lock order.
	batchKey2 := "test/tenants/tenant-a/ingest/src/batches/b2.parquet"
	if _, ok, err := files.putNewIngestReceiptPair(ctx, aliasKey, batchKey2, payload); err != nil || !ok {
		files.Close()
		t.Fatalf("putNewIngestReceiptPair(reversed) = ok:%v err:%v", ok, err)
	}

	found, err := files.existsLocalIngestReceiptKeys(ctx, []string{batchKey, aliasKey, batchKey2})
	if err != nil || !found[0] || !found[1] || !found[2] {
		files.Close()
		t.Fatalf("existsLocalIngestReceiptKeys = %v, %v", found, err)
	}

	if err := files.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := files.existsLocalIngestReceiptKeys(ctx, []string{batchKey}); !errors.Is(err, ErrFileStoreClosed) {
		t.Fatalf("existsLocalIngestReceiptKeys on closed store = %v, want ErrFileStoreClosed", err)
	}
}

func TestValidateBackupManifestRejectsMissingSHA256OrBytes(t *testing.T) {
	ctx := context.Background()
	store := NewTenantStore(NewMemoryStore(), "test")
	defer store.StopBackground()

	key := store.taskResultKey("tenant-a", "backup-1")
	if err := store.Objects.Put(ctx, key, []byte("backup-payload")); err != nil {
		t.Fatal(err)
	}
	baseManifest := TenantBackupManifest{
		Format:          backupManifestFormat,
		TenantID:        "tenant-a",
		BackupID:        "backup-1",
		BackupRecordKey: key,
		Objects: []BackupObjectRef{{
			Role:     "backup_record",
			Key:      key,
			Bytes:    int64(len("backup-payload")),
			SHA256:   "",
			Required: true,
		}},
	}
	if report := store.validateBackupManifest(ctx, baseManifest); report.Status != "error" {
		t.Fatalf("empty SHA256 accepted: %+v", report)
	}
	baseManifest.Objects[0].SHA256 = sha256Hex([]byte("backup-payload"))
	baseManifest.Objects[0].Bytes = 0
	if report := store.validateBackupManifest(ctx, baseManifest); report.Status != "error" {
		t.Fatalf("zero Bytes accepted: %+v", report)
	}
	baseManifest.Objects[0].Bytes = int64(len("backup-payload"))
	if report := store.validateBackupManifest(ctx, baseManifest); report.Status != "ok" {
		t.Fatalf("valid manifest rejected: %+v", report)
	}
}

func TestTaskResultIdentityFromKeyRejectsNonCanonical(t *testing.T) {
	store := NewTenantStore(NewMemoryStore(), "test")
	defer store.StopBackground()

	validKey := store.taskResultKey("tenant-a", "task-1")
	if tenant, taskID, ok := store.taskResultIdentityFromKey(validKey); !ok || tenant != "tenant-a" || taskID != "task-1" {
		t.Fatalf("valid key rejected: tenant=%q taskID=%q ok=%v", tenant, taskID, ok)
	}
	for _, bad := range []string{
		"test/tenants/tenant-a/tasks/results/nested/task-1.parquet",
		"test/tenants/tenant-a/tasks/results/%74ask-1.parquet",
		"test/tenants/tenant-a/tasks/results/.parquet",
	} {
		if _, _, ok := store.taskResultIdentityFromKey(bad); ok {
			t.Fatalf("non-canonical task result key accepted: %q", bad)
		}
	}
}

func TestInstallReplicationSnapshotRejectsEmptyObjectKeyAndInvalidMaxBytes(t *testing.T) {
	ctx := context.Background()
	files, err := OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()

	const existingKey = "tenants/tenant-a/keep.txt"
	if err := files.Put(ctx, existingKey, []byte("live-data")); err != nil {
		t.Fatal(err)
	}

	// Build a valid signed tar.gz snapshot containing checkpoint.json and an
	// invalid empty object key entry named "objects/".
	var raw bytes.Buffer
	gz := gzip.NewWriter(&raw)
	tw := tar.NewWriter(gz)
	cp, err := json.Marshal(ReplicationCheckpoint{Index: 1})
	if err != nil {
		t.Fatal(err)
	}
	if err := tw.WriteHeader(&tar.Header{Name: "checkpoint.json", Mode: 0600, Size: int64(len(cp))}); err != nil {
		t.Fatal(err)
	}
	if _, err := tw.Write(cp); err != nil {
		t.Fatal(err)
	}
	if err := tw.WriteHeader(&tar.Header{Name: "objects/", Mode: 0600, Size: 0}); err != nil {
		t.Fatal(err)
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(raw.Bytes())
	snapshot := append(sum[:], raw.Bytes()...)

	if err := files.InstallReplicationSnapshotValidated(ctx, 1, bytes.NewReader(snapshot), 0, "", nil); err == nil {
		t.Fatal("InstallReplicationSnapshotValidated accepted maxBytes=0")
	}
	if err := files.InstallReplicationSnapshotValidated(ctx, 1, bytes.NewReader(snapshot), -1, "", nil); err == nil {
		t.Fatal("InstallReplicationSnapshotValidated accepted negative maxBytes")
	}
	if err := files.InstallReplicationSnapshotValidated(ctx, 1, bytes.NewReader(snapshot), 1<<20, "", nil); err == nil {
		t.Fatal("InstallReplicationSnapshotValidated accepted empty objects/ key")
	}
	// Live objects must be untouched because validation failed before ApplyReplicated.
	got, err := files.Get(ctx, existingKey)
	if err != nil || string(got) != "live-data" {
		t.Fatalf("live object damaged after rejected snapshot: got=%q err=%v", string(got), err)
	}
}

func TestIndexDiskCacheClearPreventsResurrection(t *testing.T) {
	dir := t.TempDir()
	cache := newIndexDiskCache(dir, 16, 1<<20, time.Hour)
	const cacheKey = "entity_page\x00tenant-a\x001\x00k\x00h\x00s"
	const objectKey = "tenants/tenant-a/k"
	if err := cache.put(cacheKey, cachedIndexObject{data: []byte("payload"), meta: ObjectMeta{Key: objectKey, ETag: "e1", Exists: true}}); err != nil {
		t.Fatal(err)
	}

	// Simulate get() losing the race against clear() after disk read: run
	// concurrent get/put/clear under -race, and verify a final clear leaves
	// no entries in memory or on disk.
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 50 {
				_, _, _ = cache.get(cacheKey, objectKey)
				_ = cache.put(cacheKey, cachedIndexObject{data: []byte("payload"), meta: ObjectMeta{Key: objectKey, ETag: "e1", Exists: true}})
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for range 50 {
			cache.clear()
		}
	}()
	wg.Wait()

	cache.clear()
	cache.mu.Lock()
	remaining := len(cache.entries)
	cache.mu.Unlock()
	if remaining != 0 {
		t.Fatalf("indexDiskCache has %d entries after clear()", remaining)
	}
	id := indexDiskCacheID(cacheKey)
	if _, err := os.Stat(filepath.Join(dir, id)); !os.IsNotExist(err) {
		t.Fatalf("cleared cache file %q still exists on disk: %v", id, err)
	}
}

func TestReaderCacheIncrementalAdvancePreservesVerifiedLegacyMergeThrough(t *testing.T) {
	ctx := context.Background()
	mem := NewMemoryStore()
	writer := NewTenantStore(mem, "test")
	defer writer.StopBackground()
	reader := NewTenantStore(newCITypeCatalogReadStore(mem), "test")
	defer reader.StopBackground()

	if _, err := writer.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertCITypes: []graph.CIType{{Name: "host"}},
	}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	cache := NewReaderCache(reader, time.Minute)
	if _, _, err := cache.Load(ctx, "tenant-a"); err != nil {
		t.Fatal(err)
	}
	cache.mu.Lock()
	entry := cache.entries["tenant-a"]
	entry.verifiedLegacyMergeThrough = 1
	cache.entries["tenant-a"] = entry
	cache.mu.Unlock()

	if _, err := writer.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:1", Kind: "host"}},
	}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	manifest, meta, err := reader.getManifest(ctx, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	loaded, err := cache.loadStoreAtLeastFromEntry(ctx, "tenant-a", 2, manifest, meta)
	if err != nil {
		t.Fatal(err)
	}
	if loaded.verifiedLegacyMergeThrough != 1 {
		t.Fatalf("verifiedLegacyMergeThrough = %d, want 1", loaded.verifiedLegacyMergeThrough)
	}
}

func TestParseStrictPositiveVersionAndGCBufferPoolBounds(t *testing.T) {
	if _, err := parseStrictPositiveVersion("9999999999999999999999999999"); err == nil {
		t.Fatal("parseStrictPositiveVersion accepted int64 overflow")
	}
	if v, err := parseStrictPositiveVersion("42"); err != nil || v != 42 {
		t.Fatalf("parseStrictPositiveVersion(42) = %d, %v", v, err)
	}
	lease := sharedGCReceiptBuffers.acquire(-1)
	if lease.data != nil {
		t.Fatalf("acquire(-1) returned non-nil data len=%d", len(lease.data))
	}
	lease.release()
}
