package storage

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"github.com/SamuelSupe/graphdb/v3/internal/storage/codec"
	"github.com/SamuelSupe/graphdb/v3/internal/storage/parquetio"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
)

func TestLocalFileChangedInvalidatesRegistryAndPurgeCaches(t *testing.T) {
	ctx := context.Background()
	files := NewMemoryStore()
	store := NewTenantStore(files, "graphdb")
	if err := store.addTenantToRegistry(ctx, "tenant-a"); err != nil {
		t.Fatal(err)
	}
	if !store.isRegisteredTenantCached("tenant-a") {
		t.Fatal("expected tenant-a in registeredTenantCache")
	}
	store.localFileChanged("graphdb/tenants/_registry.parquet")
	if store.isRegisteredTenantCached("tenant-a") {
		t.Fatal("expected registeredTenantCache to be cleared")
	}

	store.lockMu.Lock()
	store.purgeTombstoneCache["tenant-a"] = cachedTenantPurgeTombstone{checkedAt: time.Now().UTC()}
	store.lockMu.Unlock()
	store.localFileChanged("graphdb/control/tenant-purges/tenant-a.parquet")
	store.lockMu.Lock()
	purgeLen := len(store.purgeTombstoneCache)
	store.lockMu.Unlock()
	if purgeLen != 0 {
		t.Fatalf("expected purgeTombstoneCache to be cleared, len=%d", purgeLen)
	}
}

type blockingGetStore struct {
	ObjectStore
	key     string
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (s *blockingGetStore) Get(ctx context.Context, key string) ([]byte, error) {
	if key == s.key {
		s.once.Do(func() { close(s.entered) })
		<-s.release
	}
	return s.ObjectStore.Get(ctx, key)
}

func TestWriterObjectCacheGenerationFenceAndOversizeObject(t *testing.T) {
	ctx := context.Background()
	mem := NewMemoryStore()
	if err := mem.Put(ctx, "small", []byte("hello")); err != nil {
		t.Fatal(err)
	}
	if err := mem.Put(ctx, "huge", bytes.Repeat([]byte("x"), 2048)); err != nil {
		t.Fatal(err)
	}
	if err := mem.Put(ctx, "raced", []byte("old")); err != nil {
		t.Fatal(err)
	}
	blocked := &blockingGetStore{
		ObjectStore: mem,
		key:         "raced",
		entered:     make(chan struct{}),
		release:     make(chan struct{}),
	}
	cache := NewWriterObjectCache(blocked, WriterObjectCacheConfig{MaxBytes: 512, MaxKeys: 16})

	// Warm "small", then read oversize "huge": "small" must NOT be evicted.
	if _, err := cache.Get(ctx, "small"); err != nil {
		t.Fatal(err)
	}
	if _, err := cache.Get(ctx, "huge"); err != nil {
		t.Fatal(err)
	}
	cache.mu.Lock()
	_, smallKept := cache.objects["small"]
	_, hugeCached := cache.objects["huge"]
	cache.mu.Unlock()
	if !smallKept || hugeCached {
		t.Fatalf("oversize Get corrupted cache: smallKept=%v hugeCached=%v", smallKept, hugeCached)
	}

	// Start a slow Get on "raced", concurrently Put("raced", "new"), then release Get.
	// The stale Get must NOT overwrite "new" in the cache.
	done := make(chan error, 1)
	go func() {
		_, err := cache.Get(ctx, "raced")
		done <- err
	}()
	<-blocked.entered
	if err := cache.Put(ctx, "raced", []byte("new")); err != nil {
		t.Fatal(err)
	}
	close(blocked.release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	got, err := cache.Get(ctx, "raced")
	if err != nil || string(got) != "new" {
		t.Fatalf("stale Get overwrote newer Put: got %q %v", got, err)
	}
}

func TestReaderCacheConcurrentReadHitsRaceFree(t *testing.T) {
	ctx := context.Background()
	store := NewTenantStore(NewMemoryStore(), "test")
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertCITypes:  []graph.CIType{{Name: "host"}},
		UpsertEntities: []graph.Entity{{ID: "host:1", Kind: "host"}},
	}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	cache := NewReaderCache(store, time.Minute)
	if _, _, err := cache.Load(ctx, "tenant-a"); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 100 {
				if _, _, err := cache.Load(ctx, "tenant-a"); err != nil {
					t.Errorf("cache load: %v", err)
					return
				}
			}
		}()
	}
	wg.Wait()
}

func TestDecodeParquetSnapshotRecordRejectsOutOfRangeOrdinal(t *testing.T) {
	ctx := context.Background()
	schema := codec.ParquetCommitArrowSchema()
	builder := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	defer builder.Release()
	var buf bytes.Buffer
	writerProps := parquetio.DataWriterProperties(schema)
	arrowProps := pqarrow.NewArrowWriterProperties(pqarrow.WithStoreSchema(), pqarrow.WithAllocator(memory.DefaultAllocator))
	writer, err := pqarrow.NewFileWriter(schema, &buf, writerProps, arrowProps)
	if err != nil {
		t.Fatal(err)
	}
	header := graph.Commit{
		LayoutVersion: CurrentObjectLayoutVersion,
		TenantID:      "tenant-a",
		ID:            "snapshot-record",
		Version:       1,
	}
	codec.AppendParquetCommitRow(builder, "tenant-a", "", header, "deadbeef", parquetCommitRow{
		Kind:          commitRowUpsertEntity,
		ParentOrdinal: 1_000_000,
	})
	batch := builder.NewRecordBatch()
	defer batch.Release()
	if err := writer.Write(batch); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	_, err = decodeParquetSnapshotRecord(ctx, buf.Bytes())
	if err == nil || !strings.Contains(err.Error(), "invalid parquet snapshot ordinal") {
		t.Fatalf("expected invalid parquet snapshot ordinal error, got %v", err)
	}
}

func TestWriterObjectCacheNegativeTTLZeroPreservesCachedLists(t *testing.T) {
	ctx := context.Background()
	// NegativeTTL == 0 missing-key Get must not evict cached ancestor Lists.
	mem := NewMemoryStore()
	if err := mem.Put(ctx, "tenants/t1/a", []byte("1")); err != nil {
		t.Fatal(err)
	}
	wcache := NewWriterObjectCache(mem, WriterObjectCacheConfig{MaxBytes: 1 << 20, MaxKeys: 64, NegativeTTL: 0})
	if items, err := wcache.List(ctx, "tenants/t1/"); err != nil || len(items) != 1 {
		t.Fatalf("warm list: %+v %v", items, err)
	}
	if _, err := wcache.Get(ctx, "tenants/t1/missing"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}
	wcache.mu.Lock()
	_, listStillCached := wcache.lists["tenants/t1/"]
	wcache.mu.Unlock()
	if !listStillCached {
		t.Fatal("NegativeTTL=0 missing Get evicted cached prefix list")
	}

	// Millisecond backpressure config overflow must be rejected.
	tstore := NewTenantStore(NewMemoryStore(), "test")
	overflowMS := MaxDurationMilliseconds + 1
	if _, err := tstore.PutTenantConfig(ctx, "tenant-a", TenantConfig{
		Backpressure: TenantBackpressureConfig{
			ObjectLatencyThresholdMS: &overflowMS,
		},
	}); err == nil {
		t.Fatal("expected overflow ObjectLatencyThresholdMS to fail validation")
	}
}

func TestSingleTenantWALHeadOfLineDrainsUnderTightReserve(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	store := NewTenantStore(NewMemoryStore(), "test")
	config := testIngestServiceConfig(t)
	config.FlushInterval = time.Hour
	config.FlushMaxRequests = 1
	config.WAL.MaxBytes = 8192
	config.WAL.SegmentBytes = 8192
	config.WAL.ControlReserveBytes = 512
	config.QueueMemoryBytes = 7400

	service, err := OpenIngestService(store, config)
	if err != nil {
		t.Fatal(err)
	}
	defer closeIngestService(t, service)

	var accepted []IngestAcceptance
	for i := range 6 {
		req := ingestEntityRequest("hol-"+string(rune('a'+i)), "host:"+string(rune('a'+i)))
		req.Items[0].Entity.Fields = graph.Fields{"payload": strings.Repeat("p", 800)}
		a, acceptErr := service.Accept(ctx, "tenant-a", req)
		if errors.Is(acceptErr, ErrIngestWALFull) || errors.Is(acceptErr, ErrIngestQueueFull) {
			break
		}
		if acceptErr != nil {
			t.Fatalf("accept %d: %v", i, acceptErr)
		}
		accepted = append(accepted, a)
	}
	if len(accepted) < 3 {
		t.Fatalf("expected multiple accepted requests queued, got %d", len(accepted))
	}
	if err := service.FlushTenant(ctx, "tenant-a"); err != nil {
		t.Fatalf("FlushTenant deadlocked or failed: %v", err)
	}
	for i, a := range accepted {
		res, waitErr := service.WaitCommitted(ctx, a)
		if waitErr != nil || res.Applied != 1 {
			t.Fatalf("item %d did not commit: res=%+v err=%v", i, res, waitErr)
		}
	}
}
