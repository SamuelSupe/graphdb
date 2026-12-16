package storage

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"path"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/coord"
	coordengine "github.com/SamuelSupe/graphdb/v3/internal/coord/engine"
	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

// TestProp_Round4_AdvanceGraphRejectsPostPurgeAndRestoreLineage proves that
// advanceGraphToManifest verifies snapshot/commit lineage and unconditionally
// checks ContentHash even when all commits carry MergeSemanticsV1, preventing
// silent graph corruption after purge+recreate or restore, and that
// readerGraphForWrite refuses graphs whose ContentHash mismatches the manifest.
func TestProp_Round4_AdvanceGraphRejectsPostPurgeAndRestoreLineage(t *testing.T) {
	ctx := context.Background()
	mem := NewMemoryStore()
	store := NewTenantStore(mem, "test")
	defer store.StopBackground()

	if _, err := store.CreateTenant(ctx, "tenant-a", TenantCreateOptions{}); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:old-1", Kind: "host"}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("old v1: %v", err)
	}
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:old-2", Kind: "host"}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("old v2: %v", err)
	}
	oldGraph, oldManifest, err := store.Load(ctx, "tenant-a")
	if err != nil || oldManifest.Version != 2 {
		t.Fatalf("load old v2: ver=%d err=%v", oldManifest.Version, err)
	}

	// Purge and recreate tenant-a, then commit 3 brand new versions (v1..v3).
	if _, err := store.PurgeTenant(ctx, "tenant-a", true); err != nil {
		t.Fatalf("PurgeTenant: %v", err)
	}
	if _, err := store.CreateTenant(ctx, "tenant-a", TenantCreateOptions{}); err != nil {
		t.Fatalf("recreate tenant: %v", err)
	}
	for i := 1; i <= 3; i++ {
		if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{
			UpsertEntities: []graph.Entity{{ID: fmt.Sprintf("host:new-%d", i), Kind: "host"}},
		}, CommitOptions{}); err != nil {
			t.Fatalf("new v%d: %v", i, err)
		}
	}
	newManifest, err := store.CurrentManifest(ctx, "tenant-a")
	if err != nil || newManifest.Version != 3 {
		t.Fatalf("new manifest: ver=%d err=%v", newManifest.Version, err)
	}

	// Incremental advance from pre-purge v2 to post-recreate v3 MUST return available=false!
	if _, available, err := store.advanceGraphToManifest(ctx, "tenant-a", oldGraph, oldManifest, newManifest); err != nil || available {
		t.Fatalf("advanceGraphToManifest across purge+recreate: available=%v err=%v, want available=false err=nil", available, err)
	}

	// Verify readerGraphForWrite also rejects a ReaderCache entry whose graph
	// content hash does not match the manifest's DataHash.
	cache := NewReaderCache(store, time.Minute)
	defer cache.Close()
	tamperedGraph := oldGraph.Clone()
	tamperedGraph.Version = newManifest.Version
	_, meta, err := store.readManifest(ctx, "tenant-a", true)
	if err != nil {
		t.Fatalf("readManifest: %v", err)
	}
	cache.mu.Lock()
	cache.entries["tenant-a"] = cacheEntry{
		graph:    tamperedGraph,
		manifest: newManifest,
		meta:     meta,
	}
	cache.mu.Unlock()
	if _, ok := store.readerGraphForWrite("tenant-a", newManifest, meta); ok {
		t.Fatal("readerGraphForWrite adopted a graph whose ContentHash mismatched manifest.DataHash!")
	}
}

// TestProp_Round4_ModeAllWatchInvalidatesWriterObjectCacheAndNegativeCache proves
// that in default 3.0 mode=all (CoordinatedObjectStore wrapped in WriterObjectCache
// with 5m NegativeTTL), a remote writer's mutation immediately invalidates both
// stale positive entries and negative-cache tombstones via coordinator Watch.
func TestProp_Round4_ModeAllWatchInvalidatesWriterObjectCacheAndNegativeCache(t *testing.T) {
	ctx := context.Background()
	blobs := NewMemoryStore()
	eng, err := coordengine.Open(coordengine.Config{Storage: coordengine.StorageMemory})
	if err != nil {
		t.Fatalf("open coord engine: %v", err)
	}
	defer func() { _ = eng.Close() }()

	csA, err := NewCoordinatedObjectStore(CoordinatedStoreConfig{
		Blobs: blobs, Coord: eng, Prefix: "prod", SyncArchive: true,
	})
	if err != nil {
		t.Fatalf("csA: %v", err)
	}
	writerA := NewTenantStoreWithOptions(csA, "prod", TenantStoreOptions{
		InstanceID: "node-a", LeaseTTL: 30 * time.Second,
	})
	defer writerA.StopBackground()

	csB, err := NewCoordinatedObjectStore(CoordinatedStoreConfig{
		Blobs: blobs, Coord: eng, Prefix: "prod", SyncArchive: true,
	})
	if err != nil {
		t.Fatalf("csB: %v", err)
	}
	cachedB := NewWriterObjectCache(csB, WriterObjectCacheConfig{
		MaxKeys:     1024,
		MaxBytes:    8 << 20,
		NegativeTTL: 5 * time.Minute,
	})
	nodeB := NewTenantStoreWithOptions(cachedB, "prod", TenantStoreOptions{
		InstanceID: "node-b", LeaseTTL: 30 * time.Second,
	})
	defer nodeB.StopBackground()
	cacheB := NewReaderCache(nodeB, 10*time.Minute)
	cacheB.Start(ctx)
	defer cacheB.Close()
	time.Sleep(40 * time.Millisecond)

	// Poison nodeB's WriterObjectCache with a 5-minute negative cache entry for tenant-x!
	if _, _, err := nodeB.GetTenantConfig(ctx, "tenant-x"); err != nil {
		t.Fatalf("cold GetTenantConfig: %v", err)
	}
	if _, err := nodeB.CurrentManifest(ctx, "tenant-x"); err != nil {
		t.Fatalf("cold CurrentManifest: %v", err)
	}

	// Node A creates tenant-x, commits v1, and updates TenantConfig.
	if _, err := writerA.CreateTenant(ctx, "tenant-x", TenantCreateOptions{}); err != nil {
		t.Fatalf("writerA CreateTenant: %v", err)
	}
	if _, err := writerA.Commit(ctx, "tenant-x", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:1", Kind: "host"}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("writerA Commit v1: %v", err)
	}
	keepSnaps := 7
	if _, err := writerA.PutTenantConfig(ctx, "tenant-x", TenantConfig{
		Maintenance: TenantMaintenanceConfig{KeepSnapshots: &keepSnaps},
	}); err != nil {
		t.Fatalf("writerA PutTenantConfig: %v", err)
	}

	// Wait for Watch push on nodeB to invalidate negative & positive caches
	// (both manifest.parquet and config.parquet events).
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		g, m, err := cacheB.Load(ctx, "tenant-x")
		cfg, configured, cfgErr := nodeB.GetTenantConfig(ctx, "tenant-x")
		if err == nil && m.Version == 1 && g.Entities.Len() == 1 &&
			cfgErr == nil && configured && cfg.Maintenance.KeepSnapshots != nil && *cfg.Maintenance.KeepSnapshots == 7 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	g, m, err := cacheB.Load(ctx, "tenant-x")
	if err != nil || m.Version != 1 || g.Entities.Len() != 1 {
		t.Fatalf("nodeB failed to observe v1 through WriterObjectCache negative cache: ver=%d entities=%d err=%v", m.Version, g.Entities.Len(), err)
	}
	cfg, configured, err := nodeB.GetTenantConfig(ctx, "tenant-x")
	if err != nil || !configured || cfg.Maintenance.KeepSnapshots == nil || *cfg.Maintenance.KeepSnapshots != 7 {
		t.Fatalf("nodeB stale TenantConfig after Watch: configured=%v cfg=%+v err=%v", configured, cfg, err)
	}

	// Commit v2 on node A and confirm nodeB sees v2 immediately (not stale positive cache!).
	if _, err := writerA.Commit(ctx, "tenant-x", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:2", Kind: "host"}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("writerA Commit v2: %v", err)
	}
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		g2, m2, err := cacheB.Load(ctx, "tenant-x")
		if err == nil && m2.Version == 2 && g2.Entities.Len() == 2 {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	g2, m2, err := cacheB.Load(ctx, "tenant-x")
	t.Fatalf("nodeB stuck on stale positive cache after remote commit v2: ver=%d entities=%d err=%v", m2.Version, g2.Entities.Len(), err)
}

type failOnceManifestPutStore struct {
	ObjectStore
	manifestKey string
	armed       atomic.Bool
}

func (s *failOnceManifestPutStore) PutConditional(ctx context.Context, key string, data []byte, condition PutCondition) (ObjectMeta, error) {
	if key == s.manifestKey && s.armed.Swap(false) {
		return ObjectMeta{}, ErrObjectStoreUnavailable
	}
	return s.ObjectStore.PutConditional(ctx, key, data, condition)
}

// TestProp_Round4_S3AcquireWriterLeaseRecoversAfterPublishFenceFailure proves
// that if publishWriterFence fails transiently after putLease succeeded in S3
// mode, the next acquireWriterLease does NOT skip publishWriterFence and brick
// the tenant permanently with ErrLeaseHeld.
func TestProp_Round4_S3AcquireWriterLeaseRecoversAfterPublishFenceFailure(t *testing.T) {
	synctest.Test(t, testS3AcquireWriterLeaseRecoversAfterPublishFenceFailure)
}

func testS3AcquireWriterLeaseRecoversAfterPublishFenceFailure(t *testing.T) {
	ctx := context.Background()
	mem := NewMemoryStore()
	writerA := NewTenantStoreWithOptions(mem, "test", TenantStoreOptions{
		InstanceID: "writer-a", LeaseTTL: 50 * time.Millisecond,
	})
	defer writerA.StopBackground()
	if _, err := writerA.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:1", Kind: "host"}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("writerA Commit: %v", err)
	}
	time.Sleep(70 * time.Millisecond) // expire writerA lease

	failStore := &failOnceManifestPutStore{
		ObjectStore: mem,
		manifestKey: writerA.manifestKey("tenant-a"),
	}
	failStore.armed.Store(true)
	writerB := NewTenantStoreWithOptions(failStore, "test", TenantStoreOptions{
		InstanceID: "writer-b", LeaseTTL: 5 * time.Second,
	})
	defer writerB.StopBackground()

	// Attempt 1: putLease succeeds, publishWriterFence fails transiently.
	if err := writerB.acquireWriterLease(ctx, "tenant-a"); err == nil {
		t.Fatal("expected first acquireWriterLease to fail during publishWriterFence")
	}

	// Attempt 2: writerB MUST detect !hadPrev and still run publishWriterFence so Commit succeeds!
	if _, err := writerB.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:2", Kind: "host"}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("writerB Commit after transient publishWriterFence failure was bricked: %v", err)
	}
}

// TestProp_Round4_DirectCommitIdempotencySurvivesWriterFailover verifies that
// normal stateless writer lease failover (WriterFenceEpoch 1 -> 2) does NOT
// cause putTenantGenerationConditional / completeDirectCommit to falsely return
// ErrTenantDeleted and roll back valid writes, while real purge+recreate still fences.
func TestProp_Round4_DirectCommitIdempotencySurvivesWriterFailover(t *testing.T) {
	synctest.Test(t, testDirectCommitIdempotencySurvivesWriterFailover)
}

func testDirectCommitIdempotencySurvivesWriterFailover(t *testing.T) {
	ctx := context.Background()
	mem := NewMemoryStore()
	writerA := NewTenantStoreWithOptions(mem, "test", TenantStoreOptions{
		InstanceID: "writer-a", LeaseTTL: 40 * time.Millisecond,
	})
	defer writerA.StopBackground()
	writerB := NewTenantStoreWithOptions(mem, "test", TenantStoreOptions{
		InstanceID: "writer-b", LeaseTTL: 5 * time.Second,
	})
	defer writerB.StopBackground()

	if _, err := writerA.CreateTenant(ctx, "tenant-a", TenantCreateOptions{}); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	gen, err := writerA.currentTenantGeneration(ctx, "tenant-a")
	if err != nil {
		t.Fatalf("currentTenantGeneration: %v", err)
	}

	// Expire writerA's lease and let writerB take over (WriterFenceEpoch advances 1 -> 2).
	time.Sleep(60 * time.Millisecond)
	if _, err := writerB.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:b", Kind: "host"}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("writerB failover commit: %v", err)
	}

	// Same tenant (not purged/recreated): generation MUST still be current!
	if err := writerA.tenantGenerationStillCurrent(ctx, "tenant-a", gen); err != nil {
		t.Fatalf("tenantGenerationStillCurrent falsely returned %v on normal writer failover!", err)
	}

	// Real purge + recreate MUST invalidate the captured generation with ErrTenantDeleted!
	if _, err := writerB.PurgeTenant(ctx, "tenant-a", true); err != nil {
		t.Fatalf("PurgeTenant: %v", err)
	}
	if _, err := writerB.CreateTenant(ctx, "tenant-a", TenantCreateOptions{}); err != nil {
		t.Fatalf("recreate tenant: %v", err)
	}
	if err := writerA.tenantGenerationStillCurrent(ctx, "tenant-a", gen); !errors.Is(err, ErrTenantDeleted) {
		t.Fatalf("tenantGenerationStillCurrent after purge+recreate = %v, want ErrTenantDeleted", err)
	}
}

type r4BlockingGetStore struct {
	ObjectStore
	targetKey string
	getEnter  chan struct{}
	getResume chan struct{}
	failPut   atomic.Bool
}

func (s *r4BlockingGetStore) GetWithMeta(ctx context.Context, key string) ([]byte, ObjectMeta, error) {
	if key == s.targetKey && s.getEnter != nil {
		ch := s.getEnter
		s.getEnter = nil
		close(ch)
		<-s.getResume
	}
	return s.ObjectStore.GetWithMeta(ctx, key)
}

func (s *r4BlockingGetStore) PutConditional(ctx context.Context, key string, data []byte, cond PutCondition) (ObjectMeta, error) {
	if key == s.targetKey && s.failPut.Load() {
		// Simulate server committed the mutation but transport timed out returning error.
		_, _ = s.ObjectStore.PutConditional(ctx, key, data, cond)
		return ObjectMeta{}, ErrObjectStoreUnavailable
	}
	return s.ObjectStore.PutConditional(ctx, key, data, cond)
}

// TestProp_Round4_WriterObjectCacheInvalidateMutationBlocksStaleFill proves that
// failed PutConditional calls advance the generation slot via invalidateKey so a
// concurrent in-flight GetWithMeta cannot write pre-mutation stale bytes back into cache.
func TestProp_Round4_WriterObjectCacheInvalidateMutationBlocksStaleFill(t *testing.T) {
	ctx := context.Background()
	mem := NewMemoryStore()
	if err := mem.Put(ctx, "k/obj", []byte("old-v1")); err != nil {
		t.Fatalf("seed: %v", err)
	}
	enter := make(chan struct{})
	resume := make(chan struct{})
	wrap := &r4BlockingGetStore{ObjectStore: mem, targetKey: "k/obj", getEnter: enter, getResume: resume}
	wrap.failPut.Store(true)
	cache := NewWriterObjectCache(wrap, WriterObjectCacheConfig{MaxKeys: 64, MaxBytes: 1 << 20})

	// Start concurrent GetWithMeta that captures generation 0 before PutConditional fails.
	getDone := make(chan []byte, 1)
	go func() {
		// Read old value inside blockingGetStore BEFORE PutConditional mutates underlying store.
		raw, _, _ := cache.GetWithMeta(ctx, "k/obj")
		getDone <- raw
	}()
	<-enter
	// Now mutate via PutConditional which writes "new-v2" to mem and returns transport error.
	if _, err := cache.PutConditional(ctx, "k/obj", []byte("new-v2"), PutCondition{}); !errors.Is(err, ErrObjectStoreUnavailable) {
		t.Fatalf("expected transport error, got %v", err)
	}
	// Let the slow Get finish; even if it read old bytes, generation mismatch MUST prevent caching stale bytes!
	close(resume)
	<-getDone

	got, _, err := cache.GetWithMeta(ctx, "k/obj")
	if err != nil || string(got) != "new-v2" {
		t.Fatalf("post-failed-mutation GetWithMeta = %q (err=%v), want new-v2", string(got), err)
	}
}

type delayedWALPutStore struct {
	ObjectStore
	entered chan struct{}
	release chan struct{}
	armed   atomic.Bool
}

func (s *delayedWALPutStore) PutConditional(ctx context.Context, key string, data []byte, cond PutCondition) (ObjectMeta, error) {
	if strings.Contains(key, "/segments/") && s.armed.Swap(false) {
		close(s.entered)
		<-s.release
	}
	return s.ObjectStore.PutConditional(ctx, key, data, cond)
}

// TestProp_Round4_CanceledIngestAcceptNeverDeadlocksScheduler proves that a
// client canceling IngestService.Accept mid-WAL-PUT does not burn an
// acceptedSequence gap that permanently deadlocks ingest_scheduler, FlushTenant, and Close.
func TestProp_Round4_CanceledIngestAcceptNeverDeadlocksScheduler(t *testing.T) {
	mem := NewMemoryStore()
	delayed := &delayedWALPutStore{
		ObjectStore: mem,
		entered:     make(chan struct{}),
		release:     make(chan struct{}),
	}
	store := NewTenantStore(mem, "prod")
	defer store.StopBackground()
	if _, err := store.CreateTenant(context.Background(), "tenant-a", TenantCreateOptions{}); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}

	cfg := DefaultIngestServiceConfig("writer-cancel-test")
	cfg.OwnerID = "writer-cancel-test"
	cfg.WAL.Objects = delayed
	cfg.WAL.Prefix = "prod"
	cfg.WAL.OwnerID = "writer-cancel-test"
	cfg.WAL.FsyncInterval = time.Millisecond
	cfg.FlushInterval = 10 * time.Millisecond
	svc, err := OpenIngestService(store, cfg)
	if err != nil {
		t.Fatalf("OpenIngestService: %v", err)
	}

	delayed.armed.Store(true)
	cancelCtx, cancel := context.WithCancel(context.Background())
	acceptErrCh := make(chan error, 1)
	go func() {
		_, err := svc.Accept(cancelCtx, "tenant-a", IngestRequest{
			Source: "s1", CollectorID: "c1", BatchID: "b-canceled",
			Items: []IngestItem{{ExternalID: "e1", Entity: &graph.Entity{ID: "host:canceled", Kind: "host"}}},
		})
		acceptErrCh <- err
	}()

	<-delayed.entered
	// Cancel caller context while segment PUT is in flight!
	cancel()
	if err := <-acceptErrCh; !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled Accept err = %v, want context.Canceled", err)
	}
	// Let the in-flight segment PUT succeed durably in the background.
	close(delayed.release)

	// Submit a second healthy batch and verify FlushTenant + Close DO NOT DEADLOCK!
	ctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	if _, err := svc.Accept(ctx, "tenant-a", IngestRequest{
		Source: "s1", CollectorID: "c1", BatchID: "b-healthy",
		Items: []IngestItem{{ExternalID: "e2", Entity: &graph.Entity{ID: "host:healthy", Kind: "host"}}},
	}); err != nil {
		t.Fatalf("Accept healthy batch: %v", err)
	}
	if err := svc.FlushTenant(ctx, "tenant-a"); err != nil {
		t.Fatalf("FlushTenant deadlocked or failed: %v", err)
	}
	if err := svc.Close(ctx); err != nil {
		t.Fatalf("Close deadlocked or failed: %v", err)
	}
	g, _, err := store.Load(ctx, "tenant-a")
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if _, ok := g.GetEntity("host:healthy"); !ok {
		t.Fatal("healthy batch was not flushed after canceled Accept!")
	}
}

// TestProp_Round4_IngestWALConcurrentRenewLeaseRaceFree hammers concurrent
// IngestWAL.renewLease calls in direct ObjectStore mode under -race to verify
// renewMu serialization prevents self-inflicted ErrConflict fatal poisoning.
func TestProp_Round4_IngestWALConcurrentRenewLeaseRaceFree(t *testing.T) {
	mem := NewMemoryStore()
	cfg := DefaultIngestWALConfig("renew-race")
	cfg.Objects = mem
	cfg.Prefix = "prod"
	cfg.OwnerID = "writer-renew"
	cfg.LeaseTTL = 5 * time.Second
	wal, err := openIngestWAL(cfg, nil, nil)
	if err != nil {
		t.Fatalf("openIngestWAL: %v", err)
	}
	defer func() { _ = wal.Close() }()

	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 10 {
				if !wal.renewLease() {
					return
				}
			}
		}()
	}
	wg.Wait()
	if fatal := wal.currentError(); fatal != nil {
		t.Fatalf("concurrent renewLease poisoned WAL fatalErr: %v", fatal)
	}
}

// TestProp_Round4_IngestWALCheckpointWatermarkPreventsResurrection proves that
// checkpoint.wal records the folded writtenLSN watermark so surviving segments
// after a crash mid-prune cannot resurrect already-finalized batches.
func TestProp_Round4_IngestWALCheckpointWatermarkPreventsResurrection(t *testing.T) {
	mem := NewMemoryStore()
	cfg := DefaultIngestWALConfig("ckpt-watermark")
	cfg.Objects = mem
	cfg.Prefix = "prod"
	cfg.OwnerID = "writer-wm"
	cfg.FsyncInterval = time.Millisecond

	wal, err := openIngestWAL(cfg, nil, nil)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	ctx := context.Background()
	envLive, _ := json.Marshal(walIngestEnvelope{RecordID: "rec-live", TenantID: "tenant-a", State: IngestStateAccepted})
	envDone, _ := json.Marshal(walIngestEnvelope{RecordID: "rec-done", TenantID: "tenant-a", State: IngestStateAccepted})
	envFin, _ := json.Marshal(walPendingStateEnvelope{RecordID: "rec-done", State: IngestStateCommitted})

	if _, err := wal.append(ctx, IngestWALAccepted, envLive, []string{"rec-live"}); err != nil {
		t.Fatalf("append live: %v", err)
	}
	resDone, err := wal.append(ctx, IngestWALAccepted, envDone, []string{"rec-done"})
	if err != nil {
		t.Fatalf("append done: %v", err)
	}
	if _, err := wal.append(ctx, IngestWALFinalized, envFin, []string{"rec-done"}); err != nil {
		t.Fatalf("append fin: %v", err)
	}
	// Snapshot the segment containing rec-done ACCEPTED before checkpointing.
	segPrefix := path.Join(cfg.streamPrefix(), "segments") + "/"
	preSegs, _ := mem.List(ctx, segPrefix)
	var savedSegKey string
	var savedSegBytes []byte
	for _, info := range preSegs {
		raw, _ := mem.Get(ctx, info.Key)
		if bytes.Contains(raw, []byte("rec-done")) && bytes.Contains(raw, []byte(IngestStateAccepted)) {
			savedSegKey, savedSegBytes = info.Key, raw
			break
		}
	}
	if savedSegKey == "" || resDone.LSN == 0 {
		t.Fatalf("failed to capture pre-checkpoint segment for rec-done")
	}

	// Run checkpoint+prune (writes checkpoint.wal with watermark LSN >= finalized LSN).
	if err := wal.prune(ctx, 0, true); err != nil {
		t.Fatalf("wal checkpoint prune: %v", err)
	}
	_ = wal.Close()

	// Simulate crash mid-prune: put back ONLY the pre-checkpoint segment containing
	// rec-done ACCEPTED (while its FINALIZED segment was deleted!).
	if err := mem.Put(ctx, savedSegKey, savedSegBytes); err != nil {
		t.Fatalf("reinsert stale segment: %v", err)
	}

	// Reopen WAL: watermark frame in checkpoint.wal MUST skip rec-done so ONLY rec-live recovers!
	rec := ingestRecovery{live: make(ingestWALLiveRecords)}
	wal2, err := openIngestWAL(cfg, rec.apply, rec.live)
	if err != nil {
		t.Fatalf("reopen WAL: %v", err)
	}
	defer func() { _ = wal2.Close() }()
	if err := rec.validate(); err != nil {
		t.Fatalf("validate: %v", err)
	}
	if _, resurrected := rec.pending["rec-done"]; resurrected {
		t.Fatal("finalized batch rec-done was RESURRECTED from pre-checkpoint segment!")
	}
	if _, alive := rec.pending["rec-live"]; !alive {
		t.Fatal("live batch rec-live was lost during checkpoint recovery!")
	}
}

// TestProp_Round4_OrphanRecoveryPreservesLeaseEpochAndHandlesDeletedTenant
// verifies that RecoverOrphanWriterWALs:
//  1. Isolates terminal errors on a purged/deleted tenant so healthy tenants
//     in the same orphan WAL stream still recover completely.
//  2. Preserves lease.json FenceEpoch monotonically instead of deleting it.
func TestProp_Round4_OrphanRecoveryPreservesLeaseEpochAndHandlesDeletedTenant(t *testing.T) {
	ctx := context.Background()
	mem := NewMemoryStore()
	storeA := NewTenantStoreWithOptions(mem, "prod", TenantStoreOptions{
		InstanceID: "writer-a", LeaseTTL: 80 * time.Millisecond,
	})
	defer storeA.StopBackground()
	for _, tid := range []string{"tenant-dead", "tenant-ok"} {
		if _, err := storeA.CreateTenant(ctx, tid, TenantCreateOptions{}); err != nil {
			t.Fatalf("CreateTenant %s: %v", tid, err)
		}
	}

	cfgA := DefaultIngestServiceConfig("orphan-stream-a")
	cfgA.OwnerID = "writer-a"
	cfgA.WAL.Objects = mem
	cfgA.WAL.Prefix = "prod"
	cfgA.WAL.OwnerID = "writer-a"
	cfgA.WAL.LeaseTTL = 80 * time.Millisecond
	cfgA.WAL.FsyncInterval = time.Millisecond
	cfgA.FlushInterval = time.Hour // keep in WAL without flushing
	svcA, err := OpenIngestService(storeA, cfgA)
	if err != nil {
		t.Fatalf("OpenIngestService A: %v", err)
	}
	if _, err := svcA.Accept(ctx, "tenant-dead", IngestRequest{
		Source: "s1", CollectorID: "c1", BatchID: "b-dead",
		Items: []IngestItem{{ExternalID: "d1", Entity: &graph.Entity{ID: "host:dead", Kind: "host"}}},
	}); err != nil {
		t.Fatalf("Accept dead: %v", err)
	}
	if _, err := svcA.Accept(ctx, "tenant-ok", IngestRequest{
		Source: "s1", CollectorID: "c1", BatchID: "b-ok",
		Items: []IngestItem{{ExternalID: "ok1", Entity: &graph.Entity{ID: "host:ok", Kind: "host"}}},
	}); err != nil {
		t.Fatalf("Accept ok: %v", err)
	}
	// Simulate crash of writer A without flushing (stop WAL lease renewal loop without retiring lease).
	close(svcA.wal.leaseClose)
	svcA.wal.leaseWG.Wait()
	svcA.cancel()
	time.Sleep(120 * time.Millisecond)

	// Purge tenant-dead before orphan recovery runs!
	storeB := NewTenantStoreWithOptions(mem, "prod", TenantStoreOptions{
		InstanceID: "writer-b", LeaseTTL: 5 * time.Second,
	})
	defer storeB.StopBackground()
	if _, err := storeB.PurgeTenant(ctx, "tenant-dead", true); err != nil {
		t.Fatalf("PurgeTenant tenant-dead: %v", err)
	}

	cfgB := DefaultIngestServiceConfig("writer-b")
	cfgB.OwnerID = "writer-b"
	cfgB.WAL.Objects = mem
	cfgB.WAL.Prefix = "prod"
	cfgB.WAL.OwnerID = "writer-b"
	cfgB.WAL.LeaseTTL = 5 * time.Second
	svcB, err := OpenIngestService(storeB, cfgB)
	if err != nil {
		t.Fatalf("OpenIngestService B: %v", err)
	}
	defer func() { _ = svcB.Close(ctx) }()

	replayed, err := svcB.RecoverOrphanWriterWALs(ctx)
	if err != nil || replayed != 2 {
		t.Fatalf("RecoverOrphanWriterWALs = %d, err=%v (want 2 processed incl. isolated dead tenant)", replayed, err)
	}
	gOK, _, err := storeB.Load(ctx, "tenant-ok")
	if err != nil {
		t.Fatalf("Load tenant-ok: %v", err)
	}
	if _, ok := gOK.GetEntity("host:ok"); !ok {
		t.Fatal("healthy tenant-ok was starved by deleted tenant-dead in orphan WAL!")
	}
	// Verify tenant-dead prefix stayed clean so CreateTenant succeeds cleanly!
	if _, err := storeB.CreateTenant(ctx, "tenant-dead", TenantCreateOptions{}); err != nil {
		t.Fatalf("recreate tenant-dead after orphan recovery failed (polluted prefix!): %v", err)
	}
	// Verify lease.json stayed retired in-place preserving FenceEpoch >= 2!
	leaseKey := path.Join(cfgA.WAL.streamPrefix(), ingestWALLeaseObject)
	rawLease, err := mem.Get(ctx, leaseKey)
	if err != nil {
		t.Fatalf("lease.json was deleted instead of retired in-place: %v", err)
	}
	var retired objectWALStreamLease
	if err := json.Unmarshal(rawLease, &retired); err != nil || retired.Token != "" || retired.FenceEpoch < 2 {
		t.Fatalf("retired lease = %+v (err=%v), want Token=\"\" FenceEpoch>=2", retired, err)
	}
}

// TestProp_Round4_DRRebuildTombstoneAdvancesRevisionAndClearsEmptyRegistry proves:
//  1. Delete tombstones advance RebuiltRevision so pre-DR tombstones cannot
//     erase post-DR recreated keys on a subsequent DR rebuild.
//  2. Released leases and deleted tenants still receive +1000 epoch bump.
//  3. Stale tenants/_registry.parquet is removed when all tenants were deleted.
func TestProp_Round4_DRRebuildTombstoneAdvancesRevisionAndClearsEmptyRegistry(t *testing.T) {
	ctx := context.Background()
	blobs := NewMemoryStore()
	eng, err := coordengine.Open(coordengine.Config{Storage: coordengine.StorageMemory})
	if err != nil {
		t.Fatalf("open coord engine: %v", err)
	}
	defer func() { _ = eng.Close() }()

	cs, err := NewCoordinatedObjectStore(CoordinatedStoreConfig{
		Blobs: blobs, Coord: eng, Prefix: "dr4", SyncArchive: true,
	})
	if err != nil {
		t.Fatalf("cs: %v", err)
	}
	store := NewTenantStoreWithOptions(cs, "dr4", TenantStoreOptions{
		InstanceID: "w1", LeaseTTL: 30 * time.Second,
	})
	defer store.StopBackground()

	if _, err := store.CreateTenant(ctx, "t1", TenantCreateOptions{}); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	if _, err := store.Commit(ctx, "t1", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:1", Kind: "host"}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	// Release lease (OwnerID == "") and upload a base coord snapshot BEFORE deleting t1.
	store.ReleaseHeldWriterLeases(ctx)
	snapRaw, snapRev, err := eng.Snapshot(ctx)
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	if err := blobs.Put(ctx, coordengine.S3SnapshotPrefix("dr4")+fmt.Sprintf("snap-%020d.snap.gz", snapRev), snapRaw); err != nil {
		t.Fatalf("put coord snapshot: %v", err)
	}

	// Write a high-revision delete tombstone for a root key AND a manifest tombstone for t1.
	const highTombstoneRev = uint64(500)
	delRootKey := path.Join("dr4", controlArchivesDirName, rootControlArchivesSubdir, "control%2Fcustom.json", fmt.Sprintf("r%020d-del-deadbeef.bin", highTombstoneRev))
	if err := blobs.Put(ctx, delRootKey, nil); err != nil {
		t.Fatalf("put root tombstone: %v", err)
	}
	delManifestKey := path.Join("dr4", "tenants", "t1", controlArchivesDirName, "manifest.parquet", fmt.Sprintf("r%020d-del-deadbeef.bin", highTombstoneRev+1))
	if err := blobs.Put(ctx, delManifestKey, nil); err != nil {
		t.Fatalf("put manifest tombstone: %v", err)
	}

	dir := t.TempDir()
	report, err := RebuildCoordFromS3(ctx, CoordRebuildOptions{
		Blobs: blobs, Prefix: "dr4", DataDir: dir,
	})
	if err != nil {
		t.Fatalf("RebuildCoordFromS3: %v", err)
	}
	if report.RebuiltRevision < highTombstoneRev+1 {
		t.Fatalf("RebuiltRevision = %d, want >= %d (must advance past delete tombstones!)", report.RebuiltRevision, highTombstoneRev+1)
	}

	rebuilt, err := coordengine.Open(coordengine.Config{Storage: coordengine.StorageLocal, DataDir: dir})
	if err != nil {
		t.Fatalf("open rebuilt coord: %v", err)
	}
	defer func() { _ = rebuilt.Close() }()

	// Stale _registry.parquet from base snapshot MUST be cleared since 0 tenants survived!
	if _, err := rebuilt.Get(ctx, coordKVKey("dr4/tenants/_registry.parquet")); !errors.Is(err, coord.ErrNotFound) {
		t.Fatalf("stale _registry.parquet survived DR when 0 tenants recovered: err=%v", err)
	}
	// Released & deleted tenant t1's lease namespace MUST still have received +1000 epoch bump!
	ns := coord.TenantLeaseNamespace("dr4", "t1")
	l, err := rebuilt.GetLease(ctx, ns)
	if err != nil || l.FenceEpoch < 1001 {
		t.Fatalf("rebuilt lease for deleted/released tenant t1 = %+v (err=%v), want FenceEpoch >= 1001", l, err)
	}
}

// TestProp_Round4_OverwriteRestoreWithPendingIngestNoDeadlock proves that
// running TaskTypeTenantRestore with overwrite=true while pending ingest batches
// exist on the same tenant completes cleanly without ABBA deadlock between
// lockReadViews(true) and ingestBarrier.
func TestProp_Round4_OverwriteRestoreWithPendingIngestNoDeadlock(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	mem := NewMemoryStore()
	store := NewTenantStore(mem, "prod")
	defer store.StopBackground()

	if _, err := store.CreateTenant(ctx, "tenant-a", TenantCreateOptions{}); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:backup-v1", Kind: "host"}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("Commit v1: %v", err)
	}
	backupTask, err := store.StartTask(ctx, "tenant-a", TaskTypeTenantBackup, nil)
	if err != nil {
		t.Fatalf("StartTask backup: %v", err)
	}
	backupKey := ""
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		got, err := store.GetTask(ctx, "tenant-a", backupTask.ID)
		if err == nil && got.Status == TaskStatusSucceeded {
			backupKey, _ = got.Result["backup_manifest_key"].(string)
			if backupKey == "" {
				backupKey = got.ResultKey
			}
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if backupKey == "" {
		t.Fatal("backup task did not produce backup_manifest_key")
	}

	// Attach live IngestService with a pending batch that hasn't flushed yet (long FlushInterval).
	cfg := DefaultIngestServiceConfig("restore-deadlock-test")
	cfg.OwnerID = "writer-restore"
	cfg.WAL.Objects = mem
	cfg.WAL.Prefix = "prod"
	cfg.WAL.OwnerID = "writer-restore"
	cfg.WAL.FsyncInterval = time.Millisecond
	cfg.FlushInterval = time.Hour
	svc, err := OpenIngestService(store, cfg)
	if err != nil {
		t.Fatalf("OpenIngestService: %v", err)
	}
	defer func() { _ = svc.Close(context.Background()) }()

	if _, err := svc.Accept(ctx, "tenant-a", IngestRequest{
		Source: "s1", CollectorID: "c1", BatchID: "pending-before-restore",
		Items: []IngestItem{{ExternalID: "p1", Entity: &graph.Entity{ID: "host:pending", Kind: "host"}}},
	}); err != nil {
		t.Fatalf("Accept pending batch: %v", err)
	}

	// Trigger overwrite restore: previously deadlocked 100% deterministically!
	restoreTask, err := store.StartTask(ctx, "tenant-a", TaskTypeTenantRestore, map[string]any{
		"backup_key":             backupKey,
		"overwrite":              true,
		"required_source_tenant": "tenant-a",
	})
	if err != nil {
		t.Fatalf("StartTask restore: %v", err)
	}
	deadline = time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		got, err := store.GetTask(ctx, "tenant-a", restoreTask.ID)
		if err == nil && (got.Status == TaskStatusSucceeded || got.Status == TaskStatusFailed) {
			if got.Status != TaskStatusSucceeded {
				t.Fatalf("overwrite restore failed: %s", got.Error)
			}
			g, _, loadErr := store.Load(ctx, "tenant-a")
			if loadErr != nil {
				t.Fatalf("Load after restore: %v", loadErr)
			}
			if _, ok := g.GetEntity("host:backup-v1"); !ok {
				t.Fatal("restored graph missing host:backup-v1")
			}
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("overwrite restore with pending ingest DEADLOCKED!")
}

// TestProp_Round4_ReverseIndexGCInCoordModeAndGracePeriod proves that
// cleanupReverseIndexOrphans reads reverse_indexes/catalog.parquet from
// CoordinatedObjectStore (not raw S3 blobs!) so stale legacy S3 catalogs never
// delete live shards, and respects GCGracePeriod for recent orphan shards.
func TestProp_Round4_ReverseIndexGCInCoordModeAndGracePeriod(t *testing.T) {
	ctx := context.Background()
	blobs := NewMemoryStore()
	eng, err := coordengine.Open(coordengine.Config{Storage: coordengine.StorageMemory})
	if err != nil {
		t.Fatalf("open coord engine: %v", err)
	}
	defer func() { _ = eng.Close() }()

	cs, err := NewCoordinatedObjectStore(CoordinatedStoreConfig{
		Blobs: blobs, Coord: eng, Prefix: "prod", SyncArchive: true,
	})
	if err != nil {
		t.Fatalf("cs: %v", err)
	}
	store := NewTenantStoreWithOptions(NewWriterObjectCache(cs, WriterObjectCacheConfig{MaxKeys: 512, MaxBytes: 4 << 20}), "prod", TenantStoreOptions{
		InstanceID: "w1", LeaseTTL: 30 * time.Second,
	})
	defer store.StopBackground()

	if _, err := store.CreateTenant(ctx, "tenant-a", TenantCreateOptions{}); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	liveShardKey := path.Join(store.reverseIndexPrefix("tenant-a"), "v00000000000000000005", "shard-live.parquet")
	oldOrphanKey := path.Join(store.reverseIndexPrefix("tenant-a"), "v00000000000000000001", "shard-old.parquet")
	if err := blobs.Put(ctx, liveShardKey, []byte("live-shard-data")); err != nil {
		t.Fatalf("put live shard: %v", err)
	}
	if err := blobs.Put(ctx, oldOrphanKey, []byte("old-orphan-data")); err != nil {
		t.Fatalf("put old orphan: %v", err)
	}

	// Write a STALE legacy catalog directly to raw S3 blobs (at version 99 referencing NOTHING!).
	staleCatalog := ReverseIndexCatalog{
		LayoutVersion: reverseIndexLayoutVersion,
		TenantID:      "tenant-a",
		Version:       99,
	}
	staleRaw, err := json.Marshal(staleCatalog)
	if err != nil {
		t.Fatalf("marshal stale catalog: %v", err)
	}
	if err := blobs.Put(ctx, store.reverseIndexCatalogKey("tenant-a"), staleRaw); err != nil {
		t.Fatalf("put stale s3 catalog: %v", err)
	}

	// Write the AUTHORITATIVE 3.0 catalog to Coordinator (at version 5 referencing liveShardKey!).
	liveCatalog := ReverseIndexCatalog{
		LayoutVersion: reverseIndexLayoutVersion,
		TenantID:      "tenant-a",
		Version:       5,
		EdgeShards:    []EdgeShard{{RelationType: "depends_on", Shard: "00", ContentHash: "sha256:live", Objects: []IndexObject{{Key: liveShardKey}}}},
	}
	liveRaw, err := json.Marshal(liveCatalog)
	if err != nil {
		t.Fatalf("marshal live catalog: %v", err)
	}
	if _, err := cs.PutConditional(ctx, store.reverseIndexCatalogKey("tenant-a"), liveRaw, PutCondition{}); err != nil {
		t.Fatalf("put coord live catalog: %v", err)
	}

	// 1. With GCGracePeriod = 1h, even oldOrphanKey is deferred (not deleted yet), AND liveShardKey is preserved!
	store.GCGracePeriod = time.Hour
	runner1 := newGCCheckpointRunner(GCOptions{CleanupIndexOrphans: true})
	if err := store.cleanupReverseIndexOrphans(ctx, "tenant-a", runner1); err != nil {
		t.Fatalf("cleanupReverseIndexOrphans (within grace): %v", err)
	}
	if _, err := blobs.Get(ctx, liveShardKey); err != nil {
		t.Fatalf("live reverse-index shard was DELETED due to stale legacy S3 catalog! err=%v", err)
	}
	if _, err := blobs.Get(ctx, oldOrphanKey); err != nil {
		t.Fatalf("recent orphan shard was deleted inside GCGracePeriod! err=%v", err)
	}

	// 2. With GCGracePeriod = 0, oldOrphanKey (v1 < v5) IS deleted while liveShardKey (v5) is STILL preserved!
	store.GCGracePeriod = 0
	runner2 := newGCCheckpointRunner(GCOptions{CleanupIndexOrphans: true})
	if err := store.cleanupReverseIndexOrphans(ctx, "tenant-a", runner2); err != nil {
		t.Fatalf("cleanupReverseIndexOrphans (past grace): %v", err)
	}
	if _, err := blobs.Get(ctx, liveShardKey); err != nil {
		t.Fatalf("live reverse-index shard was wrongly deleted: %v", err)
	}
	if _, err := blobs.Get(ctx, oldOrphanKey); !errors.Is(err, ErrNotFound) {
		t.Fatalf("old orphan reverse-index shard was not reclaimed: err=%v", err)
	}
}

// TestProp_Round4_GCArchiveBudgetAndTaskDurationOverflow verifies:
//  1. cleanupCoordArchivePrefixLocked & cleanupControlArchivesLocked make forward
//     deletion progress even under a tiny MaxVisitedObjects / RunBudget instead of
//     pausing with 0 deletions inside the list collection loop.
//  2. validateTaskParams rejects overflowing int64 durations and non-finite floats.
func TestProp_Round4_GCArchiveBudgetAndTaskDurationOverflow(t *testing.T) {
	ctx := context.Background()
	mem := NewMemoryStore()
	store := NewTenantStore(mem, "prod")
	defer store.StopBackground()

	// Seed 20 manifest archive files; keep=2 -> 18 eligible for deletion.
	manPrefix := store.tenantObjectPrefix("tenant-a") + "manifests/"
	for i := 1; i <= 20; i++ {
		key := fmt.Sprintf("%s%020d-r%020d-e1-s0-abcd.parquet", manPrefix, i, i)
		if err := mem.Put(ctx, key, []byte("m")); err != nil {
			t.Fatalf("put manifest archive %d: %v", i, err)
		}
	}
	// Simulate >50ms S3 list latency (gcBatchDuration elapsed): previously
	// visit() ran inside the collection loop and paused with 0 deletions!
	// Now visit() runs inside the deletion loop so at least 1 deletion succeeds per pass.
	runner := newGCCheckpointRunner(GCOptions{listings: map[string]gcListing{}})
	runner.started = time.Now().Add(-time.Second)
	deleted, _, err := store.cleanupCoordArchivePrefixLocked(ctx, manPrefix, 2, 0, time.Now().UTC(), nil, runner)
	if !errors.Is(err, errGCPaused) {
		t.Fatalf("expected errGCPaused after gcBatchDuration elapsed, got err=%v", err)
	}
	if deleted < 1 {
		t.Fatalf("deleted = %d under expired gcBatchDuration, want >= 1 (0 means visit-before-delete starvation!)", deleted)
	}

	// Verify task numeric validation rejects int64 duration overflows & NaN/Inf.
	badCases := []map[string]any{
		{"deadletter_max_age_seconds": int64(math.MaxInt64)},
		{"task_max_age_seconds": int64(10_000_000_000)},
		{"query_timeout_ms": int64(10_000_000_000_000)},
		{"deadletter_max_age_seconds": math.NaN()},
		{"task_max_age_seconds": math.Inf(1)},
		{"limit": 1.5},
	}
	for i, params := range badCases {
		if err := validateTaskParams(TaskTypeGC, params); err == nil {
			t.Fatalf("case %d (%v): expected validation error for overflow/non-integer param, got nil", i, params)
		}
	}
	opts := gcOptionsFromTask(map[string]any{"deadletter_max_age_seconds": int64(math.MaxInt64)})
	if opts.DeadLetterMaxAge <= 0 {
		t.Fatalf("gcOptionsFromTask overflow wrapped negative/zero: %v", opts.DeadLetterMaxAge)
	}
}

// TestProp_Round4_CoordOwnerGuardSupersededReclaim verifies that when another
// instance of the same cluster writes owner.json with a new ClaimNonce, the old
// guard marks Superseded()=true so Raft failback can cleanly re-claim ownership.
func TestProp_Round4_CoordOwnerGuardSupersededReclaim(t *testing.T) {
	ctx := context.Background()
	blobs := NewMemoryStore()
	now := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }

	guardA, err := ClaimCoordOwner(ctx, CoordOwnerConfig{
		Blobs: blobs, Prefix: "prod", ClusterID: "raft-prod", InstanceID: "node-1", Mode: "raft", Now: clock,
	})
	if err != nil {
		t.Fatalf("claim A: %v", err)
	}
	defer guardA.Stop()

	guardB, err := ClaimCoordOwner(ctx, CoordOwnerConfig{
		Blobs: blobs, Prefix: "prod", ClusterID: "raft-prod", InstanceID: "node-2", Mode: "raft", Now: clock,
	})
	if err != nil {
		t.Fatalf("claim B (same cluster failover): %v", err)
	}
	defer guardB.Stop()

	guardA.renewOnce(ctx)
	if guardA.Conflicted() {
		t.Fatal("same-cluster takeover should mark Superseded, not Conflicted")
	}
	if !guardA.Superseded() {
		t.Fatal("guardA.Superseded() = false after same-cluster takeover, want true")
	}
}
