package storage

import (
	"context"
	"errors"
	"fmt"
	"path"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	coordengine "github.com/SamuelSupe/graphdb/v3/internal/coord/engine"
	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

type flakyArchiveBlobs struct {
	ObjectStore
	failPrefix   string
	remainingErr atomic.Int32
}

func (f *flakyArchiveBlobs) Put(ctx context.Context, key string, data []byte) error {
	if strings.Contains(key, f.failPrefix) && f.remainingErr.Add(-1) >= 0 {
		return fmt.Errorf("%w: simulated S3 503 on %s", ErrObjectStoreUnavailable, key)
	}
	return f.ObjectStore.Put(ctx, key, data)
}

func TestCoordArchiverRetriesTransientS3OutageWithoutFalseNegativeCommit(t *testing.T) {
	ctx := context.Background()
	mem := NewMemoryStore()
	flaky := &flakyArchiveBlobs{ObjectStore: mem, failPrefix: "/manifests/"}
	flaky.remainingErr.Store(3) // fail first 3 S3 archival puts!

	eng, err := coordengine.Open(coordengine.Config{Storage: coordengine.StorageMemory})
	if err != nil {
		t.Fatalf("Open coord: %v", err)
	}
	defer eng.Close()

	cs, err := NewCoordinatedObjectStore(CoordinatedStoreConfig{
		Blobs:  flaky,
		Coord:  eng,
		Prefix: "retryprod",
	})
	if err != nil {
		t.Fatalf("NewCoordinatedObjectStore: %v", err)
	}
	defer cs.CloseArchive(ctx)

	store := NewTenantStore(cs, "retryprod")
	if _, err := store.InitTenant(ctx, "t1"); err != nil {
		t.Fatalf("InitTenant: %v", err)
	}
	// Commit MUST succeed immediately without returning a false-negative error even
	// while S3 returns 503 on /manifests/!
	res, err := store.Commit(ctx, "t1", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "n1", Kind: "Host"}},
	}, CommitOptions{})
	if err != nil || res.Version != 1 {
		t.Fatalf("Commit during S3 archive outage failed (false-negative!): res=%+v err=%v", res, err)
	}

	// Wait for background archiver to retry past all 3 S3 failures and persist the archive.
	flushCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := cs.FlushArchive(flushCtx); err != nil {
		t.Fatalf("FlushArchive: %v", err)
	}
	st := cs.ArchiveStats()
	if st.Retried == 0 || st.Succeeded == 0 || st.Pending != 0 {
		t.Fatalf("expected successful background retries, got stats=%+v", st)
	}
	manifests, err := mem.List(ctx, path.Join("retryprod", "tenants", "t1", "manifests")+"/")
	if err != nil || len(manifests) == 0 {
		t.Fatalf("manifest archive missing after retry: len=%d err=%v", len(manifests), err)
	}
}

type listTrackingBlobs struct {
	ObjectStore
	mu           sync.Mutex
	listPrefixes []string
	pagePrefixes []string
}

func (l *listTrackingBlobs) List(ctx context.Context, prefix string) ([]ObjectInfo, error) {
	l.mu.Lock()
	l.listPrefixes = append(l.listPrefixes, prefix)
	l.mu.Unlock()
	return l.ObjectStore.List(ctx, prefix)
}

func (l *listTrackingBlobs) ListPage(ctx context.Context, prefix, after string, limit int) ([]ObjectInfo, string, error) {
	l.mu.Lock()
	l.pagePrefixes = append(l.pagePrefixes, prefix)
	l.mu.Unlock()
	return listObjectPage(ctx, l.ObjectStore, prefix, after, limit)
}

func TestCoordRebuildRecoversFullControlPlaneAndDeletesWithBoundedDiscovery(t *testing.T) {
	ctx := context.Background()
	mem := NewMemoryStore()
	eng, err := coordengine.Open(coordengine.Config{Storage: coordengine.StorageMemory})
	if err != nil {
		t.Fatalf("Open coord: %v", err)
	}

	cs, err := NewCoordinatedObjectStore(CoordinatedStoreConfig{
		Blobs:  mem,
		Coord:  eng,
		Prefix: "fullprod",
	})
	if err != nil {
		t.Fatalf("NewCoordinatedObjectStore: %v", err)
	}
	store := NewTenantStore(cs, "fullprod")
	if _, err := store.InitTenant(ctx, "tenant-a"); err != nil {
		t.Fatalf("InitTenant: %v", err)
	}
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "srv-1", Kind: "Service"}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	// Populate ALL previously-lost control-plane categories!
	controlFixtures := map[string][]byte{
		path.Join("fullprod", "tenants", "tenant-a", "config", "tenant.json"):                               []byte(`{"quota":500}`),
		path.Join("fullprod", "tenants", "tenant-a", "indexes", "definitions.parquet"):                      []byte("idx-defs-v2"),
		path.Join("fullprod", "tenants", "tenant-a", "extensions", "v1.1", "relation-schemas.json"):         []byte(`{"edges":["CALLS"]}`),
		path.Join("fullprod", "tenants", "tenant-a", "extensions", "v1.1", "reverse-index", "catalog.json"): []byte(`{"rev":3}`),
		path.Join("fullprod", "tenants", "tenant-a", "idempotency", "req-abc.json"):                         []byte(`{"version":1}`),
		path.Join("fullprod", "tenants", "tenant-a", "queries", "saved-1.json"):                             []byte(`{"gql":"MATCH (n) RETURN n"}`),
		path.Join("fullprod", "tenants", "tenant-a", "tasks", "task-1.json"):                                []byte(`{"status":"done"}`),
		path.Join("fullprod", "wal", "writers", "writer-1", "checkpoint.wal"):                               checkpointFrame(t, 42, encodeObjectWALCheckpointMeta(7)),
	}
	for k, v := range controlFixtures {
		if err := cs.Put(ctx, k, v); err != nil {
			t.Fatalf("Put control %s: %v", k, err)
		}
	}
	// Write a query and then DELETE it -> delete tombstone must prevent resurrection on DR!
	deletedKey := path.Join("fullprod", "tenants", "tenant-a", "queries", "deleted-q.json")
	if err := cs.Put(ctx, deletedKey, []byte(`{"deleted":true}`)); err != nil {
		t.Fatalf("Put deletedKey: %v", err)
	}
	if err := cs.Delete(ctx, deletedKey); err != nil {
		t.Fatalf("Delete deletedKey: %v", err)
	}

	// Also inject 300 synthetic data-plane objects to verify bounded O(tenants) discovery skips them!
	for i := range 300 {
		if err := mem.Put(ctx, path.Join("fullprod", "tenants", "tenant-a", "indexes", "entities", "pages", fmt.Sprintf("p-%04d.parquet", i)), []byte("x")); err != nil {
			t.Fatal(err)
		}
	}

	if err := cs.CloseArchive(ctx); err != nil {
		t.Fatalf("CloseArchive: %v", err)
	}
	_ = eng.Close()

	// Rebuild from S3 strictly from immutable archives (ignoring coord snapshots) using list tracker.
	tracker := &listTrackingBlobs{ObjectStore: mem}
	rebuiltDir := t.TempDir()
	report, err := RebuildCoordFromS3(ctx, CoordRebuildOptions{
		Blobs:                tracker,
		Prefix:               "fullprod",
		DataDir:              rebuiltDir,
		IgnoreCoordSnapshots: true,
	})
	if err != nil {
		t.Fatalf("RebuildCoordFromS3: %v", err)
	}
	if len(report.Tenants) != 1 || report.Tenants[0].ControlKeysLoaded < 7 || report.WALCheckpointsLoaded != 1 {
		t.Fatalf("unexpected rebuild report: %+v", report)
	}

	// Verify ZERO full-tenant or data-plane List() calls happened!
	for _, p := range tracker.listPrefixes {
		if p == "fullprod/tenants/" || strings.Contains(p, "/commits/") || strings.Contains(p, "/indexes/entities/") {
			t.Fatalf("RebuildCoordFromS3 performed unbounded data-plane List on %q!", p)
		}
	}
	// Tenant discovery must have jumped over all 300 data-plane objects in <= 3 ListPage calls!
	tenantDiscoveryCalls := 0
	for _, p := range tracker.pagePrefixes {
		if p == "fullprod/tenants/" {
			tenantDiscoveryCalls++
		}
	}
	if tenantDiscoveryCalls > 3 {
		t.Fatalf("tenant discovery made %d ListPage calls for 1 tenant with 300 data objects (expected <= 3)", tenantDiscoveryCalls)
	}

	// Open rebuilt coordinator and verify 100% of control keys + tombstone!
	rebuiltEng, err := coordengine.Open(coordengine.Config{Storage: coordengine.StorageLocal, DataDir: rebuiltDir})
	if err != nil {
		t.Fatalf("Open rebuilt coord: %v", err)
	}
	defer rebuiltEng.Close()
	rebuiltCS, err := NewCoordinatedObjectStore(CoordinatedStoreConfig{Blobs: mem, Coord: rebuiltEng, Prefix: "fullprod"})
	if err != nil {
		t.Fatalf("NewCoordinatedObjectStore rebuilt: %v", err)
	}
	defer rebuiltCS.CloseArchive(ctx)

	for k, want := range controlFixtures {
		got, err := rebuiltCS.Get(ctx, k)
		if err != nil || string(got) != string(want) {
			t.Fatalf("rebuilt control key %q = %q (err=%v), want %q", k, string(got), err, string(want))
		}
	}
	if _, err := rebuiltCS.Get(ctx, deletedKey); !errors.Is(err, ErrNotFound) {
		t.Fatalf("deleted key %q resurrected after DR rebuild! err=%v", deletedKey, err)
	}
}

func TestCoordGCPrunesControlArchivesPreservingLatestPerKey(t *testing.T) {
	ctx := context.Background()
	mem := NewMemoryStore()
	eng, err := coordengine.Open(coordengine.Config{Storage: coordengine.StorageMemory})
	if err != nil {
		t.Fatalf("Open coord: %v", err)
	}
	defer eng.Close()

	cs, err := NewCoordinatedObjectStore(CoordinatedStoreConfig{
		Blobs:       mem,
		Coord:       eng,
		Prefix:      "ctrlgc",
		SyncArchive: true, // test optional SyncArchive mode too!
	})
	if err != nil {
		t.Fatalf("NewCoordinatedObjectStore: %v", err)
	}
	store := NewTenantStore(cs, "ctrlgc")
	store.GCGracePeriod = 0
	if _, err := store.InitTenant(ctx, "t1"); err != nil {
		t.Fatalf("InitTenant: %v", err)
	}

	cfgKey := path.Join("ctrlgc", "tenants", "t1", "config", "settings.json")
	for i := 1; i <= 6; i++ {
		if err := cs.Put(ctx, cfgKey, []byte(fmt.Sprintf(`{"v":%d}`, i))); err != nil {
			t.Fatalf("Put cfg %d: %v", i, err)
		}
	}
	qKey := path.Join("ctrlgc", "tenants", "t1", "queries", "q1.json")
	for i := 1; i <= 5; i++ {
		if err := cs.Put(ctx, qKey, []byte(fmt.Sprintf(`{"q":%d}`, i))); err != nil {
			t.Fatalf("Put q %d: %v", i, err)
		}
	}

	rep, err := store.RunGC(ctx, "t1", GCOptions{KeepSnapshots: 1, KeepCoordArchives: 2})
	if err != nil {
		t.Fatalf("RunGC: %v", err)
	}
	if rep.DeletedCoordinatorControlArchives < 7 {
		t.Fatalf("expected >=7 deleted control archives (4 cfg + 3 query), got %d", rep.DeletedCoordinatorControlArchives)
	}

	// Verify latest values still recover 100% cleanly after control-archive GC!
	rebuiltDir := t.TempDir()
	if _, err := RebuildCoordFromS3(ctx, CoordRebuildOptions{
		Blobs: mem, Prefix: "ctrlgc", DataDir: rebuiltDir, IgnoreCoordSnapshots: true,
	}); err != nil {
		t.Fatalf("RebuildCoordFromS3: %v", err)
	}
	rebuiltEng, err := coordengine.Open(coordengine.Config{Storage: coordengine.StorageLocal, DataDir: rebuiltDir})
	if err != nil {
		t.Fatalf("Open rebuilt: %v", err)
	}
	defer rebuiltEng.Close()
	rebuiltCS, _ := NewCoordinatedObjectStore(CoordinatedStoreConfig{Blobs: mem, Coord: rebuiltEng, Prefix: "ctrlgc"})
	defer rebuiltCS.CloseArchive(ctx)
	if got, err := rebuiltCS.Get(ctx, cfgKey); err != nil || string(got) != `{"v":6}` {
		t.Fatalf("recovered cfg = %q err=%v, want v6", string(got), err)
	}
	if got, err := rebuiltCS.Get(ctx, qKey); err != nil || string(got) != `{"q":5}` {
		t.Fatalf("recovered q = %q err=%v, want q5", string(got), err)
	}
}

type blockingS3Store struct {
	ObjectStore
	unblockCh chan struct{}
	once      sync.Once
}

func newBlockingS3Store() *blockingS3Store {
	return &blockingS3Store{ObjectStore: NewMemoryStore(), unblockCh: make(chan struct{})}
}

func (b *blockingS3Store) unblock() { b.once.Do(func() { close(b.unblockCh) }) }

func (b *blockingS3Store) Put(ctx context.Context, key string, data []byte) error {
	select {
	case <-b.unblockCh:
		return b.ObjectStore.Put(ctx, key, data)
	case <-ctx.Done():
		return ctx.Err()
	}
}

// TestProp_CoordArchiverBoundedCloseManifestPriorityAndMemoryBound verifies Bug #22:
//  1. Close(shortCtx) returns promptly even when S3 is hung/503 with dozens of queued jobs
//     (never deadlocking or waiting 15s×12 per job).
//  2. Under queue overflow, evictOneLocked prefers evicting coalesced control jobs over
//     irreplaceable per-version manifest archives.
//  3. latestRev map stays bounded once the archiver drains idle.
func TestProp_CoordArchiverBoundedCloseManifestPriorityAndMemoryBound(t *testing.T) {
	// 1. Bounded shutdown while S3 PUTs are completely hung.
	bs := newBlockingS3Store()
	arch := newControlArchiver(controlArchiverConfig{
		Blobs: bs, Prefix: "p", Workers: 4, MaxQueue: 32,
		InitialRetry: 5 * time.Millisecond, MaxRetry: 20 * time.Millisecond, MaxAttempts: 12,
	})
	for i := 1; i <= 25; i++ {
		_ = arch.Enqueue(context.Background(), fmt.Sprintf("p/tenants/t1/queries/q-%d.json", i), []byte(`{"q":1}`), uint64(i), false)
	}
	start := time.Now()
	closeCtx, cancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
	_ = arch.Close(closeCtx)
	cancel()
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("Bug #22B regression: archiver.Close hung for %v with hung S3!", elapsed)
	}

	// 2. Manifest priority eviction + latestRev memory bound.
	bs2 := newBlockingS3Store()
	arch2 := newControlArchiver(controlArchiverConfig{
		Blobs: bs2, Prefix: "p", Workers: 1, MaxQueue: 4,
		InitialRetry: 5 * time.Millisecond, MaxRetry: 20 * time.Millisecond,
	})
	// Hold worker busy on 1 job, then fill queue with 1 manifest + 10 distinct coalesced keys.
	_ = arch2.Enqueue(context.Background(), "p/tenants/t1/queries/busy.json", []byte("b"), 1, false)
	time.Sleep(15 * time.Millisecond)
	_ = arch2.Enqueue(context.Background(), "p/tenants/t1/manifest.parquet", []byte("manifest-bytes"), 2, false)
	for i := 3; i <= 12; i++ {
		_ = arch2.Enqueue(context.Background(), fmt.Sprintf("p/tenants/t1/queries/k-%d.json", i), []byte("q"), uint64(i), false)
	}
	arch2.mu.Lock()
	manifestSurvived := false
	for _, j := range arch2.queue {
		if strings.Contains(j.archiveKey, "/manifests/") {
			manifestSurvived = true
		}
	}
	arch2.mu.Unlock()
	if !manifestSurvived {
		t.Fatal("Bug #22C regression: queue overflow evicted irreplaceable manifest archive before coalesced keys!")
	}
	bs2.unblock()
	flushCtx, cancel2 := context.WithTimeout(context.Background(), 2*time.Second)
	if err := arch2.Close(flushCtx); err != nil {
		cancel2()
		t.Fatalf("arch2.Close: %v", err)
	}
	cancel2()
	arch2.mu.Lock()
	revMapLen := len(arch2.latestRev)
	arch2.mu.Unlock()
	if revMapLen > 8 {
		t.Fatalf("Bug #22C regression: latestRev map was not reclaimed after drain (len=%d)", revMapLen)
	}
}

// TestProp_CoordRebuildBumpsWALEpochsAndHonorsCatalogArchives verifies Bug #23:
//  1. RebuildCoordFromS3 scans wal/writers/<stream>/segments/ and bumps
//     WALLeaseNamespace FenceEpoch by +1000 above the highest observed segment epoch
//     so post-DR IngestWAL writers NEVER allocate epoch=1 < pre-DR epoch and shred
//     their own new segments as zombies!
//  2. If control-archives/ records a delete tombstone (or newer put) for
//     indexes/catalog.parquet, RebuildCoordFromS3 MUST NOT resurrect or overwrite it
//     with a stale legacy file from indexes/parquet/versions/.
func TestProp_CoordRebuildBumpsWALEpochsAndHonorsCatalogArchives(t *testing.T) {
	ctx := context.Background()
	mem := NewMemoryStore()
	eng, err := coordengine.Open(coordengine.Config{Storage: coordengine.StorageMemory})
	if err != nil {
		t.Fatalf("Open coord: %v", err)
	}
	defer eng.Close()

	cs, err := NewCoordinatedObjectStore(CoordinatedStoreConfig{
		Blobs: mem, Coord: eng, Prefix: "dr23", SyncArchive: true,
	})
	if err != nil {
		t.Fatalf("NewCoordinatedObjectStore: %v", err)
	}
	store := NewTenantStore(cs, "dr23")
	if _, err := store.CreateTenant(ctx, "t1", TenantCreateOptions{Name: "T1"}); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	if _, err := store.Commit(ctx, "t1", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "n:1", Kind: "Node"}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if _, err := store.RebuildIndexes(ctx, "t1"); err != nil {
		t.Fatalf("RebuildIndexes: %v", err)
	}
	// Delete indexes/catalog.parquet -> archives a delete tombstone under control-archives/.
	catKey := path.Join("dr23", "tenants", "t1", "indexes", "catalog.parquet")
	if err := cs.Delete(ctx, catKey); err != nil {
		t.Fatalf("Delete catalog: %v", err)
	}

	// Simulate pre-DR IngestWAL stream "w1" that reached FenceEpoch = 7.
	preDRSegKey := path.Join("dr23", "wal", "writers", "w1", "segments", formatObjectWALSegmentName(7, 3, 10))
	if err := mem.Put(ctx, preDRSegKey, []byte("pre-dr-seg")); err != nil {
		t.Fatalf("put pre-dr seg: %v", err)
	}

	// Complete coordinator loss -> RebuildCoordFromS3 without coord snapshots.
	rebuiltDir := t.TempDir()
	if _, err := RebuildCoordFromS3(ctx, CoordRebuildOptions{
		Blobs: mem, Prefix: "dr23", DataDir: rebuiltDir, IgnoreCoordSnapshots: true,
	}); err != nil {
		t.Fatalf("RebuildCoordFromS3: %v", err)
	}
	rebuiltEng, err := coordengine.Open(coordengine.Config{Storage: coordengine.StorageLocal, DataDir: rebuiltDir})
	if err != nil {
		t.Fatalf("Open rebuilt: %v", err)
	}
	defer rebuiltEng.Close()
	rebuiltCS, _ := NewCoordinatedObjectStore(CoordinatedStoreConfig{Blobs: mem, Coord: rebuiltEng, Prefix: "dr23"})
	defer rebuiltCS.CloseArchive(ctx)

	// 1. Deleted indexes/catalog.parquet MUST stay deleted (NOT resurrected from indexes/parquet/versions/!).
	if _, err := rebuiltCS.Get(ctx, catKey); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Bug #23A regression: deleted indexes/catalog.parquet was resurrected from legacy versions/! err=%v", err)
	}

	// 2. Post-DR WAL lease acquisition for stream "w1" MUST receive FenceEpoch >= 1007 (> pre-DR epoch 7)!
	walNS := "dr23/wal:w1"
	l, err := rebuiltEng.AcquireLease(ctx, walNS, "post-dr-writer", time.Minute)
	if err != nil {
		t.Fatalf("AcquireLease post-DR WAL: %v", err)
	}
	if l.FenceEpoch < 1007 {
		t.Fatalf("Bug #23B regression: post-DR WAL FenceEpoch = %d, want >= 1007 (pre-DR max 7 + 1000)", l.FenceEpoch)
	}
}

func TestWALArchiveFailureRetainsSegmentsUntilRetry(t *testing.T) {
	ctx := context.Background()
	eng, err := coordengine.Open(coordengine.Config{Storage: coordengine.StorageMemory})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	blobs := &flakyArchiveBlobs{ObjectStore: NewMemoryStore(), failPrefix: "/checkpoints/"}
	cs, err := NewCoordinatedObjectStore(CoordinatedStoreConfig{Blobs: blobs, Coord: eng, Prefix: "prod"})
	if err != nil {
		t.Fatal(err)
	}
	defer cs.CloseArchive(ctx)
	ts := NewTenantStore(cs, "prod")
	defer ts.StopBackground()
	cfg := DefaultIngestWALConfig("wal-dr")
	cfg.Objects = cs
	cfg.Prefix = "prod"
	w, err := openIngestWAL(cfg, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if _, err := w.Append(ctx, IngestWALAccepted, []byte(`{"record_id":"a","tenant_id":"t"}`)); err != nil {
		t.Fatal(err)
	}
	blobs.remainingErr.Store(1)
	if err := w.prune(ctx, 0, true); !errors.Is(err, ErrObjectStoreUnavailable) {
		t.Fatalf("archive failure: %v", err)
	}
	check := func(wantSegments int, wantHealthy bool) {
		t.Helper()
		segments, err := blobs.List(ctx, w.streamPrefix+"/segments/")
		if err != nil || len(segments) != wantSegments {
			t.Fatalf("segments=%d err=%v", len(segments), err)
		}
		probe, err := ts.RunShadowDRProbe(ctx, ShadowDRProbeOptions{IgnoreCoordSnapshots: true})
		if err != nil || probe.WALCheckpointsChecked != 1 || probe.Healthy != wantHealthy {
			t.Fatalf("probe=%+v err=%v", probe, err)
		}
	}
	check(1, false)
	if err := w.prune(ctx, 0, true); err != nil {
		t.Fatal(err)
	}
	check(0, true)
}
