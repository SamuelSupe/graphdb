package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http/httptest"
	"path"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/coord"
	coordengine "github.com/SamuelSupe/graphdb/v3/internal/coord/engine"
	coordrpc "github.com/SamuelSupe/graphdb/v3/internal/coord/rpc"
	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

func newStrictZeroCASS3Server(t testing.TB, bucket string) *fakeS3Server {
	t.Helper()
	srv := newFakeS3Server(t, bucket, true)
	srv.rejectConditionalHeaders.Store(true)
	return srv
}

func newZeroCASS3Store(t testing.TB, srv *fakeS3Server, opts ...func(*S3Config)) *S3Store {
	t.Helper()
	allOpts := make([]func(*S3Config), 0, len(opts)+1)
	allOpts = append(allOpts, func(cfg *S3Config) {
		cfg.DisableConditionalWrites = true
	})
	allOpts = append(allOpts, opts...)
	return srv.newStore(t, allOpts...)
}

func newCoordinatedTestStore(
	t testing.TB,
	srv *fakeS3Server,
	cs coord.Store,
	prefix string,
	instanceID string,
	leaseTTL time.Duration,
	blobThreshold int64,
) (*TenantStore, *CoordinatedObjectStore) {
	t.Helper()
	s3Store := newZeroCASS3Store(t, srv, func(cfg *S3Config) {
		cfg.MaxInlineObjectBytes = 8 << 10
		cfg.RangeBlockBytes = 16 << 10
	})
	coordinated, err := NewCoordinatedObjectStore(CoordinatedStoreConfig{
		Blobs:              s3Store,
		Coord:              cs,
		Prefix:             prefix,
		BlobThresholdBytes: blobThreshold,
	})
	if err != nil {
		t.Fatalf("NewCoordinatedObjectStore: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = coordinated.CloseArchive(ctx)
		cancel()
	})
	store := NewTenantStoreWithOptions(coordinated, prefix, TenantStoreOptions{
		InstanceID:         instanceID,
		LeaseTTL:           leaseTTL,
		WriteEntityRecords: false,
	})
	t.Cleanup(func() {
		store.StopBackground()
		_ = store.ShutdownTasks(context.Background())
	})
	return store, coordinated
}

// TestZeroS3CASProtocolComplianceFullWorkflow verifies the full GGraphDB 3.0
// write/WAL/index/compact/GC/audit lifecycle against a strict S3 server that
// returns HTTP 501 NotImplemented if ANY If-Match or If-None-Match header is sent.
func TestZeroS3CASProtocolComplianceFullWorkflow(t *testing.T) {
	ctx := context.Background()
	srv := newStrictZeroCASS3Server(t, "graphdb-zero-cas")

	eng, err := coordengine.Open(coordengine.Config{
		Storage:              coordengine.StorageLocal,
		DataDir:              t.TempDir(),
		DisableFsyncInterval: true,
	})
	if err != nil {
		t.Fatalf("coord engine.Open: %v", err)
	}
	defer eng.Close()

	store, coordinated := newCoordinatedTestStore(t, srv, eng, "prod", "writer-1", 30*time.Second, 0)

	// 1. Tenant creation + metadata + direct commits.
	if _, err := store.CreateTenant(ctx, "tenant-a", TenantCreateOptions{Name: "Tenant A"}); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	for i := 1; i <= 3; i++ {
		if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{
			UpsertEntities: []graph.Entity{{
				ID:     fmt.Sprintf("host:%d", i),
				Kind:   "host",
				Fields: graph.Fields{"env": "prod", "seq": i},
			}},
		}, CommitOptions{IdempotencyKey: fmt.Sprintf("idem-%d", i)}); err != nil {
			t.Fatalf("Commit %d: %v", i, err)
		}
	}

	// 2. Group-Commit Object WAL ingest over zero-CAS S3 + Coordinator.
	ingestCfg := DefaultIngestServiceConfig("writer-1")
	ingestCfg.OwnerID = "writer-1"
	ingestCfg.WAL.Objects = coordinated
	ingestCfg.WAL.Prefix = "prod"
	ingestCfg.WAL.OwnerID = "writer-1"
	ingestCfg.WAL.LeaseTTL = 30 * time.Second
	ingestCfg.WAL.FsyncInterval = time.Millisecond
	ingestCfg.FlushInterval = 15 * time.Millisecond

	ingestSvc, err := OpenIngestService(store, ingestCfg)
	if err != nil {
		t.Fatalf("OpenIngestService: %v", err)
	}
	if _, err := ingestSvc.Accept(ctx, "tenant-a", ingestEntityRequest("wal-batch-1", "host:wal-1")); err != nil {
		t.Fatalf("Ingest Accept: %v", err)
	}
	if err := ingestSvc.Close(ctx); err != nil {
		t.Fatalf("Ingest Close: %v", err)
	}

	// 3. Index rebuild + Parquet query + Compaction + GC + Deep Integrity Audit.
	if _, err := store.RebuildIndexes(ctx, "tenant-a"); err != nil {
		t.Fatalf("RebuildIndexes: %v", err)
	}
	if _, err := store.Compact(ctx, "tenant-a"); err != nil {
		t.Fatalf("Compact: %v", err)
	}
	if _, err := store.RunGC(ctx, "tenant-a", GCOptions{}); err != nil {
		t.Fatalf("RunGC: %v", err)
	}

	audit, err := store.AuditIntegrity(ctx, "tenant-a", IntegrityAuditOptions{Deep: true})
	if err != nil || audit.Status != "ok" {
		t.Fatalf("AuditIntegrity = %+v, err=%v", audit, err)
	}

	// Cold reader using a fresh S3 store verifies full visibility and zero CAS headers.
	reader, _ := newCoordinatedTestStore(t, srv, eng, "prod", "reader-1", 30*time.Second, 0)
	g, m, err := reader.Load(ctx, "tenant-a")
	if err != nil {
		t.Fatalf("reader Load: %v", err)
	}
	if g.Entities.Len() != 4 || m.Version < 4 {
		t.Fatalf("reader graph entities=%d version=%d, want 4 entities version>=4", g.Entities.Len(), m.Version)
	}

	if violations := srv.conditionalHeaderViolations.Load(); violations != 0 {
		t.Fatalf("S3 conditional header violations = %d, want 0", violations)
	}
}

// TestCoordinatedStoreLargeControlBlobOffloading verifies that control objects
// larger than BlobThresholdBytes transparently spill to immutable S3 blobs
// while storing compact GCRDPTR1 pointers in coord.Store.
func TestCoordinatedStoreLargeControlBlobOffloading(t *testing.T) {
	ctx := context.Background()
	srv := newStrictZeroCASS3Server(t, "graphdb-blob-spill")

	eng, err := coordengine.Open(coordengine.Config{Storage: coordengine.StorageMemory})
	if err != nil {
		t.Fatalf("engine.Open: %v", err)
	}
	defer eng.Close()

	// Set a small 256-byte blob spill threshold so Parquet manifests & catalogs spill.
	store, _ := newCoordinatedTestStore(t, srv, eng, "prod", "writer-1", 30*time.Second, 256)
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:1", Kind: "host", Fields: graph.Fields{"desc": strings.Repeat("x", 512)}}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if _, err := store.RebuildIndexes(ctx, "tenant-a"); err != nil {
		t.Fatalf("RebuildIndexes: %v", err)
	}

	// Verify coord entry itself holds a compact GCRDPTR1 pointer, not the full Parquet file.
	entry, err := eng.Get(ctx, coordKVKey("prod/tenants/tenant-a/manifest.parquet"))
	if err != nil {
		t.Fatalf("coord.Get manifest key: %v", err)
	}
	if !bytes.HasPrefix(entry.Value, coordBlobPointerMagic) {
		t.Fatalf("expected spilled coord manifest entry to start with %q, got len=%d", coordBlobPointerMagic, len(entry.Value))
	}

	// Verify TenantStore still reads and validates the full manifest & graph seamlessly.
	g, m, err := store.Load(ctx, "tenant-a")
	if err != nil || g.Entities.Len() != 1 || m.Version != 1 {
		t.Fatalf("Load after blob spill: entities=%d version=%d err=%v", g.Entities.Len(), m.Version, err)
	}
	if violations := srv.conditionalHeaderViolations.Load(); violations != 0 {
		t.Fatalf("S3 conditional header violations = %d, want 0", violations)
	}
}

// TestCoordinatedStoreZombieWriterSplitBrainFencing proves that under zero-CAS S3:
// Writer A (Epoch=1) stalls past TTL -> Writer B acquires Epoch=2 and commits ->
// Zombie Writer A wakes up, writes immutable S3 objects, and attempts CAS ->
// Coordinator rejects A atomically with ErrLeaseFenced, leaving B's objects intact.
func TestCoordinatedStoreZombieWriterSplitBrainFencing(t *testing.T) {
	ctx := context.Background()
	srv := newStrictZeroCASS3Server(t, "graphdb-split-brain")

	var offset atomic.Int64
	eng, err := coordengine.Open(coordengine.Config{
		Clock:                func() time.Time { return time.Now().UTC().Add(time.Duration(offset.Load())) },
		Storage:              coordengine.StorageLocal,
		DataDir:              t.TempDir(),
		DisableFsyncInterval: true,
	})
	if err != nil {
		t.Fatalf("engine.Open: %v", err)
	}
	defer eng.Close()

	writerA, coordA := newCoordinatedTestStore(t, srv, eng, "prod", "writer-a", 30*time.Second, 0)
	writerB, _ := newCoordinatedTestStore(t, srv, eng, "prod", "writer-b", 30*time.Second, 0)

	// Writer A acquires Epoch=1 and commits v1.
	m1, err := writerA.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:v1", Kind: "host"}},
	}, CommitOptions{})
	if err != nil || m1.Version != 1 {
		t.Fatalf("writerA v1 = %+v, err=%v", m1, err)
	}
	if head1, err := writerA.CurrentManifest(ctx, "tenant-a"); err != nil || head1.WriterFenceEpoch != 1 {
		t.Fatalf("writerA persisted manifest v1 = %+v, err=%v, want epoch=1", head1, err)
	}

	// Capture Writer A's stale bound fence context & manifest ETag before STW stall.
	staleBoundCtx, err := writerA.acquireAndBindWriterFence(ctx, "tenant-a")
	if err != nil {
		t.Fatalf("bind stale fence A: %v", err)
	}
	staleManifestBytes, staleMeta, err := coordA.GetWithMeta(ctx, writerA.manifestKey("tenant-a"))
	if err != nil {
		t.Fatalf("capture stale manifest A: %v", err)
	}

	// Simulate Writer A STW pause beyond LeaseTTL.
	offset.Store(int64(time.Minute))

	// Writer B seamlessly acquires Epoch=2 and commits v2.
	m2, err := writerB.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:from-b", Kind: "host", Fields: graph.Fields{"owner": "b"}}},
	}, CommitOptions{})
	if err != nil || m2.Version != 2 || m2.WriterFenceEpoch != 2 {
		t.Fatalf("writerB v2 = %+v, err=%v", m2, err)
	}

	// Zombie Writer A wakes up and directly tries PutConditional on manifest.parquet
	// carrying its stale fence context (simulating post-S3-upload head swap!).
	if _, err := coordA.PutConditional(staleBoundCtx, writerA.manifestKey("tenant-a"), staleManifestBytes, PutCondition{IfMatch: staleMeta.ETag}); !errors.Is(err, coord.ErrLeaseFenced) || !errors.Is(err, ErrLeaseHeld) {
		t.Fatalf("zombie PutConditional err = %v, want both ErrLeaseFenced and ErrLeaseHeld", err)
	}

	// High-level zombie Commit on Writer A is also rejected with ErrLeaseHeld.
	if _, err := writerA.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:zombie", Kind: "host"}},
	}, CommitOptions{}); !errors.Is(err, ErrLeaseHeld) {
		t.Fatalf("zombie Commit err = %v, want ErrLeaseHeld", err)
	}

	// Cold reader verifies Writer B's data is 100% intact and zombie data never appeared.
	reader, _ := newCoordinatedTestStore(t, srv, eng, "prod", "reader-1", 30*time.Second, 0)
	g, head, err := reader.Load(ctx, "tenant-a")
	if err != nil || head.Version != 2 || g.Entities.Len() != 2 {
		t.Fatalf("reader Load = version=%d entities=%d err=%v", head.Version, g.Entities.Len(), err)
	}
	if _, ok := g.GetEntity("host:from-b"); !ok {
		t.Fatal("missing Writer B entity")
	}
	if _, zombie := g.GetEntity("host:zombie"); zombie {
		t.Fatal("zombie Writer A entity leaked into graph")
	}
	if _, err := writerB.Compact(ctx, "tenant-a"); err != nil {
		t.Fatalf("writerB Compact: %v", err)
	}
	if _, err := writerB.RebuildIndexes(ctx, "tenant-a"); err != nil {
		t.Fatalf("writerB RebuildIndexes: %v", err)
	}
	audit, err := reader.AuditIntegrity(ctx, "tenant-a", IntegrityAuditOptions{Deep: true})
	if err != nil || audit.Status != "ok" {
		t.Fatalf("AuditIntegrity = %+v, err=%v", audit, err)
	}
	if violations := srv.conditionalHeaderViolations.Load(); violations != 0 {
		t.Fatalf("S3 conditional header violations = %d, want 0", violations)
	}
}

// TestCoordinatedStoreEmbeddedAndRemoteEquivalence executes the exact same
// multi-writer contention, graceful handover, index rebuild, and integrity
// suite on BOTH embedded and remote coordinator modes.
func TestCoordinatedStoreEmbeddedAndRemoteEquivalence(t *testing.T) {
	runSuite := func(t *testing.T, mode string) {
		ctx := context.Background()
		srv := newStrictZeroCASS3Server(t, "graphdb-dual-"+mode)

		eng, err := coordengine.Open(coordengine.Config{
			Storage:       coordengine.StorageLocal,
			DataDir:       t.TempDir(),
			FsyncInterval: 1 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("engine.Open: %v", err)
		}
		defer eng.Close()

		var coordA, coordB coord.Store
		if mode == "embedded" {
			coordA, coordB = eng, eng
		} else {
			rpcSrv, err := coordrpc.NewServer(coordrpc.ServerConfig{Store: eng, AuthToken: "dual-tok"})
			if err != nil {
				t.Fatalf("rpc.NewServer: %v", err)
			}
			ts := httptest.NewServer(rpcSrv.Handler())
			defer ts.Close()
			cA, err := coordrpc.NewClient(coordrpc.ClientConfig{Endpoints: []string{ts.URL}, AuthToken: "dual-tok"})
			if err != nil {
				t.Fatalf("rpc.NewClient A: %v", err)
			}
			defer cA.Close()
			cB, err := coordrpc.NewClient(coordrpc.ClientConfig{Endpoints: []string{ts.URL}, AuthToken: "dual-tok"})
			if err != nil {
				t.Fatalf("rpc.NewClient B: %v", err)
			}
			defer cB.Close()
			coordA, coordB = cA, cB
		}

		writerA, _ := newCoordinatedTestStore(t, srv, coordA, "prod", "writer-a", 30*time.Second, 0)
		writerB, _ := newCoordinatedTestStore(t, srv, coordB, "prod", "writer-b", 30*time.Second, 0)

		m1, err := writerA.Commit(ctx, "tenant-a", graph.Mutations{
			UpsertEntities: []graph.Entity{{ID: "host:1", Kind: "host"}},
		}, CommitOptions{})
		if err != nil || m1.Version != 1 {
			t.Fatalf("[%s] writerA commit = %+v, err=%v", mode, m1, err)
		}
		if head1, err := writerA.CurrentManifest(ctx, "tenant-a"); err != nil || head1.WriterFenceEpoch != 1 {
			t.Fatalf("[%s] writerA persisted manifest v1 = %+v, err=%v", mode, head1, err)
		}

		// Writer B is blocked while Writer A holds the active lease.
		if _, err := writerB.Commit(ctx, "tenant-a", graph.Mutations{
			UpsertEntities: []graph.Entity{{ID: "host:contend", Kind: "host"}},
		}, CommitOptions{}); !errors.Is(err, ErrLeaseHeld) {
			t.Fatalf("[%s] writerB contended err = %v, want ErrLeaseHeld", mode, err)
		}

		// Graceful release on Writer A lets Writer B take over immediately at Epoch=2.
		writerA.ReleaseHeldWriterLeases(ctx)
		m2, err := writerB.Commit(ctx, "tenant-a", graph.Mutations{
			UpsertEntities: []graph.Entity{{ID: "host:2", Kind: "host"}},
		}, CommitOptions{})
		if err != nil || m2.Version != 2 || m2.WriterFenceEpoch != 2 {
			t.Fatalf("[%s] writerB handover commit = %+v, err=%v", mode, m2, err)
		}

		if _, err := writerB.Compact(ctx, "tenant-a"); err != nil {
			t.Fatalf("[%s] Compact: %v", mode, err)
		}
		if _, err := writerB.RebuildIndexes(ctx, "tenant-a"); err != nil {
			t.Fatalf("[%s] RebuildIndexes: %v", mode, err)
		}
		audit, err := writerB.AuditIntegrity(ctx, "tenant-a", IntegrityAuditOptions{Deep: true})
		if err != nil || audit.Status != "ok" {
			t.Fatalf("[%s] AuditIntegrity = %+v, err=%v", mode, audit, err)
		}
		if violations := srv.conditionalHeaderViolations.Load(); violations != 0 {
			t.Fatalf("[%s] S3 conditional header violations = %d, want 0", mode, violations)
		}
	}

	t.Run("embedded", func(t *testing.T) { runSuite(t, "embedded") })
	t.Run("remote", func(t *testing.T) { runSuite(t, "remote") })
}

// TestCoordRebuildFromS3CompleteLossRecovery simulates total loss of the
// coordinator's local data directory AND S3 coord snapshots, then runs
// RebuildCoordFromS3 and verifies 100% data/integrity recovery + epoch bump (+1000).
func TestCoordRebuildFromS3CompleteLossRecovery(t *testing.T) {
	ctx := context.Background()
	srv := newStrictZeroCASS3Server(t, "graphdb-cold-rebuild")

	origDir := t.TempDir()
	eng, err := coordengine.Open(coordengine.Config{
		Storage:              coordengine.StorageLocal,
		DataDir:              origDir,
		DisableFsyncInterval: true,
	})
	if err != nil {
		t.Fatalf("engine.Open orig: %v", err)
	}

	writer, _ := newCoordinatedTestStore(t, srv, eng, "prod", "writer-1", 30*time.Second, 0)
	if _, err := writer.CreateTenant(ctx, "tenant-a", TenantCreateOptions{Name: "Alpha"}); err != nil {
		t.Fatalf("CreateTenant a: %v", err)
	}
	for i := 1; i <= 4; i++ {
		if _, err := writer.Commit(ctx, "tenant-a", graph.Mutations{
			UpsertEntities: []graph.Entity{{ID: fmt.Sprintf("host:a-%d", i), Kind: "host"}},
		}, CommitOptions{}); err != nil {
			t.Fatalf("Commit a-%d: %v", i, err)
		}
	}
	if _, err := writer.Compact(ctx, "tenant-a"); err != nil {
		t.Fatalf("Compact a: %v", err)
	}
	if _, err := writer.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:a-5", Kind: "host"}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("Commit a-5: %v", err)
	}
	if _, err := writer.RebuildIndexes(ctx, "tenant-a"); err != nil {
		t.Fatalf("RebuildIndexes a: %v", err)
	}

	if _, err := writer.CreateTenant(ctx, "tenant-b", TenantCreateOptions{Name: "Beta"}); err != nil {
		t.Fatalf("CreateTenant b: %v", err)
	}
	if _, err := writer.Commit(ctx, "tenant-b", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "svc:b-1", Kind: "service"}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("Commit b-1: %v", err)
	}
	if _, err := writer.Compact(ctx, "tenant-b"); err != nil {
		t.Fatalf("Compact b: %v", err)
	}
	if _, err := writer.RebuildIndexes(ctx, "tenant-b"); err != nil {
		t.Fatalf("RebuildIndexes b: %v", err)
	}
	if err := writer.FlushCoordArchive(ctx); err != nil {
		t.Fatalf("FlushCoordArchive: %v", err)
	}
	if err := eng.Close(); err != nil {
		t.Fatalf("close orig eng: %v", err)
	}

	// Simulate total coordinator loss: rebuild into a brand-new empty directory,
	// ignoring any coord snapshots on S3 so rebuild relies strictly on immutable S3 data.
	rebuiltDir := t.TempDir()
	rawS3 := newZeroCASS3Store(t, srv)
	report, err := RebuildCoordFromS3(ctx, CoordRebuildOptions{
		Blobs:                rawS3,
		Prefix:               "prod",
		DataDir:              rebuiltDir,
		IgnoreCoordSnapshots: true,
	})
	if err != nil {
		t.Fatalf("RebuildCoordFromS3: %v", err)
	}
	if len(report.Tenants) != 2 {
		t.Fatalf("rebuilt tenants = %+v, want 2 tenants", report.Tenants)
	}

	// Open a new coordinator from the rebuilt snapshot and verify everything!
	rebuiltEng, err := coordengine.Open(coordengine.Config{
		Storage:              coordengine.StorageLocal,
		DataDir:              rebuiltDir,
		DisableFsyncInterval: true,
	})
	if err != nil {
		t.Fatalf("engine.Open rebuilt: %v", err)
	}
	defer rebuiltEng.Close()

	recovered, _ := newCoordinatedTestStore(t, srv, rebuiltEng, "prod", "writer-dr", 30*time.Second, 0)
	tenants, err := recovered.ListTenants(ctx)
	if err != nil || len(tenants) != 2 || tenants[0] != "tenant-a" || tenants[1] != "tenant-b" {
		t.Fatalf("ListTenants after rebuild = %v, err=%v", tenants, err)
	}

	gA, mA, err := recovered.Load(ctx, "tenant-a")
	if err != nil || gA.Entities.Len() != 5 || mA.Version != 5 {
		t.Fatalf("recovered tenant-a entities=%d version=%d err=%v, want 5 and v5", gA.Entities.Len(), mA.Version, err)
	}
	metaA, err := recovered.GetTenantMetadata(ctx, "tenant-a")
	if err != nil || metaA.Name != "Alpha" {
		t.Fatalf("recovered tenant-a metadata = %+v, err=%v", metaA, err)
	}
	if auditA, err := recovered.AuditIntegrity(ctx, "tenant-a", IntegrityAuditOptions{Deep: true}); err != nil || auditA.Status != "ok" {
		t.Fatalf("AuditIntegrity tenant-a = %+v, err=%v", auditA, err)
	}
	if auditB, err := recovered.AuditIntegrity(ctx, "tenant-b", IntegrityAuditOptions{Deep: true}); err != nil || auditB.Status != "ok" {
		t.Fatalf("AuditIntegrity tenant-b = %+v, err=%v", auditB, err)
	}

	// Subsequent commit must receive a bumped FenceEpoch >= 1001 (+1000 safety margin).
	mNext, err := recovered.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:a-after-dr", Kind: "host"}},
	}, CommitOptions{})
	if err != nil || mNext.WriterFenceEpoch < 1001 {
		t.Fatalf("post-DR Commit manifest = %+v, err=%v, want FenceEpoch >= 1001", mNext, err)
	}
	if violations := srv.conditionalHeaderViolations.Load(); violations != 0 {
		t.Fatalf("S3 conditional header violations = %d, want 0", violations)
	}
}

// TestCoordinatedReaderCacheWatchPushAndLowS3HeadCalls verifies that coord.Watch
// pushes manifest updates directly into ReaderCache so stateless readers see
// new commits within milliseconds (even with a 10m PollInterval) and incur
// zero S3 HeadObject requests for manifest revalidation.
func TestCoordinatedReaderCacheWatchPushAndLowS3HeadCalls(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	srv := newStrictZeroCASS3Server(t, "graphdb-watch-cache")
	eng, err := coordengine.Open(coordengine.Config{Storage: coordengine.StorageMemory})
	if err != nil {
		t.Fatalf("engine.Open: %v", err)
	}
	defer eng.Close()

	writer, _ := newCoordinatedTestStore(t, srv, eng, "prod", "writer-1", 30*time.Second, 0)
	readerStore, _ := newCoordinatedTestStore(t, srv, eng, "prod", "reader-1", 30*time.Second, 0)

	if _, err := writer.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:1", Kind: "host"}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("Commit v1: %v", err)
	}

	// Start ReaderCache with a huge 10-minute TTL so only Watch push can trigger immediate refresh.
	cache := NewReaderCache(readerStore, 10*time.Minute)
	cache.Start(ctx)
	defer cache.Close()

	g1, m1, err := cache.Load(ctx, "tenant-a")
	if err != nil || m1.Version != 1 || g1.Entities.Len() != 1 {
		t.Fatalf("initial cache Load = v%d entities=%d err=%v", m1.Version, g1.Entities.Len(), err)
	}

	// Reset S3 counters and allow Watch subscription goroutine to attach.
	time.Sleep(50 * time.Millisecond)
	srv.resetCounters()

	if _, err := writer.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:2", Kind: "host"}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("Commit v2: %v", err)
	}

	// Wait for Watch event delivery (should take < 50ms).
	deadline := time.Now().Add(2 * time.Second)
	for cache.WatchEventsReceived() == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if cache.WatchEventsReceived() == 0 {
		t.Fatal("ReaderCache did not receive coordinator Watch event")
	}

	// Next cache.Load immediately observes v2 without waiting for the 10-minute TTL,
	// and uses zero S3 HeadObject calls for manifest lookup!
	g2, m2, err := cache.Load(ctx, "tenant-a")
	if err != nil || m2.Version != 2 || g2.Entities.Len() != 2 {
		t.Fatalf("post-watch cache Load = v%d entities=%d err=%v, want v2 and 2 entities", m2.Version, g2.Entities.Len(), err)
	}
	if heads := srv.headRequests.Load(); heads != 0 {
		t.Fatalf("S3 HeadObject requests during watch-driven refresh = %d, want 0", heads)
	}

	// Confirm immutable manifest archive was created on S3 under tenants/tenant-a/manifests/.
	if err := writer.FlushCoordArchive(ctx); err != nil {
		t.Fatalf("FlushCoordArchive: %v", err)
	}
	archives, err := srv.newStore(t).List(ctx, path.Join("prod", "tenants", "tenant-a", "manifests")+"/")
	if err != nil || len(archives) < 2 {
		t.Fatalf("immutable manifest archives = %d, err=%v, want >= 2", len(archives), err)
	}
	if violations := srv.conditionalHeaderViolations.Load(); violations != 0 {
		t.Fatalf("S3 conditional header violations = %d, want 0", violations)
	}
}
