package storage

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"path"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/coord"
	coordengine "github.com/SamuelSupe/graphdb/v3/internal/coord/engine"
	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

// TestProp_CoordinatedStoreNoPhantomManifestResurrectionOnDR turns Bug #4 into
// a property test: rejected CAS conflicts & fenced zombie PutConditional writes
// on manifest.parquet MUST NEVER pollute S3 tenants/*/manifests/ or be
// resurrected by RebuildCoordFromS3.
func TestProp_CoordinatedStoreNoPhantomManifestResurrectionOnDR(t *testing.T) {
	ctx := context.Background()
	srv := newStrictZeroCASS3Server(t, "graphdb-prop-phantom")

	eng, err := coordengine.Open(coordengine.Config{Storage: coordengine.StorageLocal, DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	writerA, coordA := newCoordinatedTestStore(t, srv, eng, "prod", "writer-a", 120*time.Millisecond, 0)
	writerB, _ := newCoordinatedTestStore(t, srv, eng, "prod", "writer-b", 30*time.Second, 0)

	if _, err := writerA.CreateTenant(ctx, "tenant-a", TenantCreateOptions{Name: "PropA"}); err != nil {
		t.Fatal(err)
	}
	if _, err := writerA.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:committed-1", Kind: "host"}},
	}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	staleCtx, err := writerA.acquireAndBindWriterFence(ctx, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	committedManifest, committedMeta, err := writerA.readManifest(ctx, "tenant-a", false)
	if err != nil {
		t.Fatal(err)
	}

	// Let Writer A lease expire and Writer B take over (still at version 1, epoch 2).
	time.Sleep(160 * time.Millisecond)
	if err := writerB.acquireWriterLease(ctx, "tenant-a"); err != nil {
		t.Fatalf("writerB takeover: %v", err)
	}

	// Construct a forged/uncommitted v99 manifest (referencing existing commit keys so
	// manifestReferencesIntact WOULD consider it valid if it ever reached S3 manifests/!).
	phantom := committedManifest
	phantom.Version = 99
	phantomBytes, err := marshalParquetManifest(ctx, phantom)
	if err != nil {
		t.Fatal(err)
	}

	// Attempt 1: Stale fenced zombie PutConditional -> MUST fail and MUST NOT archive to S3.
	if _, err := coordA.PutConditional(staleCtx, writerA.manifestKey("tenant-a"), phantomBytes, PutCondition{IfMatch: committedMeta.ETag}); !errors.Is(err, coord.ErrLeaseFenced) {
		t.Fatalf("zombie PutConditional err=%v, want ErrLeaseFenced", err)
	}
	// Attempt 2: Wrong-ETag CAS conflict PutConditional -> MUST fail and MUST NOT archive to S3.
	if _, err := coordA.PutConditional(ctx, writerA.manifestKey("tenant-a"), phantomBytes, PutCondition{IfMatch: "rev-00000000000000099999"}); !errors.Is(err, ErrConflict) {
		t.Fatalf("conflicting PutConditional err=%v, want ErrConflict", err)
	}
	_ = coordA.FlushArchive(ctx)
	_ = eng.Close()

	// Wipe coordinator completely and rebuild strictly from S3 immutable objects.
	rebuiltDir := t.TempDir()
	rawS3 := newZeroCASS3Store(t, srv)
	report, err := RebuildCoordFromS3(ctx, CoordRebuildOptions{
		Blobs: rawS3, Prefix: "prod", DataDir: rebuiltDir, IgnoreCoordSnapshots: true,
	})
	if err != nil {
		t.Fatalf("RebuildCoordFromS3: %v", err)
	}
	if len(report.Tenants) != 1 || report.Tenants[0].Version != 1 {
		t.Fatalf("PHANTOM COMMIT RESURRECTED! rebuilt report = %+v, want version=1", report)
	}

	// Also verify no v99 archive exists anywhere under tenants/tenant-a/manifests/.
	archives, err := rawS3.List(ctx, path.Join("prod", "tenants", "tenant-a", "manifests")+"/")
	if err != nil {
		t.Fatal(err)
	}
	for _, a := range archives {
		raw, _ := rawS3.Get(ctx, a.Key)
		if m, err := decodeParquetManifest(ctx, raw); err == nil && m.Version == 99 {
			t.Fatalf("uncommitted phantom manifest v99 was archived to S3: %s", a.Key)
		}
	}
	if srv.conditionalHeaderViolations.Load() != 0 {
		t.Fatalf("zero-CAS violation count = %d", srv.conditionalHeaderViolations.Load())
	}
}

// TestProp_CoordinatedStoreWriterLeaseSingleSourceOfTruth turns Bug #5 into a
// property test verifying Read-Your-Own-Writes consistency between direct
// ObjectStore operations on writer-lease.parquet and native coord.GetLease.
func TestProp_CoordinatedStoreWriterLeaseSingleSourceOfTruth(t *testing.T) {
	ctx := context.Background()
	srv := newStrictZeroCASS3Server(t, "graphdb-prop-lease-sot")
	eng, err := coordengine.Open(coordengine.Config{Storage: coordengine.StorageMemory})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	store, coordinated := newCoordinatedTestStore(t, srv, eng, "prod", "w-init", 30*time.Second, 0)
	leaseKey := store.writerLeaseKey("tenant-a")
	ns := coord.TenantLeaseNamespace("prod", "tenant-a")
	rng := rand.New(rand.NewPCG(0x507, 0x1EA5E))
	owners := []string{"w1", "w2", "w3"}
	var maxEpoch int64

	for step := range 40 {
		owner := owners[rng.IntN(len(owners))]
		wl := WriterLease{
			TenantID:   "tenant-a",
			OwnerID:    owner,
			FenceEpoch: maxEpoch + 1,
			UpdatedAt:  time.Now().UTC(),
			ExpiresAt:  time.Now().UTC().Add(time.Minute),
		}
		if rng.IntN(3) == 0 {
			wl.OwnerID = "" // retire in place
			wl.ExpiresAt = time.Now().UTC().Add(-time.Second)
		}
		raw, err := marshalParquetWriterLease(ctx, wl)
		if err != nil {
			t.Fatal(err)
		}

		meta, err := coordinated.PutConditional(ctx, leaseKey, raw, PutCondition{})
		if err != nil {
			if !errors.Is(err, ErrLeaseHeld) {
				t.Fatalf("step %d: unexpected PutConditional error: %v", step, err)
			}
			continue
		}

		// Read back via BOTH ObjectStore.GetWithMeta AND coord.GetLease: MUST agree!
		gotBytes, gotMeta, err := coordinated.GetWithMeta(ctx, leaseKey)
		if err != nil {
			t.Fatalf("step %d: GetWithMeta after Put: %v", step, err)
		}
		gotWL, err := decodeParquetWriterLease(ctx, gotBytes)
		if err != nil {
			t.Fatalf("step %d: decodeParquetWriterLease: %v", step, err)
		}
		native, err := eng.GetLease(ctx, ns)
		if err != nil {
			t.Fatalf("step %d: native GetLease: %v", step, err)
		}
		if gotWL.OwnerID != native.OwnerID || gotWL.FenceEpoch != native.FenceEpoch || gotWL.FenceToken != native.FenceToken || gotMeta.ETag != meta.ETag {
			t.Fatalf("step %d: RYOW mismatch! obj=%+v (etag=%q) native=%+v (putEtag=%q)", step, gotWL, gotMeta.ETag, native, meta.ETag)
		}
		if native.FenceEpoch < maxEpoch {
			t.Fatalf("step %d: epoch regressed %d < %d", step, native.FenceEpoch, maxEpoch)
		}
		maxEpoch = native.FenceEpoch
	}
}

// TestProp_CoordRebuildDeterministicLatestArchiveSelection turns Bug #10
// (manifest archive tie-breaking across same-version compactions & fence bumps)
// into a randomized property test.
func TestProp_CoordRebuildDeterministicLatestArchiveSelection(t *testing.T) {
	ctx := context.Background()
	for trial := range 5 {
		srv := newStrictZeroCASS3Server(t, fmt.Sprintf("graphdb-prop-rebuild-%d", trial))
		eng, err := coordengine.Open(coordengine.Config{Storage: coordengine.StorageMemory})
		if err != nil {
			t.Fatal(err)
		}
		writer, _ := newCoordinatedTestStore(t, srv, eng, "prod", "writer-1", 30*time.Second, 0)
		if _, err := writer.CreateTenant(ctx, "t1", TenantCreateOptions{Name: fmt.Sprintf("T-%d", trial)}); err != nil {
			t.Fatal(err)
		}
		commits := 1 + trial
		for i := 1; i <= commits; i++ {
			if _, err := writer.Commit(ctx, "t1", graph.Mutations{
				UpsertEntities: []graph.Entity{{ID: fmt.Sprintf("host:%d", i), Kind: "host"}},
			}, CommitOptions{}); err != nil {
				t.Fatal(err)
			}
		}
		// Compact + RebuildIndexes at the SAME logical version (creates multiple same-version archives!).
		if _, err := writer.Compact(ctx, "t1"); err != nil {
			t.Fatal(err)
		}
		if _, err := writer.RebuildIndexes(ctx, "t1"); err != nil {
			t.Fatal(err)
		}
		_ = writer.FlushCoordArchive(ctx)
		_ = eng.Close()

		rebuiltDir := t.TempDir()
		rawS3 := newZeroCASS3Store(t, srv)
		if _, err := RebuildCoordFromS3(ctx, CoordRebuildOptions{
			Blobs: rawS3, Prefix: "prod", DataDir: rebuiltDir, IgnoreCoordSnapshots: true,
		}); err != nil {
			t.Fatalf("trial %d: RebuildCoordFromS3: %v", trial, err)
		}
		rebuiltEng, err := coordengine.Open(coordengine.Config{Storage: coordengine.StorageLocal, DataDir: rebuiltDir})
		if err != nil {
			t.Fatal(err)
		}
		recovered, _ := newCoordinatedTestStore(t, srv, rebuiltEng, "prod", "writer-dr", 30*time.Second, 0)
		audit, err := recovered.AuditIntegrity(ctx, "t1", IntegrityAuditOptions{Deep: true})
		_ = rebuiltEng.Close()
		if err != nil || audit.Status != "ok" || audit.ManifestVersion != int64(commits) || audit.SnapshotVersion != int64(commits) {
			t.Fatalf("trial %d: deterministic archive selection failed: audit=%+v err=%v", trial, audit, err)
		}
	}
}

// TestProp_ReaderCacheWatchAlwaysInvalidatesStaleEntry turns Bug #6 into a
// multi-version property test ensuring every Watch event causes immediate
// visibility of the newest commit with zero S3 HeadObject polling.
func TestProp_ReaderCacheWatchAlwaysInvalidatesStaleEntry(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	srv := newStrictZeroCASS3Server(t, "graphdb-prop-watch-cache")
	eng, err := coordengine.Open(coordengine.Config{Storage: coordengine.StorageMemory})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	writer, _ := newCoordinatedTestStore(t, srv, eng, "prod", "w1", 30*time.Second, 0)
	reader, _ := newCoordinatedTestStore(t, srv, eng, "prod", "r1", 30*time.Second, 0)
	cache := NewReaderCache(reader, 10*time.Minute)
	cache.Start(ctx)
	defer cache.Close()
	time.Sleep(30 * time.Millisecond)

	for ver := 1; ver <= 8; ver++ {
		prevEvents := cache.WatchEventsReceived()
		if _, err := writer.Commit(ctx, "tenant-a", graph.Mutations{
			UpsertEntities: []graph.Entity{{ID: fmt.Sprintf("host:%d", ver), Kind: "host"}},
		}, CommitOptions{}); err != nil {
			t.Fatalf("Commit v%d: %v", ver, err)
		}
		deadline := time.Now().Add(2 * time.Second)
		for cache.WatchEventsReceived() <= prevEvents && time.Now().Before(deadline) {
			time.Sleep(5 * time.Millisecond)
		}
		srv.resetCounters()
		g, m, err := cache.Load(ctx, "tenant-a")
		if err != nil || m.Version != int64(ver) || g.Entities.Len() != ver {
			t.Fatalf("v%d: Watch-invalidated Load = v%d entities=%d err=%v", ver, m.Version, g.Entities.Len(), err)
		}
		if srv.headRequests.Load() != 0 {
			t.Fatalf("v%d: S3 HeadObject = %d, want 0", ver, srv.headRequests.Load())
		}
	}
}
