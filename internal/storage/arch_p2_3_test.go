package storage

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/coord/engine"
	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

func TestArch_P2_3_ShadowDRProbeCoordinatedAndS3CASModes(t *testing.T) {
	ctx := context.Background()

	t.Run("CoordinatedModeMeasuresRPOAndDetectsLag", func(t *testing.T) {
		eng, err := engine.Open(engine.Config{Storage: engine.StorageMemory})
		if err != nil {
			t.Fatalf("engine.Open: %v", err)
		}
		defer eng.Close()
		blobs := NewMemoryStore()
		coordObj, err := NewCoordinatedObjectStore(CoordinatedStoreConfig{
			Blobs:  blobs,
			Coord:  eng,
			Prefix: "graphdb",
		})
		if err != nil {
			t.Fatalf("NewCoordinatedObjectStore: %v", err)
		}
		defer coordObj.CloseArchive(ctx)

		store := NewTenantStore(coordObj, "graphdb")
		for _, tid := range []string{"t-dr-a", "t-dr-b"} {
			if _, err := store.Commit(ctx, tid, graph.Mutations{
				UpsertCITypes:  []graph.CIType{{Name: "host"}},
				UpsertEntities: []graph.Entity{{ID: "h:1", Kind: "host"}},
			}, CommitOptions{}); err != nil {
				t.Fatalf("Commit %s: %v", tid, err)
			}
		}
		if err := coordObj.FlushArchive(ctx); err != nil {
			t.Fatalf("FlushArchive: %v", err)
		}

		rep, err := store.RunShadowDRProbe(ctx, ShadowDRProbeOptions{IgnoreCoordSnapshots: true})
		if err != nil {
			t.Fatalf("RunShadowDRProbe: %v", err)
		}
		if rep.Mode != "coordinated" || !rep.Healthy || rep.TotalTenants != 2 || rep.RecoverableTenants != 2 || rep.RPOVersionLagMax != 0 || rep.IntactRatio != 1.0 {
			t.Fatalf("unexpected healthy ShadowDRProbeReport: %+v", rep)
		}
		if last := store.LastShadowDRProbe(); last == nil || !last.Healthy || last.TotalTenants != 2 {
			t.Fatalf("LastShadowDRProbe mismatch: %+v", last)
		}
	})

	t.Run("PureS3CASModeDetectsMissingObjectRef", func(t *testing.T) {
		mem := NewMemoryStore()
		store := NewTenantStore(mem, "graphdb")
		man, err := store.Commit(ctx, "t-s3-dr", graph.Mutations{
			UpsertCITypes:  []graph.CIType{{Name: "host"}},
			UpsertEntities: []graph.Entity{{ID: "h:1", Kind: "host"}},
		}, CommitOptions{})
		if err != nil {
			t.Fatalf("Commit: %v", err)
		}
		okRep, err := store.RunShadowDRProbe(ctx, ShadowDRProbeOptions{})
		if err != nil || okRep.Mode != "s3cas" || !okRep.Healthy || okRep.IntactRatio != 1.0 {
			t.Fatalf("healthy s3cas probe = %+v err=%v", okRep, err)
		}
		// Simulate missing commit object on S3 -> probe MUST report degraded & missing!
		if err := mem.Delete(ctx, man.CommitKeys[0]); err != nil {
			t.Fatalf("delete commit key: %v", err)
		}
		badRep, err := store.RunShadowDRProbe(ctx, ShadowDRProbeOptions{})
		if err != nil {
			t.Fatalf("RunShadowDRProbe degraded: %v", err)
		}
		if badRep.Healthy || badRep.MissingOrStaleTenants != 1 || badRep.IntactRatio != 0.0 {
			t.Fatalf("expected degraded s3cas probe after missing commit, got %+v", badRep)
		}
	})
}

func TestArch_P2_3_PerTenantS3CostAttributionAndLeaseThrashingDetection(t *testing.T) {
	ctx := context.Background()
	mem := NewMemoryStore()
	bc, err := NewImmutableBlockCache(ImmutableBlockCacheConfig{MaxMemBytes: 8 << 20})
	if err != nil {
		t.Fatalf("NewImmutableBlockCache: %v", err)
	}
	cached := NewImmutableCacheObjectStore(mem, bc)
	metered := NewMeteredObjectStore(cached, nil, nil)

	writerA := NewTenantStoreWithOptions(metered, "graphdb", TenantStoreOptions{
		InstanceID: "writer-a",
		LeaseTTL:   5 * time.Second,
	})
	writerB := NewTenantStoreWithOptions(metered, "graphdb", TenantStoreOptions{
		InstanceID: "writer-b",
		LeaseTTL:   5 * time.Second,
	})

	// Commit to two distinct tenants and verify per-tenant S3 API & byte attribution.
	for _, tid := range []string{"tenant-alpha", "tenant-beta"} {
		if _, err := writerA.Commit(ctx, tid, graph.Mutations{
			UpsertCITypes:  []graph.CIType{{Name: "host"}},
			UpsertEntities: []graph.Entity{{ID: "h:1", Kind: "host"}},
		}, CommitOptions{}); err != nil {
			t.Fatalf("Commit %s: %v", tid, err)
		}
	}
	// Writer B tries to write tenant-alpha while writer A holds active lease -> must increment LeaseConflicts!
	if _, err := writerB.Commit(ctx, "tenant-alpha", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "h:2", Kind: "host"}},
	}, CommitOptions{}); !errors.Is(err, ErrLeaseHeld) {
		t.Fatalf("expected ErrLeaseHeld from writerB, got %v", err)
	}

	// Simulate rapid lease handover thrashing on tenant-thrash (>= 5 handovers within 60s).
	now := time.Now().UTC()
	for i := 0; i < 6; i++ {
		prev := fmt.Sprintf("writer-%d", i%2)
		next := fmt.Sprintf("writer-%d", (i+1)%2)
		metered.CostTracker.RecordLeaseAcquire("tenant-thrash", prev, next, now)
	}

	rep := writerA.CostAndLeaseReport()
	if rep.Totals.PutOps == 0 || rep.Totals.BytesWritten == 0 || rep.Totals.TotalAPIOps == 0 {
		t.Fatalf("expected non-zero S3 cost totals, got %+v", rep.Totals)
	}
	if rep.BlockCache == nil {
		t.Fatalf("expected BlockCache stats attached to CostAndLeaseReport")
	}
	if rep.Totals.LeaseConflicts == 0 {
		t.Fatalf("expected LeaseConflicts >= 1, got %+v", rep.Totals)
	}
	if len(rep.ThrashingTenants) != 1 || rep.ThrashingTenants[0] != "tenant-thrash" {
		t.Fatalf("expected ThrashingTenants=[tenant-thrash], got %v", rep.ThrashingTenants)
	}
	seenAlpha, seenBeta := false, false
	for _, ts := range rep.Tenants {
		if ts.TenantID == "tenant-alpha" && ts.PutOps > 0 && ts.BytesWritten > 0 && ts.LeaseConflicts >= 1 {
			seenAlpha = true
		}
		if ts.TenantID == "tenant-beta" && ts.PutOps > 0 && ts.BytesWritten > 0 {
			seenBeta = true
		}
	}
	if !seenAlpha || !seenBeta {
		t.Fatalf("missing per-tenant attribution (alpha=%v beta=%v, tenants=%+v)", seenAlpha, seenBeta, rep.Tenants)
	}
}

func TestCostAttributionSeparatesSharedWALAndDerivedIndexes(t *testing.T) {
	tracker := NewTenantCostTracker()
	tracker.RecordObjectOp("put_conditional", "db/wal/writers/w/segments/s.wal", 0, 100)
	tracker.RecordObjectOp("put_conditional", "db/tenants/app/commits/segments/s", 0, 10)
	tracker.RecordObjectOp("put", "db/tenants/app/extensions/v1.1/reverse-index/v1/b", 0, 20)
	tracker.RecordObjectOp("put", "db/tenants/app/indexes/pages/c", 0, 30)
	tenants, total, _ := tracker.Snapshot(time.Now())
	if len(tenants) != 2 || total.WriteGroups["wal"] != (ObjectWriteStats{1, 100}) || total.WriteGroups["index"] != (ObjectWriteStats{2, 50}) || total.WriteGroups["commit"] != (ObjectWriteStats{1, 10}) || total.PutOps != 4 || total.BytesWritten != 160 {
		t.Fatalf("tenants=%+v total=%+v", tenants, total)
	}
}
