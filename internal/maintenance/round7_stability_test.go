package maintenance

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"github.com/SamuelSupe/graphdb/v3/internal/storage"
)

// TestProp_Round7_MaintenanceSkipsRemoteOwnedTenantInCandidateGCDiscoverAndContinue verifies P1-R7-25:
//  1. runIndexCandidateGCTenant skips tenants owned by another writer without acquiring/churning leases.
//  2. indexCandidateGCSchedule.finish backs off "owned_by_other_writer" instead of hot-looping.
//  3. discoverGC skips remote-owned tenants and forgets stale local GC cursors.
//  4. continueGC forgets stale cursors on remote-owned tenants and advances to the next locally-owned tenant.
func TestProp_Round7_MaintenanceSkipsRemoteOwnedTenantInCandidateGCDiscoverAndContinue(t *testing.T) {
	ctx := context.Background()
	mem := storage.NewMemoryStore()

	writerA := storage.NewTenantStore(mem, "prod-r7")
	writerA.InstanceID = "writer-a"
	writerA.LeaseTTL = 30 * time.Second

	writerB := storage.NewTenantStore(mem, "prod-r7")
	writerB.InstanceID = "writer-b"
	writerB.LeaseTTL = 30 * time.Second

	// Writer A owns tenant-a; Writer B owns tenant-b.
	if _, err := writerA.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}},
	}, storage.CommitOptions{}); err != nil {
		t.Fatalf("writerA commit tenant-a: %v", err)
	}
	if _, err := writerB.Commit(ctx, "tenant-b", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:b", Kind: "host"}},
	}, storage.CommitOptions{}); err != nil {
		t.Fatalf("writerB commit tenant-b: %v", err)
	}
	leaseBefore, err := writerA.GetWriterLease(ctx, "tenant-a")
	if err != nil {
		t.Fatalf("GetWriterLease tenant-a: %v", err)
	}

	var bCompleted atomic.Int32
	runnerB := &Runner{
		Store: writerB,
		Audit: func(event, tenant string, _ error, _ map[string]any) {
			if event == "maintenance_gc_completed" && tenant == "tenant-b" {
				bCompleted.Add(1)
			}
		},
	}

	// 1. runIndexCandidateGCTenant on writerB for tenant-a must skip cleanly without lease churn.
	_, candErr, skipped := runnerB.runIndexCandidateGCTenant(ctx, "tenant-a")
	if candErr != nil || skipped != "owned_by_other_writer" {
		t.Fatalf("runIndexCandidateGCTenant(tenant-a) err=%v skipped=%q, want nil / owned_by_other_writer", candErr, skipped)
	}
	leaseAfter, err := writerA.GetWriterLease(ctx, "tenant-a")
	if err != nil {
		t.Fatalf("GetWriterLease after candidate GC: %v", err)
	}
	if leaseAfter.OwnerID != "writer-a" || leaseAfter.FenceEpoch != leaseBefore.FenceEpoch {
		t.Fatalf("candidate GC churned remote writer lease: before=%+v after=%+v", leaseBefore, leaseAfter)
	}

	// 2. indexCandidateGCSchedule.finish must back off owned_by_other_writer (not delete retry).
	sched := indexCandidateGCSchedule{running: map[string]bool{"tenant-a": true}}
	now := time.Now()
	sched.finish("tenant-a", now, storage.IndexCandidateGCReport{Pending: 1}, nil, "owned_by_other_writer")
	retryEntry, hasRetry := sched.retry["tenant-a"]
	if !hasRetry || !retryEntry.at.After(now) {
		t.Fatalf("expected backoff retry entry for owned_by_other_writer, got hasRetry=%v entry=%+v", hasRetry, retryEntry)
	}

	// 3. discoverGC must forget stale cursor for remote-owned tenant-a.
	runnerB.maintenance.mu.Lock()
	runnerB.maintenance.gcCursor = map[string]string{"tenant-a": "stale-cursor"}
	runnerB.maintenance.mu.Unlock()
	runnerB.discoverGC(ctx)
	if got := runnerB.gcCursor("tenant-a"); got != "" {
		t.Fatalf("discoverGC failed to clear stale cursor for remote-owned tenant-a: %q", got)
	}

	// 4. continueGC must forget stale cursor for tenant-a and advance to tenant-b in the SAME tick.
	bCompleted.Store(0)
	runnerB.maintenance.mu.Lock()
	runnerB.maintenance.gcCursor = map[string]string{
		"tenant-a": "stale-cursor-a",
		"tenant-b": "cursor-b",
	}
	runnerB.maintenance.mu.Unlock()
	offset := 0
	runnerB.continueGC(ctx, &offset)
	if got := runnerB.gcCursor("tenant-a"); got != "" {
		t.Fatalf("continueGC did not forget stale cursor for remote-owned tenant-a: %q", got)
	}
	if bCompleted.Load() != 1 {
		t.Fatalf("continueGC did not advance to locally-owned tenant-b in same tick: completed=%d", bCompleted.Load())
	}
}
