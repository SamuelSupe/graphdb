package storage

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

func TestS3WriterLeaseContentionAndStatelessTTLFailover(t *testing.T) {
	ctx := context.Background()
	srv := newFakeS3Server(t, "graphdb-lease-failover", false)

	writerA := NewTenantStoreWithOptions(srv.newStore(t), "prod", TenantStoreOptions{
		InstanceID: "writer-pod-a",
		LeaseTTL:   220 * time.Millisecond,
	})
	writerB := NewTenantStoreWithOptions(srv.newStore(t), "prod", TenantStoreOptions{
		InstanceID: "writer-pod-b",
		LeaseTTL:   220 * time.Millisecond,
	})
	defer writerA.StopBackground()
	defer writerB.StopBackground()

	// Writer A acquires initial lease (epoch 1) and commits version 1.
	m1, err := writerA.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:1", Kind: "host", Fields: graph.Fields{"writer": "a"}}},
	}, CommitOptions{})
	if err != nil {
		t.Fatalf("writerA initial commit: %v", err)
	}
	if m1.Version != 1 {
		t.Fatalf("writerA commit manifest = %+v, want version=1", m1)
	}
	lease1, err := writerA.GetWriterLease(ctx, "tenant-a")
	if err != nil || lease1.FenceEpoch != 1 || lease1.OwnerID != "writer-pod-a" {
		t.Fatalf("writerA initial lease = %+v, err=%v, want epoch=1 owner=writer-pod-a", lease1, err)
	}

	// Capture a bound fence context on writer A before it stalls.
	staleBoundCtx, err := writerA.acquireAndBindWriterFence(ctx, "tenant-a")
	if err != nil {
		t.Fatalf("bind writerA fence: %v", err)
	}

	// While writer A's lease is unexpired, writer B must be rejected with ErrLeaseHeld.
	if _, err := writerB.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:contend", Kind: "host"}},
	}, CommitOptions{}); !errors.Is(err, ErrLeaseHeld) {
		t.Fatalf("writerB commit during active lease err = %v, want ErrLeaseHeld", err)
	}

	// Simulate writer A pod stall/crash past LeaseTTL without renewal.
	time.Sleep(260 * time.Millisecond)

	// Stateless writer B takes over seamlessly with incremented FenceEpoch (2).
	m2, err := writerB.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:2", Kind: "host", Fields: graph.Fields{"writer": "b"}}},
	}, CommitOptions{})
	if err != nil {
		t.Fatalf("writerB failover commit: %v", err)
	}
	if m2.Version != 2 || m2.WriterFenceEpoch != 2 {
		t.Fatalf("writerB failover manifest = %+v, want version=2 epoch=2", m2)
	}

	// Stale writer A waking up with its old bound fence or trying to commit must be fenced out.
	if err := writerA.acquireWriterLease(staleBoundCtx, "tenant-a"); !errors.Is(err, ErrLeaseHeld) {
		t.Fatalf("stale bound writerA fence err = %v, want ErrLeaseHeld", err)
	}
	if _, err := writerA.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:zombie", Kind: "host"}},
	}, CommitOptions{}); !errors.Is(err, ErrLeaseHeld) {
		t.Fatalf("zombie writerA commit err = %v, want ErrLeaseHeld", err)
	}

	// Cold reader sees both version 1 and version 2 cleanly from S3 without zombie writes.
	reader := NewTenantStore(srv.newStore(t), "prod")
	g, head, err := reader.Load(ctx, "tenant-a")
	if err != nil {
		t.Fatalf("reader Load: %v", err)
	}
	if head.Version != 2 || g.Entities.Len() != 2 {
		t.Fatalf("loaded graph version=%d entities=%d, want 2 and 2", head.Version, g.Entities.Len())
	}
	if _, zombie := g.GetEntity("host:zombie"); zombie {
		t.Fatal("zombie writerA entity leaked into S3 state")
	}
}

func TestS3WriterLeaseBackgroundRenewalAndGracefulHandover(t *testing.T) {
	ctx := context.Background()
	srv := newFakeS3Server(t, "graphdb-lease-renew", false)

	writerA := NewTenantStoreWithOptions(srv.newStore(t), "prod", TenantStoreOptions{
		InstanceID: "writer-pod-a",
		LeaseTTL:   180 * time.Millisecond,
	})
	writerA.StartLeaseRenewal(ctx)
	defer writerA.StopBackground()

	writerB := NewTenantStoreWithOptions(srv.newStore(t), "prod", TenantStoreOptions{
		InstanceID: "writer-pod-b",
		LeaseTTL:   180 * time.Millisecond,
	})
	defer writerB.StopBackground()

	if _, err := writerA.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:1", Kind: "host"}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("writerA commit: %v", err)
	}

	// Wait >2x initial LeaseTTL while background renewal keeps writerA's lease alive on S3.
	time.Sleep(420 * time.Millisecond)

	if _, err := writerB.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:blocked", Kind: "host"}},
	}, CommitOptions{}); !errors.Is(err, ErrLeaseHeld) {
		t.Fatalf("writerB took over despite active background lease renewal: err=%v", err)
	}

	// Graceful rolling shutdown: stop background renewal and release held leases.
	writerA.StopBackground()
	writerA.ReleaseHeldWriterLeases(ctx)

	// Writer B can immediately take over without waiting for the 180ms TTL!
	m2, err := writerB.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:2", Kind: "host"}},
	}, CommitOptions{})
	if err != nil {
		t.Fatalf("writerB immediate takeover after graceful release: %v", err)
	}
	if m2.Version != 2 || m2.WriterFenceEpoch != 2 {
		t.Fatalf("writerB manifest after handover = %+v, want version=2 epoch=2", m2)
	}
}

func TestS3WriterLeaseHandoverAfterUnacknowledgedRenewal(t *testing.T) {
	ctx := context.Background()
	srv := newFakeS3Server(t, "graphdb-lease-renew-lost-response", false)
	objects := srv.newStore(t)
	writerA := NewTenantStoreWithOptions(objects, "prod", TenantStoreOptions{InstanceID: "writer-a", LeaseTTL: time.Minute})
	defer writerA.StopBackground()
	writerB := NewTenantStoreWithOptions(srv.newStore(t), "prod", TenantStoreOptions{InstanceID: "writer-b", LeaseTTL: time.Minute})
	defer writerB.StopBackground()

	for _, tc := range []struct {
		name   string
		change func(*WriterLease)
	}{
		{"renewed", nil},
		{"owner", func(l *WriterLease) { l.OwnerID = "writer-c" }},
		{"token", func(l *WriterLease) { l.FenceToken += "-new" }},
		{"epoch", func(l *WriterLease) { l.FenceEpoch++ }},
		{"tenant", func(l *WriterLease) { l.TenantID = "tenant-other" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tenantID := "tenant-" + tc.name
			key := writerA.writerLeaseKey(tenantID)
			if err := writerA.acquireWriterLease(ctx, tenantID); err != nil {
				t.Fatal(err)
			}
			lease, meta, err := writerA.getWriterLease(ctx, tenantID, key)
			if err != nil {
				t.Fatal(err)
			}
			// A shutdown can cancel a renewal response after S3 applied its PUT,
			// leaving the old ETag in the local cache.
			lease.ExpiresAt = lease.ExpiresAt.Add(time.Second)
			if tc.change != nil {
				tc.change(&lease)
			}
			remote, err := writerA.putLease(ctx, key, lease, meta)
			if err != nil {
				t.Fatal(err)
			}
			writerA.ReleaseHeldWriterLeases(ctx)
			if tc.change != nil {
				if current, err := objectMeta(ctx, objects, key); err != nil || current.ETag != remote.ETag {
					t.Fatalf("release overwrote a different lease: current=%+v remote=%+v err=%v", current, remote, err)
				}
				return
			}
			if err := writerB.acquireWriterLease(ctx, tenantID); err != nil {
				t.Fatalf("immediate takeover after unacknowledged renewal: %v", err)
			}
			if current, err := writerB.GetWriterLease(ctx, tenantID); err != nil || current.OwnerID != writerB.InstanceID || current.FenceEpoch != lease.FenceEpoch+1 {
				t.Fatalf("lease after handover = %+v, err=%v", current, err)
			}
		})
	}
}

func TestS3WriterLeaseParallelMultiTenantRenewalAndHandover(t *testing.T) {
	ctx := context.Background()
	srv := newFakeS3Server(t, "graphdb-lease-parallel", false)

	writerA := NewTenantStoreWithOptions(srv.newStore(t), "prod", TenantStoreOptions{
		InstanceID: "writer-pod-a",
		LeaseTTL:   220 * time.Millisecond,
	})
	writerA.StartLeaseRenewal(ctx)
	defer writerA.StopBackground()

	writerB := NewTenantStoreWithOptions(srv.newStore(t), "prod", TenantStoreOptions{
		InstanceID: "writer-pod-b",
		LeaseTTL:   220 * time.Millisecond,
	})
	defer writerB.StopBackground()

	const tenantCount = 12 // > writerLeaseBatchConcurrency (8)
	tenants := make([]string, tenantCount)
	for i := range tenantCount {
		tenantID := fmt.Sprintf("tenant-%02d", i)
		tenants[i] = tenantID
		if _, err := writerA.Commit(ctx, tenantID, graph.Mutations{
			UpsertEntities: []graph.Entity{{ID: fmt.Sprintf("host:%02d-a", i), Kind: "host"}},
		}, CommitOptions{}); err != nil {
			t.Fatalf("writerA commit %s: %v", tenantID, err)
		}
	}

	// Wait past LeaseTTL while parallel background renewal keeps all 12 leases alive.
	time.Sleep(340 * time.Millisecond)

	for _, tenantID := range []string{tenants[0], tenants[7], tenants[tenantCount-1]} {
		if _, err := writerB.Commit(ctx, tenantID, graph.Mutations{
			UpsertEntities: []graph.Entity{{ID: "host:blocked", Kind: "host"}},
		}, CommitOptions{}); !errors.Is(err, ErrLeaseHeld) {
			t.Fatalf("writerB stole %s despite active parallel renewal: err=%v", tenantID, err)
		}
	}

	// Gracefully stop background renewal and release all 12 leases concurrently.
	writerA.StopBackground()
	writerA.ReleaseHeldWriterLeases(ctx)

	// Writer B must immediately take over every tenant without waiting for TTL.
	for i, tenantID := range tenants {
		m, err := writerB.Commit(ctx, tenantID, graph.Mutations{
			UpsertEntities: []graph.Entity{{ID: fmt.Sprintf("host:%02d-b", i), Kind: "host"}},
		}, CommitOptions{})
		if err != nil {
			t.Fatalf("writerB immediate takeover for %s: %v", tenantID, err)
		}
		if m.Version != 2 || m.WriterFenceEpoch != 2 {
			t.Fatalf("writerB manifest for %s = %+v, want version=2 epoch=2", tenantID, m)
		}
	}
}
