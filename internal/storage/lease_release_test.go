package storage

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestReleaseOwnedWriterLeasesAllowsImmediateTakeover(t *testing.T) {
	ctx := context.Background()
	objects := NewMemoryStore()
	owner := NewTenantStore(objects, "test")
	owner.InstanceID = "writer-a"
	owner.LeaseTTL = time.Hour
	if err := owner.acquireWriterLease(ctx, "tenant-a"); err != nil {
		t.Fatalf("acquire owner lease: %v", err)
	}
	before, err := owner.GetWriterLease(ctx, "tenant-a")
	if err != nil {
		t.Fatalf("get owner lease: %v", err)
	}

	replacement := NewTenantStore(objects, "test")
	replacement.InstanceID = "writer-b"
	replacement.LeaseTTL = time.Hour
	if err := replacement.acquireWriterLease(ctx, "tenant-a"); !errors.Is(err, ErrLeaseHeld) {
		t.Fatalf("replacement acquire before release = %v, want lease held", err)
	}

	report, err := owner.ReleaseOwnedWriterLeases(ctx)
	if err != nil {
		t.Fatalf("release owner leases: %v", err)
	}
	if report.Candidates != 1 || report.Attempted != 1 || report.Released != 1 || report.Failed != 0 {
		t.Fatalf("release report = %#v", report)
	}
	retired, err := owner.GetWriterLease(ctx, "tenant-a")
	if err != nil {
		t.Fatalf("get retired lease: %v", err)
	}
	if retired.OwnerID != "" || !retired.ExpiresAt.Before(time.Now().UTC()) || retired.FenceEpoch != before.FenceEpoch {
		t.Fatalf("retired lease = %#v, before = %#v", retired, before)
	}

	if err := replacement.acquireWriterLease(ctx, "tenant-a"); err != nil {
		t.Fatalf("replacement acquire after release: %v", err)
	}
	after, err := replacement.GetWriterLease(ctx, "tenant-a")
	if err != nil {
		t.Fatalf("get replacement lease: %v", err)
	}
	if after.OwnerID != replacement.InstanceID || after.FenceEpoch != before.FenceEpoch+1 || after.FenceToken == before.FenceToken {
		t.Fatalf("replacement lease = %#v, before = %#v", after, before)
	}
}

func TestReleaseOwnedWriterLeasesDoesNotOverwriteChangedFence(t *testing.T) {
	ctx := context.Background()
	objects := NewMemoryStore()
	stale := NewTenantStore(objects, "test")
	stale.InstanceID = "writer-a"
	if err := stale.acquireWriterLease(ctx, "tenant-a"); err != nil {
		t.Fatalf("acquire stale lease: %v", err)
	}
	if err := expireWriterLeaseForTakeover(ctx, objects, "tenant-a"); err != nil {
		t.Fatalf("expire stale lease: %v", err)
	}

	current := NewTenantStore(objects, "test")
	current.InstanceID = "writer-b"
	if err := current.acquireWriterLease(ctx, "tenant-a"); err != nil {
		t.Fatalf("acquire current lease: %v", err)
	}
	currentLease, err := current.GetWriterLease(ctx, "tenant-a")
	if err != nil {
		t.Fatalf("get current lease: %v", err)
	}

	report, err := stale.ReleaseOwnedWriterLeases(ctx)
	if err != nil {
		t.Fatalf("release stale leases: %v", err)
	}
	if report.SkippedChanged != 1 || report.Released != 0 || report.Failed != 0 {
		t.Fatalf("release report = %#v", report)
	}
	after, err := current.GetWriterLease(ctx, "tenant-a")
	if err != nil {
		t.Fatalf("get lease after stale release: %v", err)
	}
	if !sameWriterLeaseFence(after, currentLease) || !after.ExpiresAt.Equal(currentLease.ExpiresAt) {
		t.Fatalf("lease changed by stale release: after=%#v current=%#v", after, currentLease)
	}
}

func TestReleaseOwnedWriterLeasesSkipsTenantWithActiveTask(t *testing.T) {
	ctx := context.Background()
	store := NewTenantStore(NewMemoryStore(), "test")
	store.InstanceID = "writer-a"
	if err := store.acquireWriterLease(ctx, "tenant-a"); err != nil {
		t.Fatalf("acquire lease: %v", err)
	}
	store.taskMu.Lock()
	store.taskActive[taskActiveKey("tenant-a", TaskTypeCompact)] = Task{ID: "task-a", TenantID: "tenant-a", Type: TaskTypeCompact}
	store.taskMu.Unlock()

	report, err := store.ReleaseOwnedWriterLeases(ctx)
	if err != nil {
		t.Fatalf("release leases: %v", err)
	}
	if report.SkippedActiveTasks != 1 || report.Released != 0 || report.Failed != 0 {
		t.Fatalf("release report = %#v", report)
	}
	lease, err := store.GetWriterLease(ctx, "tenant-a")
	if err != nil {
		t.Fatalf("get lease: %v", err)
	}
	if lease.OwnerID != store.InstanceID {
		t.Fatalf("active task lease owner = %q, want %q", lease.OwnerID, store.InstanceID)
	}
}
