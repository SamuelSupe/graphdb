package storage

import (
	"context"
	"testing"
	"time"
)

func seedOrphanIndexTask(t *testing.T, store *TenantStore) IndexTask {
	t.Helper()
	ctx := context.Background()
	store.InstanceID = "graphdb-0"
	store.Backpressure = NewWritePressure(BackpressureConfig{})
	if _, err := store.InitTenant(ctx, "tenant-a"); err != nil {
		t.Fatal(err)
	}
	if err := store.acquireWriterLease(ctx, "tenant-a"); err != nil {
		t.Fatal(err)
	}
	old := time.Now().UTC().Add(-time.Hour)
	task := IndexTask{
		ID: "orphan-index-task", TenantID: "tenant-a", Type: "rebuild",
		Status: "running", Phase: "cleanup", OwnerID: store.InstanceID,
		StartedAt: old, UpdatedAt: old, FinishedAt: old, CatalogVersion: 1141,
	}
	if err := store.saveIndexTask(ctx, task); err != nil {
		t.Fatal(err)
	}
	return task
}
