package storage

import (
	"context"
	"testing"
	"time"
)

func TestIngestRejectsMaintenanceBeforeWaitingForTenantLock(t *testing.T) {
	// GC now yields read views between batches and is not a blanket write gate.
	// This regression covers an index task that still blocks the in-memory backend.
	ctx := context.Background()
	store := NewTenantStore(NewMemoryStore(), "test")
	store.Backpressure = NewWritePressure(BackpressureConfig{})
	if _, err := store.InitTenant(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	reason, taskType := "index_rebuild_running", TaskTypeIndexRebuild
	// The new task runtime owns active task state; legacy task files alone
	// are not evidence that a task currently holds execution capacity.
	store.taskActive[taskActiveKey("a", taskType)] = Task{ID: "index", TenantID: "a", Type: taskType, Status: "running", StartedAt: now, UpdatedAt: now}
	unlock, err := store.lockTenantMaintenance(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	defer unlock()
	attempt, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	_, err = store.IngestDurableBatch(attempt, "a", []IngestBatchEntry{{Request: ingestEntityRequest("blocked", "host:a")}})
	assertBackpressureReason(t, err, reason)
	// The barrier is tenant-specific, not a global stop-the-world gate.
	if _, err := store.IngestDurableBatch(ctx, "b", []IngestBatchEntry{{Request: ingestEntityRequest("free", "host:b")}}); err != nil {
		t.Fatal(err)
	}
}
