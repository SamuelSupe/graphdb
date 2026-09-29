package storage

import (
	"context"
	"testing"
	"time"
)

func TestIngestRejectsMaintenanceBeforeWaitingForTenantLock(t *testing.T) {
	for _, kind := range []string{"index", "gc"} {
		t.Run(kind, func(t *testing.T) {
			ctx := context.Background()
			store := NewTenantStore(NewMemoryStore(), "test")
			store.Backpressure = NewWritePressure(BackpressureConfig{})
			if _, err := store.InitTenant(ctx, "a"); err != nil {
				t.Fatal(err)
			}
			now := time.Now().UTC()
			reason := "index_rebuild_running"
			if kind == "index" {
				if err := store.saveIndexTask(ctx, IndexTask{ID: "index", TenantID: "a", Type: "rebuild", Status: "running", StartedAt: now, UpdatedAt: now}); err != nil {
					t.Fatal(err)
				}
			} else {
				reason = "gc_running"
				if err := store.saveTask(ctx, Task{ID: "gc", TenantID: "a", Type: TaskTypeGC, Status: "running", StartedAt: now, UpdatedAt: now}); err != nil {
					t.Fatal(err)
				}
			}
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
		})
	}
}
