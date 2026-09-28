package storage

import (
	"context"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
)

func TestIndexGapRequestsBackgroundRepair(t *testing.T) {
	ctx := context.Background()
	store := NewTenantStore(NewMemoryStore(), "test")
	if _, err := store.Commit(ctx, "a", indexMutations(), CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.RebuildIndexes(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	for hint, ok := store.TakeMaintenanceHint(); ok; hint, ok = store.TakeMaintenanceHint() {
		store.CompleteMaintenanceHint(hint)
	}
	if _, err := store.Commit(ctx, "a", graph.Mutations{UpsertCITypes: []graph.CIType{{Name: "extra"}}}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	hint, ok := store.TakeMaintenanceHint()
	if !ok || hint.Reason != MaintenanceIndexGap {
		t.Fatal("schema skip did not request index recovery")
	}
	store.CompleteMaintenanceHint(hint)
	result, err := store.CommitWithReport(ctx, "a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:new", Kind: "host"}}}, CommitOptions{})
	if err != nil || len(result.IndexWarnings) == 0 {
		t.Fatalf("expected persisted commit plus index gap warning: %#v err=%v", result, err)
	}
	if hint, ok = store.TakeMaintenanceHint(); !ok || hint.Reason != MaintenanceIndexGap {
		t.Fatal("incremental gap did not request background repair")
	}
}

func TestAutomaticIndexTaskTimeoutReleasesQueuedWriteBarrier(t *testing.T) {
	ctx := context.Background()
	store := NewTenantStore(NewMemoryStore(), "test")
	if _, err := store.Commit(ctx, "a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}}}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	release, err := store.TryAcquireMaintenance("a")
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	defer func() { _ = store.ShutdownTasks(ctx) }()
	task, err := store.startIndexRebuildWithTimeout(ctx, "a", true, 20*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for {
		current, err := store.GetIndexTask(ctx, "a", task.ID)
		if err != nil {
			t.Fatal(err)
		}
		if current.Status != "running" {
			if current.Status != "failed" {
				t.Fatalf("task=%#v", current)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("queued task ignored automatic timeout")
		}
		time.Sleep(time.Millisecond)
	}
	if _, found, err := store.findRunningIndexRebuildTaskIncludingLegacy(ctx, "a"); err != nil || found {
		t.Fatalf("write barrier remains: found=%v err=%v", found, err)
	}
}
