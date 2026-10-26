package storage

import (
	"context"
	"errors"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
)

func TestCreateIndexBackfillsSchemalessFieldAndDropRemovesIt(t *testing.T) {
	ctx := context.Background()
	store := NewTenantStore(NewMemoryStore(), "test")
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{
		{ID: "host:1", Kind: "host", Fields: graph.Fields{"owner": "platform"}},
		{ID: "host:2", Kind: "host", Fields: graph.Fields{"owner": "collector"}},
	}}, CommitOptions{}); err != nil {
		t.Fatalf("seed: %v", err)
	}
	result, err := store.CreateIndex(ctx, "tenant-a", IndexDefinition{Kind: "host", Field: "owner"})
	if err != nil {
		t.Fatalf("create index: %v", err)
	}
	definitionsKey := store.indexDefinitionsKey("tenant-a")
	definitionsData, err := store.Objects.Get(ctx, definitionsKey)
	if err != nil {
		t.Fatalf("get index definitions: %v", err)
	}
	if !isParquetBytes(definitionsData) {
		t.Fatalf("index definitions key=%q is not parquet", definitionsKey)
	}
	if result.Task.ID == "" || result.Task.Status != "running" || result.Task.ProgressTotal == 0 {
		t.Fatalf("task = %#v", result.Task)
	}
	catalog := waitIndexCatalog(t, store, "tenant-a", 1)
	if len(catalog.Indexes) != 1 || catalog.Indexes[0].Name != "host.owner" {
		t.Fatalf("catalog = %#v", catalog)
	}
	droppedKey := requireAnyIndexObjectKey(t, catalog.Indexes[0].Objects)
	lookup := PersistedIndexLookup{Store: store, TenantID: "tenant-a", Version: catalog.Version, Catalog: catalog}
	ids, ok, err := lookup.MatchFieldIndex(ctx, "host", "owner", []any{"platform"})
	if err != nil || !ok || len(ids) != 1 || ids[0] != "host:1" {
		t.Fatalf("ids=%#v ok=%v err=%v", ids, ok, err)
	}
	dropped, err := store.DropIndex(ctx, "tenant-a", "host.owner")
	if err != nil {
		t.Fatalf("drop index: %v", err)
	}
	if dropped.Task.ID == "" {
		t.Fatalf("drop result = %#v", dropped)
	}
	catalog = waitIndexCatalogIndexes(t, store, "tenant-a", 0)
	if len(catalog.Indexes) != 0 {
		t.Fatalf("catalog after drop = %#v", catalog)
	}
	if _, err := store.RunGC(ctx, "tenant-a", GCOptions{KeepSnapshots: 1, CleanupIndexOrphans: true}); err != nil {
		t.Fatalf("gc: %v", err)
	}
	if _, err := store.Objects.Get(ctx, droppedKey); err != nil {
		t.Fatalf("current-version index object needed by cursors was removed: %v", err)
	}
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{
		ID: "host:3", Kind: "host", Fields: graph.Fields{"owner": "platform"},
	}}}, CommitOptions{}); err != nil {
		t.Fatalf("advance graph version: %v", err)
	}
	waitIndexCatalog(t, store, "tenant-a", 2)
	if _, err := store.RunGC(ctx, "tenant-a", GCOptions{KeepSnapshots: 1, CleanupIndexOrphans: true}); err != nil {
		t.Fatalf("gc after version advance: %v", err)
	}
	if _, err := store.Objects.Get(ctx, droppedKey); !errors.Is(err, ErrNotFound) {
		t.Fatalf("old secondary index object after version advance = %v, want ErrNotFound", err)
	}
}

func TestDropIndexStartsNewRebuildWhenPreviousTaskRunning(t *testing.T) {
	ctx := context.Background()
	store := NewTenantStore(NewMemoryStore(), "test")
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{
		{ID: "host:1", Kind: "host", Fields: graph.Fields{"owner": "platform"}},
	}}, CommitOptions{}); err != nil {
		t.Fatalf("seed: %v", err)
	}
	now := time.Now().UTC()
	record := IndexDefinitionRecord{TenantID: "tenant-a", Indexes: []IndexDefinition{{
		Name:      "host.owner",
		Kind:      "host",
		Field:     "owner",
		CreatedAt: now,
		UpdatedAt: now,
	}}}
	if err := store.putIndexDefinitionsWithMeta(ctx, "tenant-a", record, ObjectMeta{Key: store.indexDefinitionsKey("tenant-a")}); err != nil {
		t.Fatalf("put index definitions: %v", err)
	}
	oldTask := Task{
		ID:        "old-running",
		TenantID:  "tenant-a",
		Type:      TaskTypeIndexRebuild,
		Status:    "running",
		StartedAt: now,
		UpdatedAt: now,
	}
	store.taskMu.Lock()
	store.taskActive[taskActiveKey("tenant-a", TaskTypeIndexRebuild)] = oldTask
	store.taskMu.Unlock()

	dropped, err := store.DropIndex(ctx, "tenant-a", "host.owner")
	if err != nil {
		t.Fatalf("drop index: %v", err)
	}
	if dropped.Task.ID == oldTask.ID {
		t.Fatalf("drop reused stale rebuild task %q", oldTask.ID)
	}
	catalog := waitIndexCatalogIndexes(t, store, "tenant-a", 0)
	if len(catalog.Indexes) != 0 {
		t.Fatalf("catalog after drop = %#v", catalog)
	}
}

func TestIndexDefinitionChangeRollsBackWhenRebuildCannotStart(t *testing.T) {
	ctx := context.Background()
	store := NewTenantStore(NewMemoryStore(), "test")
	if _, err := store.InitTenant(ctx, "tenant-a"); err != nil {
		t.Fatalf("init tenant: %v", err)
	}
	for range defaultTaskQueueLimit {
		store.taskQueueSlots <- struct{}{}
	}
	if _, err := store.CreateIndex(
		ctx,
		"tenant-a",
		IndexDefinition{Kind: "host", Field: "owner"},
	); err == nil {
		t.Fatal("create index succeeded with a full rebuild queue")
	}
	definitions, err := store.ListIndexDefinitions(ctx, "tenant-a")
	if err != nil {
		t.Fatalf("list definitions after create rollback: %v", err)
	}
	if len(definitions) != 0 {
		t.Fatalf("definitions after create rollback = %#v, want empty", definitions)
	}

	record := IndexDefinitionRecord{
		TenantID: "tenant-a",
		Indexes: []IndexDefinition{{
			Name: "host.owner", Kind: "host", Field: "owner",
		}},
	}
	if err := store.putIndexDefinitionsWithMeta(
		ctx,
		"tenant-a",
		record,
		ObjectMeta{Key: store.indexDefinitionsKey("tenant-a")},
	); err != nil {
		t.Fatalf("seed index definition: %v", err)
	}
	if _, err := store.DropIndex(ctx, "tenant-a", "host.owner"); err == nil {
		t.Fatal("drop index succeeded with a full rebuild queue")
	}
	definitions, err = store.ListIndexDefinitions(ctx, "tenant-a")
	if err != nil {
		t.Fatalf("list definitions after drop rollback: %v", err)
	}
	if len(definitions) != 1 || definitions[0].Name != "host.owner" {
		t.Fatalf("definitions after drop rollback = %#v", definitions)
	}
}

func TestIndexDefinitionsRejectNonParquetBytes(t *testing.T) {
	ctx := context.Background()
	store := NewTenantStore(NewMemoryStore(), "test")
	key := store.indexDefinitionsKey("tenant-a")
	if err := store.Objects.Put(ctx, key, []byte(`{"tenant_id":"tenant-a","indexes":[{"name":"host.owner","kind":"host","field":"owner"}]}`)); err != nil {
		t.Fatalf("put non-parquet definitions: %v", err)
	}
	if _, err := store.ListIndexDefinitions(ctx, "tenant-a"); err == nil {
		t.Fatal("non-parquet index definitions loaded unexpectedly")
	}
}

func waitIndexCatalog(t *testing.T, store *TenantStore, tenantID string, version int64) IndexCatalog {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		catalog, err := store.GetIndexCatalog(context.Background(), tenantID)
		if err == nil && catalog.Version == version {
			return catalog
		}
		if time.Now().After(deadline) {
			t.Fatalf("index catalog did not reach version %d, last err=%v catalog=%#v", version, err, catalog)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func waitIndexCatalogIndexes(t *testing.T, store *TenantStore, tenantID string, count int) IndexCatalog {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		catalog, err := store.GetIndexCatalog(context.Background(), tenantID)
		if err == nil && len(catalog.Indexes) == count {
			return catalog
		}
		if time.Now().After(deadline) {
			t.Fatalf("index catalog did not reach index count %d, last err=%v catalog=%#v", count, err, catalog)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestSupersededIndexRebuildProgressPreservesNewRunningTask(t *testing.T) {
	ctx := context.Background()
	store := NewTenantStore(NewMemoryStore(), "test")
	if _, err := store.InitTenant(ctx, "tenant-a"); err != nil {
		t.Fatal(err)
	}
	old := Task{ID: "old", TenantID: "tenant-a", Type: TaskTypeIndexRebuild, Status: TaskStatusRunning, Phase: "backfill", OwnerID: store.InstanceID, StartedAt: time.Now().UTC()}
	if err := store.saveTask(ctx, old); err != nil {
		t.Fatal(err)
	}
	next := old
	next.ID = "next"
	next.Status = TaskStatusQueued
	next.Phase = TaskStatusQueued
	if err := store.saveTask(ctx, next); err != nil {
		t.Fatal(err)
	}
	store.taskActive[taskActiveKey(next.TenantID, next.Type)] = next
	if err := store.updateTaskProgress(ctx, old, "cleanup", 1, 2, nil); err != nil {
		t.Fatal(err)
	}
	running, found, err := store.findRunningTask(ctx, next.TenantID, next.Type)
	if err != nil || !found || running.ID != next.ID {
		t.Fatalf("superseded progress replaced running task: task=%+v found=%v err=%v", running, found, err)
	}
	persisted, _, err := store.getTaskObjectWithMeta(ctx, old.TenantID, old.ID)
	if err != nil || persisted.Phase != "cleanup" {
		t.Fatalf("superseded task lost its own progress: task=%+v err=%v", persisted, err)
	}
}
