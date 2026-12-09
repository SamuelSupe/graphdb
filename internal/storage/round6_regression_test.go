package storage

import (
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"github.com/SamuelSupe/graphdb/v3/internal/query"
)

func TestRound6TaskHeartbeatSurvivesOverwriteRestoreAndRebindsFence(t *testing.T) {
	ctx := context.Background()
	store := NewTenantStore(NewMemoryStore(), "r6-hb")
	defer store.ShutdownTasks(ctx)
	store.InstanceID = "writer-1"

	tenant := "t-hb"
	if _, err := store.CreateTenant(ctx, tenant, TenantCreateOptions{}); err != nil {
		t.Fatal(err)
	}
	origInterval := sharedStoreTaskHeartbeatInterval
	sharedStoreTaskHeartbeatInterval = 15 * time.Millisecond
	defer func() { sharedStoreTaskHeartbeatInterval = origInterval }()

	boundCtx, err := store.acquireAndBindWriterFence(ctx, tenant)
	if err != nil {
		t.Fatal(err)
	}
	task := Task{
		ID:        "restore-ow-1",
		TenantID:  tenant,
		Type:      TaskTypeTenantRestore,
		Status:    TaskStatusRunning,
		OwnerID:   store.InstanceID,
		Params:    map[string]any{"overwrite": true},
		StartedAt: time.Now().UTC(),
		UpdatedAt: time.Now().UTC().Add(-time.Minute),
	}
	if err := store.saveTask(boundCtx, task); err != nil {
		t.Fatal(err)
	}

	stop := store.startTaskHeartbeat(boundCtx, task)
	defer stop()

	// Simulate overwrite purge temporarily deleting the task object and advancing the lease epoch.
	if err := store.Objects.Delete(ctx, store.taskKey(tenant, task.ID)); err != nil {
		t.Fatal(err)
	}
	time.Sleep(45 * time.Millisecond)

	// Re-create the task object with a newer writer lease epoch owned by the same instance.
	if err := store.prepareTenantCreateLease(ctx, tenant); err != nil {
		t.Fatal(err)
	}
	newBoundCtx, err := store.rebindCurrentWriterFence(ctx, tenant)
	if err != nil {
		t.Fatal(err)
	}
	staleTime := time.Now().UTC().Add(-10 * time.Minute)
	task.UpdatedAt = staleTime
	if err := store.saveTask(newBoundCtx, task); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		current, getErr := store.GetTask(ctx, tenant, task.ID)
		if getErr == nil && current.UpdatedAt.After(staleTime) {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("expected overwrite restore heartbeat to survive transient ErrNotFound and rebind fence epoch")
}

func TestRound6RepairManifestReconstructsSpanningCommitSegment(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	base := graph.New()
	c1 := graph.Commit{ID: "c1", Version: 1, CreatedAt: now, Mutations: graph.Mutations{UpsertEntities: []graph.Entity{{ID: "h1", Kind: "host"}}}}
	c2 := graph.Commit{ID: "c2", Version: 2, CreatedAt: now.Add(time.Second), Mutations: graph.Mutations{UpsertEntities: []graph.Entity{{ID: "h2", Kind: "host"}}}}
	c3 := graph.Commit{ID: "c3", Version: 3, CreatedAt: now.Add(2 * time.Second), Mutations: graph.Mutations{UpsertEntities: []graph.Entity{{ID: "h3", Kind: "host"}}}}
	c4 := graph.Commit{ID: "c4", Version: 4, CreatedAt: now.Add(3 * time.Second), Mutations: graph.Mutations{UpsertEntities: []graph.Entity{{ID: "h4", Kind: "host"}}}}

	// Snapshot at version 2 (already includes c1 and c2).
	if err := base.ApplyCommit(c1); err != nil {
		t.Fatal(err)
	}
	if err := base.ApplyCommit(c2); err != nil {
		t.Fatal(err)
	}

	// Segment spans [1..4], overlapping snapshot version 2.
	seg := commitSegmentObject{
		Ref: CommitSegmentRef{Key: "seg-1-4.parquet", FirstVersion: 1, LastVersion: 4},
		Items: []commitSegmentItem{
			{Commit: c1},
			{Commit: c2},
			{Commit: c3},
			{Commit: c4},
		},
	}
	manifest := Manifest{Version: 2}
	reconstructed := applyReconstructedCommitTail(base, &manifest, []commitSegmentObject{seg}, nil)
	if reconstructed.Version != 4 || manifest.Version != 4 {
		t.Fatalf("expected reconstructed version 4, got graph=%d manifest=%d", reconstructed.Version, manifest.Version)
	}
	if _, ok := reconstructed.Entities.Get("h3"); !ok {
		t.Fatalf("expected h3 from spanning commit segment to be recovered")
	}
	if _, ok := reconstructed.Entities.Get("h4"); !ok {
		t.Fatalf("expected h4 from spanning commit segment to be recovered")
	}
}

func TestRound6SavedQueryParquetRoundTripsAllRequestFields(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 2, 3, 4, 5, 6, 0, time.UTC)
	original := SavedQuery{
		TenantID:    "t1",
		Name:        "complex-template",
		Description: "covers all Request and PathFilter fields",
		CreatedAt:   now,
		UpdatedAt:   now.Add(time.Minute),
		Request: query.Request{
			Op:                "traverse",
			Kind:              "service",
			ID:                "svc:1",
			Direction:         "out",
			DirectionStrategy: "impact",
			Depth:             3,
			Limit:             50,
			MinVersion:        17,
			AllowStale:        true,
			WhereExpr: &query.FilterExpr{
				Op: "and",
				Children: []query.FilterExpr{
					{Field: "env", Op: "eq", Value: "prod"},
					{
						Op: "or",
						Children: []query.FilterExpr{
							{Field: "tier", Op: "eq", Value: float64(1)},
							{Field: "owner", Op: "exists", Value: true},
						},
					},
				},
			},
			EdgeWhere: []query.Filter{
				{Field: "weight", Op: "gte", Value: float64(2)},
			},
			EdgeWhereExpr: &query.FilterExpr{
				Op: "not",
				Children: []query.FilterExpr{
					{Field: "disabled", Op: "eq", Value: true},
				},
			},
			GroupBy: []string{"env", "tier"},
			Having: []query.Filter{
				{Field: "cnt", Op: "gt", Value: float64(1)},
			},
			HavingExpr: &query.FilterExpr{
				Field: "cnt",
				Op:    "lte",
				Value: float64(100),
			},
			Aggregate: []query.Aggregation{
				{Name: "cnt", Op: "count"},
			},
			Path: query.PathFilter{
				EndKind:  "database",
				MaxPaths: 10,
				EndWhereExpr: &query.FilterExpr{
					Field: "engine",
					Op:    "eq",
					Value: "postgres",
				},
				Steps: []query.PathStep{
					{
						Direction:     "out",
						RelationTypes: []string{"calls"},
						NodeKinds:     []string{"service"},
						Where:         []query.Filter{{Field: "active", Op: "eq", Value: true}},
						WhereExpr:     &query.FilterExpr{Field: "region", Op: "eq", Value: "us-east"},
						EdgeWhere:     []query.Filter{{Field: "protocol", Op: "eq", Value: "grpc"}},
						EdgeWhereExpr: &query.FilterExpr{Field: "tls", Op: "eq", Value: true},
					},
					{
						Direction:     "in",
						RelationTypes: []string{"backed_by"},
						NodeKinds:     []string{"database"},
					},
				},
			},
		},
	}

	raw, err := marshalParquetSavedQuery(ctx, original)
	if err != nil {
		t.Fatalf("marshalParquetSavedQuery failed: %v", err)
	}
	decoded, err := decodeParquetSavedQuery(ctx, raw)
	if err != nil {
		t.Fatalf("decodeParquetSavedQuery failed: %v", err)
	}
	if !reflect.DeepEqual(decoded, original) {
		t.Fatalf("round-trip mismatch:\ngot:  %+v\nwant: %+v", decoded, original)
	}
}

func TestRound6IngestRecordAndDeadLetterParquetRoundTripSkipReasonAndDetailsTruncated(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 2, 3, 4, 5, 6, 0, time.UTC)

	rec := IngestBatchRecord{
		TenantID: "t1",
		Request: IngestRequest{
			Source:      "src",
			CollectorID: "col",
			BatchID:     "b1",
			Items:       []IngestItem{},
		},
		Result: IngestResult{
			BatchID:          "b1",
			Version:          2,
			Applied:          1,
			Failed:           5,
			DetailsTruncated: true,
			Failures:         []IngestFailure{{Index: 0, Error: "err"}},
		},
		StartedAt:  now,
		FinishedAt: now.Add(time.Second),
	}
	recBytes, err := marshalParquetIngestRecord(ctx, rec)
	if err != nil {
		t.Fatalf("marshalParquetIngestRecord failed: %v", err)
	}
	gotRec, err := decodeParquetIngestRecord(ctx, recBytes)
	if err != nil {
		t.Fatalf("decodeParquetIngestRecord failed: %v", err)
	}
	if !gotRec.Result.DetailsTruncated {
		t.Fatalf("expected DetailsTruncated=true after ingest record round-trip")
	}

	letter := DeadLetter{
		ID:        "dl-1",
		TenantID:  "t1",
		Source:    "src",
		BatchID:   "b1",
		Status:    "pending",
		Attempts:  1,
		Error:     "failed",
		CreatedAt: now,
		UpdatedAt: now.Add(time.Second),
		Request: IngestRequest{
			Source:      "src",
			CollectorID: "col",
			BatchID:     "b1",
			Items:       []IngestItem{},
		},
		LastResult: IngestResult{
			BatchID:          "b1",
			Version:          2,
			Skipped:          true,
			SkipReason:       IngestSkipReasonLogicalNoop,
			DetailsTruncated: true,
		},
	}
	dlBytes, err := marshalParquetDeadLetter(ctx, letter)
	if err != nil {
		t.Fatalf("marshalParquetDeadLetter failed: %v", err)
	}
	gotLetter, err := decodeParquetDeadLetter(ctx, dlBytes)
	if err != nil {
		t.Fatalf("decodeParquetDeadLetter failed: %v", err)
	}
	if gotLetter.LastResult.SkipReason != IngestSkipReasonLogicalNoop || !gotLetter.LastResult.DetailsTruncated {
		t.Fatalf("deadletter LastResult mismatch: %+v", gotLetter.LastResult)
	}
}

func TestRound6AdjacencyPreservedAcrossSchemaRebuild(t *testing.T) {
	ctx := context.Background()
	store := NewTenantStore(NewMemoryStore(), "r6-adj")
	defer store.ShutdownTasks(ctx)
	store.WriteIndexRangePages = true
	store.WriteIndexAdjacencyPages = true

	tenant := "t-adj"
	if _, err := store.CreateTenant(ctx, tenant, TenantCreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Commit(ctx, tenant, graph.Mutations{
		UpsertRelationTypes: []graph.RelationType{
			{Name: "links", FromKind: "host", ToKind: "host", Directed: true},
		},
		UpsertEntities: []graph.Entity{
			{ID: "n1", Kind: "host"},
			{ID: "n2", Kind: "host"},
		},
		UpsertEdges: []graph.Edge{
			{ID: "e1", Type: "links", From: "n1", To: "n2"},
		},
	}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.RebuildIndexes(ctx, tenant); err != nil {
		t.Fatalf("RebuildIndexes failed: %v", err)
	}
	cat1, err := store.GetIndexCatalog(ctx, tenant)
	if err != nil || !indexCatalogHasAdjacency(cat1) {
		t.Fatalf("expected initial catalog to have AdjacencyRoot, err=%v catalog=%+v", err, cat1.EdgeShards)
	}

	// Trigger a schema-change commit which forces a full rebuild without explicit adjacencyBuildKey.
	if _, err := store.Commit(ctx, tenant, graph.Mutations{
		UpsertCITypes: []graph.CIType{
			{Name: "service", Fields: map[string]graph.FieldSpec{"name": {Type: "string"}}},
		},
	}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	// Run rebuildIndexesFromGraph directly (simulating catch-up/schema-change rebuild path).
	loaded, err := store.loadWithMeta(ctx, tenant)
	if err != nil {
		t.Fatal(err)
	}
	cat2, err := store.rebuildIndexesFromGraph(ctx, tenant, loaded.Graph, loaded.Manifest)
	if err != nil {
		t.Fatalf("rebuildIndexesFromGraph failed: %v", err)
	}
	if !indexCatalogHasAdjacency(cat2) {
		t.Fatalf("expected AdjacencyRoot to be preserved across rebuildIndexesFromGraph, got %+v", cat2.EdgeShards)
	}
	rev, err := store.GetReverseIndexCatalog(ctx, tenant, cat2.Version)
	if err != nil {
		t.Fatalf("GetReverseIndexCatalog failed: %v", err)
	}
	hasRevAdj := false
	for _, spec := range rev.EdgeShards {
		if spec.AdjacencyRoot != nil {
			hasRevAdj = true
		}
	}
	if !hasRevAdj {
		t.Fatalf("expected reverse catalog AdjacencyRoot to be preserved, got %+v", rev.EdgeShards)
	}
}

func TestRound6RangeCompactionPreservesOtherEntityRecords(t *testing.T) {
	ctx := context.Background()
	store := NewTenantStore(NewMemoryStore(), "r6-compact")
	defer store.ShutdownTasks(ctx)
	var err error
	store.WriteEntityRecords = true
	store.WriteIndexRangePages = true
	store.WriteIndexAdjacencyPages = true

	tenant := "t-compact"
	if _, err := store.CreateTenant(ctx, tenant, TenantCreateOptions{}); err != nil {
		t.Fatal(err)
	}

	// Create entities across multiple shards so compacting one shard has unrelated entities in other shards.
	entities := make([]graph.Entity, 0, 20)
	for i := 0; i < 20; i++ {
		id := string(rune('a'+i)) + "-entity"
		entities = append(entities, graph.Entity{ID: id, Kind: "host", Fields: graph.Fields{"idx": i}})
	}
	if _, err := store.Commit(ctx, tenant, graph.Mutations{UpsertEntities: entities}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.RebuildIndexes(ctx, tenant); err != nil {
		t.Fatal(err)
	}
	// Add a second commit touching one entity so its shard splits into two small range pages.
	if _, err := store.Commit(ctx, tenant, graph.Mutations{
		UpsertRelationTypes: []graph.RelationType{
			{Name: "calls", FromKind: "service", ToKind: "service", Directed: true},
		},
		UpsertEntities: []graph.Entity{{ID: "a-entity-extra", Kind: "host", Fields: graph.Fields{"idx": 99}}},
	}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	// Run range compaction.
	skipped := map[string]bool{}
	_, _, _, err = store.compactRangeSlice(ctx, tenant, skipped)
	if err != nil {
		t.Fatalf("compactRangeSlice failed: %v", err)
	}

	// Verify EVERY entity's EntityRecord is still alive (not tombstoned!).
	for _, e := range entities {
		rec, err := store.loadEntityRecord(ctx, tenant, e.ID)
		if err != nil {
			t.Fatalf("GetEntityRecord(%q) failed after range compaction: %v", e.ID, err)
		}
		if rec.Deleted {
			t.Fatalf("entity %q was erroneously tombstoned by range compaction", e.ID)
		}
	}
}
