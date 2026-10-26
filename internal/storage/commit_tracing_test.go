package storage

import (
	"context"
	"testing"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
)

func TestCommitTracesPreflightAndCriticalSection(t *testing.T) {
	recorder := installStorageSpanRecorder(t)
	store := NewTenantStore(NewMemoryStore(), "test")
	store.Backpressure = NewWritePressure(BackpressureConfig{})
	result, err := store.CommitWithReport(context.Background(), "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}},
	}, CommitOptions{IdempotencyKey: "idem-tracing"})
	if err != nil {
		t.Fatalf("commit: %v", err)
	}

	spans := recorder.Ended()
	preflight := requireStorageSpan(t, spans, "graphdb.storage.commit.preflight")
	assertStorageSpanAttribute(t, preflight, "graphdb.commit.write_backpressure_reused", false)
	critical := requireStorageSpan(t, spans, "graphdb.storage.commit.critical_section")
	assertStorageSpanAttribute(t, critical, "graphdb.commit.version", result.Version)
	if held := storageSpanInt64(t, critical, "graphdb.commit.lock_held_ms"); held < 0 {
		t.Fatalf("lock held duration = %dms", held)
	}
	complete := requireStorageSpan(t, spans, "graphdb.storage.commit.complete_idempotency_record")
	assertStorageSpanAttribute(t, complete, "graphdb.commit.outside_tenant_lock", true)
}

func TestCommitTracesIncrementalIndexUpdatePhases(t *testing.T) {
	ctx := context.Background()
	objects := newCountingReadStore(NewMemoryStore())
	store := newParquetIndexTenantStore(objects, "test")
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{
			ID: "host:app-01", Kind: "host", Fields: graph.Fields{"hostname": "app-01"},
		}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("seed commit: %v", err)
	}
	if _, err := store.RebuildIndexes(ctx, "tenant-a"); err != nil {
		t.Fatalf("rebuild indexes: %v", err)
	}
	objects.Reset()

	recorder := installStorageSpanRecorder(t)
	result, err := store.CommitWithReport(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{
			ID: "host:app-01", Kind: "host", Fields: graph.Fields{"hostname": "app-02"},
		}},
	}, CommitOptions{})
	if err != nil {
		t.Fatalf("incremental commit: %v", err)
	}
	if len(result.IndexWarnings) != 0 {
		t.Fatalf("index warnings = %#v", result.IndexWarnings)
	}

	spans := recorder.Ended()
	update := requireStorageSpan(t, spans, "graphdb.storage.commit.update_indexes")
	assertStorageSpanAttribute(t, update, "graphdb.index_update.incremental_eligible", true)
	assertStorageSpanAttribute(t, update, "graphdb.index_update.result", "ok")
	assertStorageSpanAttribute(t, update, "graphdb.index_update.build_mode", "incremental")
	assertStorageSpanAttribute(t, update, "graphdb.index_update.affected_entities", int64(1))

	loadCatalog := requireStorageSpan(t, spans, "graphdb.storage.index_update.load_catalog")
	assertStorageSpanAttribute(t, loadCatalog, "graphdb.index_update.catalog.version", int64(1))

	build := requireStorageSpan(t, spans, "graphdb.storage.index_update.build_artifacts")
	assertStorageSpanAttribute(t, build, "graphdb.index_update.build_mode", "incremental")
	assertStorageSpanAttribute(t, build, "graphdb.index_update.fallback", false)
	if pages := storageSpanInt64(t, build, "graphdb.index_update.artifacts.entity_pages"); pages == 0 {
		t.Fatal("incremental entity pages = 0, want at least one")
	}

	// Range-page updates no longer rebuild each entity shard from the graph.
	// Validate the new pipeline's stable phases and the published catalog.
	for _, name := range []string{
		"graphdb.storage.index_update.ensure_current_before_build",
		"graphdb.storage.index_update.build_secondary_indexes",
		"graphdb.storage.index_update.build_entity_pages",
		"graphdb.storage.index_update.build_edge_shards",
		"graphdb.storage.index_update.sort_catalog",
		"graphdb.storage.index_update.write_secondary_indexes",
		"graphdb.storage.index_update.write_edge_shards",
		"graphdb.storage.index_update.write_entity_pages",
		"graphdb.storage.index_update.ensure_current_before_publish",
		"graphdb.storage.index_update.publish_catalog",
		"graphdb.storage.index_update.ensure_current_after_publish",
	} {
		requireStorageSpan(t, spans, name)
	}
	pages := requireStorageSpan(t, spans, "graphdb.storage.index_update.build_entity_pages")
	assertStorageSpanAttribute(t, pages, "graphdb.index_update.phase_success", true)
	if built := storageSpanInt64(t, pages, "graphdb.index_update.entity_pages_built"); built == 0 {
		t.Fatal("incremental update built no entity pages")
	}
	catalog, _, err := store.getIndexCatalogForWriteWithMeta(ctx, "tenant-a")
	if err != nil || catalog.Version != result.Version {
		t.Fatalf("published catalog version=%d want=%d err=%v", catalog.Version, result.Version, err)
	}
}
