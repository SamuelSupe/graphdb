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

	for _, name := range []string{
		"graphdb.storage.index_update.ensure_current_before_build",
		"graphdb.storage.index_update.build_secondary_indexes",
		"graphdb.storage.index_update.build_entity_pages",
		"graphdb.storage.index_update.entity_pages.plan",
		"graphdb.storage.index_update.entity_pages.collect_from_graph",
		"graphdb.storage.index_update.entity_pages.merge_changes",
		"graphdb.storage.index_update.entity_pages.sort",
		"graphdb.storage.index_update.entity_pages.content_hash",
		"graphdb.storage.index_update.entity_pages.decorate_catalog",
		"graphdb.storage.index_update.entity_pages.merge_specs",
		"graphdb.storage.index_update.build_edge_shards",
		"graphdb.storage.index_update.sort_catalog",
		"graphdb.storage.index_update.write_secondary_indexes",
		"graphdb.storage.index_update.write_edge_shards",
		"graphdb.storage.index_update.write_entity_pages",
		"graphdb.storage.index_update.ensure_current_before_publish",
		"graphdb.storage.index_update.publish_catalog",
		"graphdb.storage.index_update.ensure_current_after_publish",
		"graphdb.storage.index_catalog.marshal",
		"graphdb.storage.index_catalog.publish_versions",
		"graphdb.storage.index_catalog.publish_current",
	} {
		requireStorageSpan(t, spans, name)
	}

	marshal := requireStorageSpan(t, spans, "graphdb.storage.index_catalog.marshal")
	if encoded := storageSpanInt64(t, marshal, "graphdb.index_catalog.encoded_bytes"); encoded == 0 {
		t.Fatal("encoded index catalog bytes = 0")
	}

	collectPages := requireStorageSpan(t, spans, "graphdb.storage.index_update.entity_pages.collect_from_graph")
	assertStorageSpanAttribute(t, collectPages, "graphdb.index_update.phase_success", true)
	assertStorageSpanAttribute(t, collectPages, "graphdb.index_update.entity_pages.source_version", result.Version)
	assertStorageSpanAttribute(t, collectPages, "graphdb.index_update.entity_pages.graph_entities_scanned", int64(1))
	assertStorageSpanAttribute(t, collectPages, "graphdb.index_update.entity_pages.entities_collected", int64(1))
	if reads := objects.CountContains("/entities/pages/"); reads != 0 {
		t.Fatalf("incremental rebuild read %d previous entity page objects, want none", reads)
	}
	for _, span := range spans {
		if span.Name() == "graphdb.storage.index_update.entity_pages.load_previous" {
			t.Fatal("graph-based rebuild still reported a previous-page load phase")
		}
	}
	buildPages := requireStorageSpan(t, spans, "graphdb.storage.index_update.build_entity_pages")
	assertStorageSpanAttribute(t, buildPages, "graphdb.index_update.entity_pages.build_source", "graph")
	assertStorageSpanAttribute(t, buildPages, "graphdb.index_update.entity_pages.object_loads", int64(0))
	assertStorageSpanAttribute(t, buildPages, "graphdb.index_update.entity_pages.parquet_decodes", int64(0))
	assertStorageSpanAttribute(t, buildPages, "graphdb.index_update.entity_pages.changed_shards", int64(1))
	assertStorageSpanAttribute(t, buildPages, "graphdb.index_update.entity_pages.entities_output", int64(1))
}
