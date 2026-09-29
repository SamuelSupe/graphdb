package storage

import (
	"context"
	"errors"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

func TestExpectedNotFoundStorageProbes(t *testing.T) {
	ctx := context.Background()
	request := ingestEntityRequest("new-batch", "host:new")
	request.IdempotencyKey = "new-idempotency"
	const tenantID = "tenant-a"
	const key = "test/tenants/tenant-a/indexes/parquet/versions/v1/missing.parquet"
	tests := []struct {
		name string
		run  func(*testing.T, *TenantStore)
	}{
		{"new_ingest_batch", func(t *testing.T, store *TenantStore) {
			_, found, err := store.loadIngestRecord(ctx, tenantID, request)
			assertProbeMiss(t, found, err)
		}},
		{"cached_ingest_batch_removed", func(t *testing.T, store *TenantStore) {
			store.markObjectKeyCached(store.ingestBatchKey(tenantID, request.Source, request.CollectorID, request.BatchID))
			_, found, err := store.loadIngestRecord(ctx, tenantID, request)
			assertProbeMiss(t, found, err)
		}},
		{"cached_ingest_idempotency_removed", func(t *testing.T, store *TenantStore) {
			store.markObjectKeyCached(store.ingestIdempotencyKey(tenantID, request.Source, request.CollectorID, request.IdempotencyKey))
			_, found, err := store.loadIngestRecord(ctx, tenantID, request)
			assertProbeMiss(t, found, err)
		}},
		{"optional_relation_schema", func(t *testing.T, store *TenantStore) {
			catalog, meta, err := store.getRelationSchemaCatalogWithMeta(ctx, tenantID)
			if err != nil || meta.Exists || len(catalog.RelationSchemas) != 0 {
				t.Fatalf("optional catalog = %#v, meta=%#v, err=%v", catalog, meta, err)
			}
		}},
		{"new_tenant_object_condition", func(t *testing.T, store *TenantStore) {
			condition, err := store.tenantObjectPutCondition(ctx, key)
			if err != nil || !condition.IfNoneMatch || condition.IfMatch != "" {
				t.Fatalf("condition = %#v, err=%v", condition, err)
			}
		}},
		{"delete_missing_tenant_object", func(t *testing.T, store *TenantStore) {
			if err := store.deleteTenantObject(ctx, tenantID, key); err != nil {
				t.Fatal(err)
			}
		}},
		{"delete_missing_generation_object", func(t *testing.T, store *TenantStore) {
			if err := store.deleteTenantGenerationObject(ctx, tenantID, key); err != nil {
				t.Fatal(err)
			}
		}},
		{"cleanup_obsolete_object", func(t *testing.T, store *TenantStore) {
			if err := store.deleteObsoleteIndexObjectIfSafe(ctx, indexObjectTarget{Key: key}, 2); err != nil {
				t.Fatal(err)
			}
		}},
		{"cleanup_listed_object_removed", func(t *testing.T, store *TenantStore) {
			if err := store.deleteListedObsoleteIndexObjectIfSafe(ctx, tenantID, key, 2); err != nil {
				t.Fatal(err)
			}
		}},
		{"gc_existing_object_probe", func(t *testing.T, store *TenantStore) {
			deleted, err := newGCCheckpointRunner(GCOptions{}).deleteExistingKeyIgnoringCursor(ctx, store.Objects, key)
			assertProbeMiss(t, deleted, err)
		}},
		{"gc_existing_object_plan", func(t *testing.T, store *TenantStore) {
			gc := newGCCheckpointRunner(GCOptions{DryRun: true})
			if err := gc.planExistingKeyIgnoringLimit(ctx, store.Objects, key); err != nil || gc.checkpoint.Planned != 0 {
				t.Fatalf("planned=%d err=%v", gc.checkpoint.Planned, err)
			}
		}},
		{"entity_page_write_probe", func(t *testing.T, store *TenantStore) {
			store.markObjectKeyCached(key)
			_, found, err := store.existingParquetEntityPageMeta(ctx, key, tenantID, EntityPageData{})
			assertProbeMiss(t, found, err)
		}},
		{"entity_pack_write_probe", func(t *testing.T, store *TenantStore) {
			store.markObjectKeyCached(key)
			_, found, err := store.existingParquetEntityPagePackMeta(ctx, key, tenantID, nil)
			assertProbeMiss(t, found, err)
		}},
		{"edge_shard_write_probe", func(t *testing.T, store *TenantStore) {
			store.markObjectKeyCached(key)
			found, err := store.parquetEdgeShardUnchanged(ctx, key, tenantID, EdgeShardData{})
			assertProbeMiss(t, found, err)
		}},
		{"edge_pack_write_probe", func(t *testing.T, store *TenantStore) {
			store.markObjectKeyCached(key)
			_, found, err := store.existingParquetEdgeShardPackMeta(ctx, key, tenantID, nil)
			assertProbeMiss(t, found, err)
		}},
		{"secondary_index_write_probe", func(t *testing.T, store *TenantStore) {
			store.markObjectKeyCached(key)
			found, err := store.parquetSecondaryIndexUnchanged(ctx, key, tenantID, SecondaryIndex{})
			assertProbeMiss(t, found, err)
		}},
		{"resolve_absent_ingest_failure", func(t *testing.T, store *TenantStore) {
			err := store.ResolveIngestAttemptFailure(ctx, "writer", tenantID, request, IngestResult{BatchID: request.BatchID, Applied: 1}, time.Now(), time.Now())
			if err != nil {
				t.Fatal(err)
			}
		}},
		{"persist_first_ingest_failure", func(t *testing.T, store *TenantStore) {
			err := store.PersistIngestAttemptFailure(ctx, "writer", tenantID, request, IngestResult{BatchID: request.BatchID, Failed: 1}, time.Now(), time.Now())
			if err != nil {
				t.Fatal(err)
			}
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			store := NewTenantStore(NewMemoryStore(), "test")
			if _, err := store.InitTenant(ctx, tenantID); err != nil {
				t.Fatal(err)
			}
			recorder := installStorageSpanRecorder(t)
			store.Objects = NewMeteredObjectStore(store.Objects, nil, nil)
			test.run(t, store)
			assertExpectedNotFoundSpans(t, recorder.Ended())
		})
	}
}

func assertProbeMiss(t *testing.T, found bool, err error) {
	t.Helper()
	if found || err != nil {
		t.Fatalf("found=%v err=%v, want a normal miss", found, err)
	}
}

func assertExpectedNotFoundSpans(t *testing.T, spans []sdktrace.ReadOnlySpan) {
	t.Helper()
	missing := 0
	for _, span := range spans {
		if span.Status().Code == codes.Error {
			t.Fatalf("span %q is an error: %s", span.Name(), span.Status().Description)
		}
		for _, attr := range span.Attributes() {
			if attr.Key == "graphdb.object.status" && attr.Value.AsString() == "not_found" {
				missing++
				assertStorageSpanAttribute(t, span, "graphdb.object.not_found_expected", true)
				if len(span.Events()) != 0 {
					t.Fatalf("expected miss recorded exception events: %#v", span.Events())
				}
			}
		}
	}
	if missing == 0 {
		t.Fatal("expected at least one missing-object probe")
	}
}

func TestExpectedNotFoundProbeDoesNotChangeRequiredReads(t *testing.T) {
	ctx := context.Background()
	store := NewTenantStore(NewMeteredObjectStore(NewMemoryStore(), nil, nil), "test")
	key := store.parquetEntityPageVersionKey("tenant-a", 1, "00")
	recorder := installStorageSpanRecorder(t)
	found, err := store.objectKeyMayExist(ctx, key)
	assertProbeMiss(t, found, err)
	assertExpectedNotFoundSpans(t, recorder.Ended())

	// A required read of exactly the same key, using the same caller context,
	// must still report the missing object. Suppression is not a key/global rule.
	_, _, err = store.Objects.GetWithMeta(ctx, key)
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("required read error=%v", err)
	}
	span := requireStorageSpan(t, recorder.Ended(), "graphdb.object_store.get_with_meta")
	if span.Status().Code != codes.Error || len(span.Events()) == 0 {
		t.Fatalf("required read lost error status/events: %v", span.Status())
	}
}

func TestExpectedNotFoundDoesNotHideMissingQueryIndexObject(t *testing.T) {
	ctx := context.Background()
	base := NewMemoryStore()
	store := NewTenantStore(base, "test")
	if _, err := store.Commit(ctx, "tenant-a", indexMutations(), CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	catalog, err := store.RebuildIndexes(ctx, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range entityPageObjectKeys(catalog.EntityPages) {
		if err := base.Delete(ctx, key); err != nil {
			t.Fatal(err)
		}
	}
	// Use a cold reader so the published catalog actually needs its objects.
	reader := NewTenantStore(NewMeteredObjectStore(base, nil, nil), "test")
	lookup := &PersistedIndexLookup{Store: reader, TenantID: "tenant-a", Version: catalog.Version, Catalog: catalog}
	recorder := installStorageSpanRecorder(t)
	ok, err := lookup.VisitEntities(ctx, "host", nil, "", func(graph.Entity) (bool, error) {
		t.Fatal("missing index returned an entity")
		return false, nil
	})
	if err != nil || ok {
		t.Fatalf("lookup available=%v err=%v, want unavailable", ok, err)
	}
	span := requireStorageSpan(t, recorder.Ended(), "graphdb.object_store.get_with_meta")
	if span.Status().Code != codes.Error || len(span.Events()) == 0 {
		t.Fatalf("query object loss hidden: status=%v events=%#v", span.Status(), span.Events())
	}
	assertStorageSpanAttribute(t, span, "graphdb.object.status", "not_found")
}
