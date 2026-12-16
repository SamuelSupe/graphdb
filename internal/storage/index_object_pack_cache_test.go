package storage

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

func TestPackedEntityPagesShareRawObjectCacheAcrossRequests(t *testing.T) {
	ctx := context.Background()
	base := NewMemoryStore()
	store := newParquetIndexTenantStore(base, "test")
	store.WriteEntityRecords = false
	entities := entitiesForDistinctShards("host", "packed-cache", 8, entityShardID)
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: entities}, CommitOptions{}); err != nil {
		t.Fatalf("commit: %v", err)
	}
	catalog, err := store.RebuildIndexes(ctx, "tenant-a")
	if err != nil {
		t.Fatalf("rebuild: %v", err)
	}
	keys := entityPageObjectKeys(catalog.EntityPages)
	if len(keys) != 1 || !strings.Contains(keys[0], "/packs/") {
		t.Fatalf("test requires one packed entity object, keys=%#v", keys)
	}

	objects := &countingMetaReadStore{ObjectStore: base}
	store.Objects = objects
	store.ConfigureIndexObjectCache(IndexObjectCacheConfig{MaxEntries: 16})
	for _, entity := range entities[:2] {
		lookup := &PersistedIndexLookup{
			Store: store, TenantID: "tenant-a",
			Version: catalog.Version, Catalog: catalog,
		}
		got, ok, err := lookup.GetEntity(ctx, entity.ID, nil)
		if err != nil || !ok || got.ID != entity.ID {
			t.Fatalf("lookup %q got=%#v ok=%v err=%v", entity.ID, got, ok, err)
		}
	}
	if got := objects.GetWithMetaCount(keys[0]); got != 1 {
		t.Fatalf("packed object reads = %d, want one shared raw-cache read", got)
	}
	store.indexCache.mu.Lock()
	entries := len(store.indexCache.data)
	store.indexCache.mu.Unlock()
	if entries != 1 {
		t.Fatalf("raw cache entries = %d, want one physical packed object", entries)
	}
}

func TestPackedRawObjectCacheKeepsLogicalVerificationSeparate(t *testing.T) {
	ctx := context.Background()
	objects := NewMemoryStore()
	store := NewTenantStore(objects, "test")
	store.ConfigureIndexObjectCache(IndexObjectCacheConfig{MaxEntries: 4})
	key := "test/tenants/tenant-a/indexes/parquet/versions/v7/entities/pages/packs/pack.parquet"
	data := []byte("packed parquet bytes")
	if err := objects.Put(ctx, key, data); err != nil {
		t.Fatalf("seed packed object: %v", err)
	}
	meta, err := objectMeta(ctx, objects, key)
	if err != nil {
		t.Fatalf("load packed object metadata: %v", err)
	}

	store.putVerifiedCachedIndexObject(
		"entity_page", "tenant-a", 7, key, "content-a", "schema-a", data, meta,
	)
	store.indexCache.revalidateTTL = 0
	if _, _, verified, ok, err := store.cachedIndexObjectWithVerification(
		ctx, "entity_page", "tenant-a", 7, key, "content-b", "schema-a",
	); err != nil || !ok || verified {
		t.Fatalf("second logical page cache verified=%v ok=%v err=%v, want shared but unverified", verified, ok, err)
	}
	if _, _, verified, ok, err := store.cachedIndexObjectWithVerification(
		ctx, "entity_page", "tenant-a", 7, key, "content-a", "schema-a",
	); err != nil || !ok || !verified {
		t.Fatalf("first logical page lost verification verified=%v ok=%v err=%v", verified, ok, err)
	}
	store.markCachedIndexObjectVerified(
		"entity_page", "tenant-a", 7, key, "content-b", "schema-a", meta.ETag,
	)
	if _, _, verified, ok, err := store.cachedIndexObjectWithVerification(
		ctx, "entity_page", "tenant-a", 7, key, "content-b", "schema-a",
	); err != nil || !ok || !verified {
		t.Fatalf("verified second logical page cache verified=%v ok=%v err=%v", verified, ok, err)
	}
}

func TestLatePackedObjectValidationDoesNotVerifyReplacement(t *testing.T) {
	ctx := t.Context()
	s := NewTenantStore(NewMemoryStore(), "test")
	defer s.StopBackground()
	s.ConfigureIndexObjectCache(IndexObjectCacheConfig{MaxEntries: 4, RevalidateTTL: time.Hour})
	const key = "test/tenants/a/indexes/parquet/versions/v7/entities/pages/packs/page.parquet"
	old := ObjectMeta{Key: key, Exists: true, ETag: "old"}
	next := ObjectMeta{Key: key, Exists: true, ETag: "new"}
	s.putCachedIndexObject("entity_page", "a", 7, key, "a", "schema", []byte("old bytes"), old)
	_, checked, verified, hit, err := s.cachedIndexObjectWithVerification(ctx, "entity_page", "a", 7, key, "a", "schema")
	if err != nil || !hit || verified || checked.ETag != old.ETag {
		t.Fatalf("first read: %+v hit=%v verified=%v err=%v", checked, hit, verified, err)
	}
	// Simulate another logical shard replacing the same physical cache
	// entry before the first HEAD and content validation finish.
	s.putCachedIndexObject("entity_page", "a", 7, key, "b", "schema", []byte("new bytes"), next)
	s.indexCache.markValidated(indexObjectCacheKey("entity_page", "a", 7, key, "a", "schema"), checked, time.Now())
	s.markCachedIndexObjectVerified("entity_page", "a", 7, key, "a", "schema", checked.ETag)
	data, meta, verified, hit, err := s.cachedIndexObjectWithVerification(ctx, "entity_page", "a", 7, key, "a", "schema")
	if err != nil || !hit || verified || meta.ETag != next.ETag || string(data) != "new bytes" {
		t.Fatalf("replacement: data=%s etag=%q verified=%v hit=%v err=%v", data, meta.ETag, verified, hit, err)
	}
}

func TestPackedEntityBatchReadsEachPhysicalObjectOnce(t *testing.T) {
	ctx := t.Context()
	base := NewMemoryStore()
	store := newParquetIndexTenantStore(base, "test")
	defer store.StopBackground()
	store.WriteEntityRecords = false
	entities := entitiesForDistinctShards("host", "batch-read", 12, entityShardID)
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: entities}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	catalog, err := store.RebuildIndexes(ctx, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	keys := entityPageObjectKeys(catalog.EntityPages)
	if len(keys) != 1 || len(catalog.EntityPages) != len(entities) {
		t.Fatalf("need one pack of distinct shards, got %d keys and %d pages", len(keys), len(catalog.EntityPages))
	}
	heads := &countingHeadStore{ObjectStore: base}
	reads := &countingMetaReadStore{ObjectStore: heads}
	store.Objects = reads
	store.s3IndexOptimizations = true
	store.ConfigureIndexObjectCache(IndexObjectCacheConfig{})
	store.entityPageCache = newConfiguredEntityPageCache(32)
	lookup := &PersistedIndexLookup{Store: store, TenantID: "tenant-a", Version: catalog.Version, Catalog: catalog}
	ids := []string{entities[0].ID}
	for i := len(entities) - 1; i >= 0; i-- {
		ids = append(ids, entities[i].ID)
	}
	rows := make([]graph.Entity, len(ids))
	check := func() {
		t.Helper()
		if ok, err := lookup.BorrowEntities(ctx, ids, rows); err != nil || !ok {
			t.Fatalf("borrow: ok=%v err=%v", ok, err)
		}
		for i, id := range ids {
			if rows[i].ID != id {
				t.Fatalf("row %d: got %q, want %q", i, rows[i].ID, id)
			}
		}
	}
	check()
	if got := reads.GetWithMetaCount(keys[0]); got != 1 {
		t.Errorf("cold pack GETs = %d, want 1", got)
	}
	expire := func() {
		cache := store.entityPageCache
		cache.mu.Lock()
		defer cache.mu.Unlock()
		for k, v := range cache.data {
			v.validatedAt = time.Time{}
			cache.data[k] = v
		}
	}
	expire()
	check()
	check()
	if got := heads.HeadCount(keys[0]); got != 1 {
		t.Errorf("expired pack HEADs = %d, want 1", got)
	}
	if err := base.Put(ctx, keys[0], []byte("replacement")); err != nil {
		t.Fatal(err)
	}
	expire()
	if ok, err := lookup.BorrowEntities(ctx, ids, rows); err == nil && ok {
		t.Fatal("trusted a replaced pack")
	}
}
