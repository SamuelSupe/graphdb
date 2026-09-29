package storage

import (
	"context"
	"testing"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
)

func TestEntityPageCacheReusesUnchangedObjectsAcrossCatalogVersions(t *testing.T) {
	ctx := context.Background()
	base := NewMemoryStore()
	store := NewTenantStore(base, "test")
	entities := entitiesForDistinctShards("host", "version-cache", 8, entityShardID)
	if _, err := store.Commit(ctx, "a", graph.Mutations{UpsertEntities: entities}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	catalog, err := store.RebuildIndexes(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	objects := &countingMetaReadStore{ObjectStore: base}
	store.Objects = objects
	store.ConfigureIndexObjectCache(IndexObjectCacheConfig{MaxEntries: 64})
	for _, version := range []int64{catalog.Version, catalog.Version + 1} {
		current := catalog
		current.Version = version
		lookup := &PersistedIndexLookup{Store: store, TenantID: "a", Version: version, Catalog: current}
		visited := 0
		ok, err := lookup.VisitEntities(ctx, "host", nil, "", func(graph.Entity) (bool, error) { visited++; return true, nil })
		if err != nil || !ok || visited != len(entities) {
			t.Fatalf("visit=%d ok=%v err=%v", visited, ok, err)
		}
	}
	for _, key := range entityPageObjectKeys(catalog.EntityPages) {
		if got := objects.GetWithMetaCount(key); got != 1 {
			t.Fatalf("object read %d times, want 1", got)
		}
	}
	store.entityPageCache.mu.Lock()
	entries := len(store.entityPageCache.data)
	store.entityPageCache.mu.Unlock()
	if entries != len(catalog.EntityPages) {
		t.Fatalf("decoded entries=%d, want %d", entries, len(catalog.EntityPages))
	}
	// Reuse must still notice an object removed by GC after the revalidation
	// interval; a higher catalog version is not permission to serve stale bytes.
	store.entityPageCache.revalidateAfter = 0
	store.indexCache.revalidateTTL = 0
	for _, key := range entityPageObjectKeys(catalog.EntityPages) {
		if err := base.Delete(ctx, key); err != nil {
			t.Fatal(err)
		}
	}
	current := catalog
	current.Version++
	lookup := &PersistedIndexLookup{Store: store, TenantID: "a", Version: current.Version, Catalog: current}
	if _, ok, err := lookup.GetEntity(ctx, entities[0].ID, nil); err != nil || ok {
		t.Fatalf("removed object was served from cross-version cache: ok=%v err=%v", ok, err)
	}
}

func TestIndexCacheCrossVersionReuseRetainsValidationBoundaries(t *testing.T) {
	ctx := context.Background()
	store := NewTenantStore(NewMemoryStore(), "test")
	store.ConfigureIndexObjectCache(IndexObjectCacheConfig{MaxEntries: 16})
	key := store.parquetEntityPageVersionKey("a", 7, "00")
	store.putCachedIndexObject("entity_page", "a", 7, key, "hash", "schema", []byte("bytes"), ObjectMeta{})
	store.putCachedEntityPage("a", 7, key, "hash", "schema", EntityPageData{TenantID: "a", Version: 7}, "etag")
	for _, test := range []struct {
		name, tenant, key, hash, schema string
		version                         int64
		hit                             bool
	}{
		{"later_catalog", "a", key, "hash", "schema", 9, true},
		{"older_catalog", "a", key, "hash", "schema", 6, false},
		{"other_tenant", "b", key, "hash", "schema", 9, false},
		{"other_content", "a", key, "different", "schema", 9, false},
		{"other_schema", "a", key, "hash", "different", 9, false},
		{"other_object", "a", store.parquetEntityPageVersionKey("a", 8, "00"), "hash", "schema", 9, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, _, hit, err := store.cachedIndexObject(ctx, "entity_page", test.tenant, test.version, test.key, test.hash, test.schema)
			if err != nil || hit != test.hit {
				t.Fatalf("raw hit=%v err=%v", hit, err)
			}
			_, _, hit = store.borrowCachedEntityPage(test.tenant, test.version, test.key, test.hash, test.schema)
			if hit != test.hit {
				t.Fatalf("decoded hit=%v", hit)
			}
		})
	}
	// Legacy mutable paths must NOT opt into cross-version reuse.
	store.putCachedEntityPage("a", 7, "legacy/page", "hash", "schema", EntityPageData{}, "etag")
	if _, _, hit := store.borrowCachedEntityPage("a", 8, "legacy/page", "hash", "schema"); hit {
		t.Fatal("mutable page reused across versions")
	}
}
