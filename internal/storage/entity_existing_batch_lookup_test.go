package storage

import (
	"context"
	"fmt"
	"testing"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

func TestGetExistingEntitiesAbsenceLegacyAndBrokenPage(t *testing.T) {
	ctx := context.Background()
	objects := NewMemoryStore()
	store := NewTenantStore(objects, "test")
	find := func(prefix, shard string) string {
		for i := 0; i < 10000; i++ {
			id := fmt.Sprintf("host:%s-%04d", prefix, i)
			if legacyIndexShardID(id) == shard {
				return id
			}
		}
		t.Fatal("fixture shard missing")
		return ""
	}
	legacyID := find("legacy", "80")
	currentID := find("current", "00")
	missingID := find("missing", "80")
	catalog := IndexCatalog{Version: 1}
	for _, id := range []string{legacyID, currentID} {
		shard := legacyIndexShardID(id)
		page := EntityPageData{LayoutVersion: CurrentObjectLayoutVersion, TenantID: "tenant-a", Shard: shard, Version: 1, Entities: []graph.Entity{{ID: id, Kind: "host", Fields: graph.Fields{"large": "payload"}}}}
		key := "test/existing-" + shard + ".parquet"
		writeParquetEntityPageForTest(t, ctx, store, key, page)
		hash := entityPageContentHash(page)
		schema := parquetEntityPageSchemaHash()
		catalog.EntityPages = append(catalog.EntityPages, EntityPageSpec{Shard: shard, Format: IndexFormatParquet, ContentHash: hash, SchemaHash: schema, EntityCount: 1, Objects: []IndexObject{{Role: "page", Key: key, ContentHash: hash, SchemaHash: schema}}})
	}
	lookup := &PersistedIndexLookup{Store: store, TenantID: "tenant-a", Version: 1, Catalog: catalog}
	ordered := make([]graph.Entity, 3)
	available, err := lookup.BorrowEntities(ctx, []string{legacyID, currentID, legacyID}, ordered)
	if err != nil || !available || ordered[0].ID != legacyID || ordered[1].ID != currentID || ordered[2].ID != legacyID {
		t.Fatalf("candidate order across shard layouts: %#v, %t, %v", ordered, available, err)
	}
	if available, err := lookup.BorrowEntities(ctx, []string{currentID, missingID}, ordered[:2]); err != nil || available {
		t.Fatalf("partial batch must trigger fallback: %t, %v", available, err)
	}
	got, available, err := lookup.GetExistingEntities(ctx, []string{legacyID, missingID, currentID}, []string{"id"})
	if err != nil || !available || len(got) != 2 || got[legacyID].ID != legacyID || got[currentID].ID != currentID || len(got[legacyID].Fields) != 0 {
		t.Fatalf("lookup: %#v %t %v", got, available, err)
	}
	if _, available, err := lookup.GetEntities(ctx, []string{currentID, missingID}, nil); err != nil || available {
		t.Fatalf("legacy contract changed: %t %v", available, err)
	}
	if err := objects.Delete(ctx, "test/existing-80.parquet"); err != nil {
		t.Fatal(err)
	}
	lookup = &PersistedIndexLookup{Store: NewTenantStore(objects, "test"), TenantID: "tenant-a", Version: 1, Catalog: catalog}
	if got, available, err := lookup.GetExistingEntities(ctx, []string{legacyID, currentID}, nil); err == nil || available || got != nil {
		t.Fatalf("broken page became absence: %#v %t %v", got, available, err)
	}
}
