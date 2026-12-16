package storage

import (
	"context"
	"fmt"
	"testing"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

var (
	benchmarkCatalogSpec EdgeShard
	benchmarkEntityValue any
)

func BenchmarkPersistedIndexLookupBatchCache(b *testing.B) {
	ctx := context.Background()
	store := newParquetIndexTenantStore(NewMemoryStore(), "bench")
	store.ConfigureIndexObjectCache(IndexObjectCacheConfig{MaxEntries: 16})
	var entities []graph.Entity
	var ids []string
	for i := 0; len(entities) < 128; i++ {
		id := fmt.Sprintf("host:batch-cache-%d", i)
		if entityShardID(id) != "2a" {
			continue
		}
		entities = append(entities, graph.Entity{ID: id, Kind: "host", Fields: graph.Fields{
			"hostname": id, "labels": map[string]any{"environment": "prod", "owners": []any{"ops", "db"}},
		}})
		ids = append(ids, id)
	}
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: entities}, CommitOptions{}); err != nil {
		b.Fatal(err)
	}
	catalog, err := store.RebuildIndexes(ctx, "tenant-a")
	if err != nil {
		b.Fatal(err)
	}
	for _, scenario := range []struct {
		name   string
		fields []string
	}{{"full", nil}, {"projected", []string{"fields.hostname"}}} {
		b.Run(scenario.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				lookup := &PersistedIndexLookup{Store: store, TenantID: "tenant-a", Version: catalog.Version, Catalog: catalog}
				result, ok, err := lookup.GetEntities(ctx, ids[:8], scenario.fields)
				if err != nil || !ok || len(result) != 8 {
					b.Fatalf("batch lookup ok=%v count=%d err=%v", ok, len(result), err)
				}
				benchmarkEntityValue = result
			}
		})
	}
}

func BenchmarkPersistedIndexLookupEdgeCatalog(b *testing.B) {
	catalog := benchmarkEdgeCatalog()
	lookup := &PersistedIndexLookup{Version: 1, Catalog: catalog}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		relations := lookup.relationTypesForShard("2a", nil)
		for _, relation := range relations {
			var ok bool
			benchmarkCatalogSpec, ok = lookup.catalogEdgeShardSpec(relation, "2a")
			if !ok {
				b.Fatal("catalog edge shard missing")
			}
		}
	}
}

func BenchmarkPersistedIndexLookupEdgeCatalogCold(b *testing.B) {
	catalog := benchmarkEdgeCatalog()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		lookup := &PersistedIndexLookup{Version: 1, Catalog: catalog}
		relations := lookup.relationTypesForShard("2a", nil)
		for _, relation := range relations {
			benchmarkCatalogSpec, _ = lookup.catalogEdgeShardSpec(relation, "2a")
		}
	}
}

func benchmarkEdgeCatalog() IndexCatalog {
	catalog := IndexCatalog{Version: 1}
	for relation := 0; relation < 256; relation++ {
		for shard := 0; shard < indexShardBuckets; shard++ {
			catalog.EdgeShards = append(catalog.EdgeShards, EdgeShard{
				RelationType: fmt.Sprintf("relation-%03d", relation),
				Shard:        fmt.Sprintf("%02x", shard),
			})
		}
	}
	return catalog
}

func BenchmarkTrimEntityFieldsWideProjection(b *testing.B) {
	entity := graph.Entity{
		ID:              "host:wide",
		Kind:            "host",
		Fields:          graph.Fields{},
		FieldWriteModes: map[string]string{},
		FieldSources:    map[string]graph.FieldSource{},
		Identity:        map[string]any{"hostname": "wide"},
	}
	for i := 0; i < 512; i++ {
		name := fmt.Sprintf("field-%03d", i)
		entity.Fields[name] = map[string]any{"values": []any{i, name, true}}
		entity.FieldWriteModes[name] = "replace"
		entity.FieldSources[name] = graph.FieldSource{Source: "benchmark"}
	}
	projection := []string{"field-256"}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		projected := trimEntityFields(entity, projection)
		benchmarkEntityValue = projected.Fields["field-256"]
	}
}

func TestPersistedIndexLookupCachesEdgeCatalogPerShard(t *testing.T) {
	lookup := &PersistedIndexLookup{Catalog: IndexCatalog{EdgeShards: []EdgeShard{
		{RelationType: "runs_on", Shard: "2a", ContentHash: "first"},
		{RelationType: "depends_on", Shard: "2a"},
		{RelationType: "runs_on", Shard: "2a", ContentHash: "duplicate"},
		{RelationType: "ignored", Shard: "2b"},
	}}}

	relations := lookup.relationTypesForShard("2a", nil)
	if len(relations) != 2 || relations[0] != "depends_on" || relations[1] != "runs_on" {
		t.Fatalf("relations = %#v", relations)
	}
	filtered := lookup.relationTypesForShard("2a", map[string]struct{}{"runs_on": {}})
	if len(filtered) != 1 || filtered[0] != "runs_on" {
		t.Fatalf("filtered relations = %#v", filtered)
	}
	spec, ok := lookup.catalogEdgeShardSpec("runs_on", "2a")
	if !ok || spec.ContentHash != "first" {
		t.Fatalf("edge spec = %#v, ok=%v", spec, ok)
	}
}

func TestTrimEntityFieldsKeepsProjectedValuesIsolated(t *testing.T) {
	entity := graph.Entity{
		Fields: graph.Fields{
			"keep": map[string]any{"nested": []any{"original"}},
			"drop": "unused",
		},
		FieldWriteModes: map[string]string{"keep": "replace", "drop": "merge"},
		FieldSources: map[string]graph.FieldSource{
			"keep": {Source: "collector-a"},
			"drop": {Source: "collector-b"},
		},
	}

	projected := trimEntityFields(entity, []string{"keep"})
	if len(projected.Fields) != 1 || len(projected.FieldSources) != 1 || len(projected.FieldWriteModes) != 1 {
		t.Fatalf("projected entity = %#v", projected)
	}
	if _, ok := projected.FieldWriteModes["drop"]; ok {
		t.Fatalf("projection kept dropped write mode: %#v", projected.FieldWriteModes)
	}
	projected.Fields["keep"].(map[string]any)["nested"].([]any)[0] = "changed"
	projected.FieldWriteModes["keep"] = "changed"

	original := entity.Fields["keep"].(map[string]any)["nested"].([]any)[0]
	if original != "original" || entity.FieldWriteModes["keep"] != "replace" {
		t.Fatalf("projection aliases source entity: %#v", entity)
	}
}

func BenchmarkOverlayFieldPage(b *testing.B) {
	ctx := b.Context()
	store := newParquetIndexTenantStore(NewMemoryStore(), "bench")
	defer store.StopBackground()
	store.s3IndexOptimizations = true
	store.ConfigureIndexObjectCache(IndexObjectCacheConfig{MaxEntries: 64})
	entities := make([]graph.Entity, 5000)
	for i := range entities {
		entities[i] = graph.Entity{ID: fmt.Sprintf("host:%05d", i), Kind: "host", Fields: graph.Fields{"env": "prod"}}
	}
	_, err := store.Commit(ctx, "a", graph.Mutations{
		UpsertCITypes:  []graph.CIType{{Name: "host", Fields: map[string]graph.FieldSpec{"env": {Type: "string", Indexed: true}}}},
		UpsertEntities: entities,
	}, CommitOptions{})
	if err != nil {
		b.Fatal(err)
	}
	catalog, err := store.RebuildIndexes(ctx, "a")
	if err != nil {
		b.Fatal(err)
	}
	base := &PersistedIndexLookup{Store: store, TenantID: "a", Version: catalog.Version, Catalog: catalog}
	delta := &CommitTailDelta{BaseVersion: catalog.Version, TargetVersion: catalog.Version + 1, TouchedEntityIDs: map[string]struct{}{"host:03002": {}, "host:03005": {}}, UpsertedEntities: map[string]graph.Entity{"host:03005": entities[3005]}}
	lookup := &DeltaOverlayLookup{Base: base, Delta: delta}
	for _, tc := range []struct {
		name  string
		match func(context.Context, string, string, []any) ([]string, bool, error)
		count int
	}{
		{"owned", base.MatchFieldIndex, len(entities)},
		{"borrowed", base.BorrowFieldIndex, len(entities)},
		{"merged", lookup.MatchFieldIndex, len(entities) - 1},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				ids, ok, err := tc.match(ctx, "host", "env", []any{"prod"})
				if err != nil || !ok || len(ids) != tc.count {
					b.Fatalf("got %d IDs, ok=%t, err=%v", len(ids), ok, err)
				}
			}
		})
	}
	for _, from := range []string{"", "host:03000"} {
		b.Run("cursor="+from, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				n := 0
				ok, err := lookup.VisitFieldIndex(ctx, "host", "env", []any{"prod"}, from, func(id string) (bool, error) {
					n++
					return n < 20, nil
				})
				if err != nil || !ok || n != 20 {
					b.Fatalf("got %d IDs, ok=%t, err=%v", n, ok, err)
				}
			}
		})
	}
}
