package storage

import (
	"bytes"
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

func BenchmarkArch_ImmutableBlockCacheHit1MiBParallel(b *testing.B) {
	cache, err := NewImmutableBlockCache(ImmutableBlockCacheConfig{MaxMemBytes: 32 << 20})
	if err != nil {
		b.Fatal(err)
	}
	payload := bytes.Repeat([]byte("A"), 1<<20)
	key := "graphdb/tenants/t-bench/snapshots/sharded/v1/entities/pages/00.parquet"
	cache.PutObject(key, payload)

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			data, ok := cache.GetObject(key)
			if !ok || len(data) != len(payload) {
				b.Fatalf("unexpected cache miss len=%d ok=%v", len(data), ok)
			}
		}
	})
}

func BenchmarkArch_TenantCostTrackerRecordOpParallel(b *testing.B) {
	tracker := NewTenantCostTracker()
	keys := make([]string, 32)
	for i := range keys {
		keys[i] = fmt.Sprintf("graphdb/tenants/tenant-%02d/snapshots/sharded/v1/entities/pages/00.parquet", i)
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			tracker.RecordObjectOp("get", keys[i&31], 65536, 0)
			i++
		}
	})
}

func BenchmarkArch_PITRLoadAtVersionReplay(b *testing.B) {
	ctx := context.Background()
	mem := NewMemoryStore()
	store := NewTenantStore(mem, "graphdb")

	// Seed 200 entities at v1 + compact, then 60 incremental commits (v2..v61) + compact at v40.
	entities := make([]graph.Entity, 200)
	for i := range entities {
		entities[i] = graph.Entity{ID: fmt.Sprintf("host:%03d", i), Kind: "host", Fields: graph.Fields{"seq": 0}}
	}
	t0 := time.Date(2026, 12, 13, 10, 0, 0, 0, time.UTC)
	if _, err := store.Commit(WithMutationTime(ctx, t0), "t-bench-pitr", graph.Mutations{
		UpsertCITypes:  []graph.CIType{{Name: "host"}},
		UpsertEntities: entities,
	}, CommitOptions{}); err != nil {
		b.Fatal(err)
	}
	if _, err := store.Compact(ctx, "t-bench-pitr"); err != nil {
		b.Fatal(err)
	}
	for v := 2; v <= 61; v++ {
		if _, err := store.Commit(WithMutationTime(ctx, t0.Add(time.Duration(v)*time.Second)), "t-bench-pitr", graph.Mutations{
			UpsertEntities: []graph.Entity{{ID: fmt.Sprintf("host:%03d", v%200), Kind: "host", Fields: graph.Fields{"seq": v}}},
		}, CommitOptions{}); err != nil {
			b.Fatal(err)
		}
		if v == 40 {
			if _, err := store.Compact(ctx, "t-bench-pitr"); err != nil {
				b.Fatal(err)
			}
		}
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		g, _, err := store.LoadAtVersion(ctx, "t-bench-pitr", 58)
		if err != nil || g.Entities.Len() != 200 {
			b.Fatalf("LoadAtVersion(58): err=%v", err)
		}
	}
}

func BenchmarkArch_DeltaOverlayHubEdgeLookup(b *testing.B) {
	ctx := context.Background()
	mem := NewMemoryStore()
	store := NewTenantStore(mem, "graphdb")

	entities := make([]graph.Entity, 120)
	edges := make([]graph.Edge, 0, 119)
	entities[0] = graph.Entity{ID: "hub:0", Kind: "host", Fields: graph.Fields{"env": "prod"}}
	for i := 1; i < len(entities); i++ {
		id := fmt.Sprintf("leaf:%03d", i)
		entities[i] = graph.Entity{ID: id, Kind: "host", Fields: graph.Fields{"env": "prod"}}
		edges = append(edges, graph.Edge{ID: fmt.Sprintf("e:%03d", i), Type: "links", From: "hub:0", To: id})
	}
	if _, err := store.Commit(ctx, "t-bench-delta", graph.Mutations{
		UpsertCITypes:       []graph.CIType{{Name: "host", Fields: map[string]graph.FieldSpec{"env": {Type: "string", Indexed: true}}}},
		UpsertRelationTypes: []graph.RelationType{{Name: "links", FromKind: "host", ToKind: "host", Directed: true}},
		UpsertEntities:      entities,
		UpsertEdges:         edges,
	}, CommitOptions{}); err != nil {
		b.Fatal(err)
	}
	if _, err := store.Compact(ctx, "t-bench-delta"); err != nil {
		b.Fatal(err)
	}
	if _, err := store.RebuildIndexes(ctx, "t-bench-delta"); err != nil {
		b.Fatal(err)
	}
	catKey := store.indexCatalogKey("t-bench-delta")
	revKey := store.reverseIndexCatalogKey("t-bench-delta")
	savedCat, _ := mem.Get(ctx, catKey)
	savedRev, _ := mem.Get(ctx, revKey)

	if _, err := store.Commit(ctx, "t-bench-delta", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "leaf:new", Kind: "host", Fields: graph.Fields{"env": "prod"}}},
		UpsertEdges:    []graph.Edge{{ID: "e:new", Type: "links", From: "hub:0", To: "leaf:new"}},
	}, CommitOptions{}); err != nil {
		b.Fatal(err)
	}
	_ = mem.Put(ctx, catKey, savedCat)
	_ = mem.Put(ctx, revKey, savedRev)

	reader := NewTenantStore(mem, "graphdb")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		opts, ver, ok := reader.QueryOptions(ctx, "t-bench-delta", 2, true)
		if !ok || ver != 2 {
			b.Fatalf("QueryOptions: ok=%v ver=%d", ok, ver)
		}
		if _, found, err := opts.EntityLookup.GetEntity(ctx, "leaf:new", nil); err != nil || !found {
			b.Fatalf("GetEntity: found=%v err=%v", found, err)
		}
	}
}
