package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

func TestFinishEdgeShardsHasStableOrder(t *testing.T) {
	for attempt := 0; attempt < 32; attempt++ {
		shards := finishEdgeShards(map[string]*EdgeShardData{
			"z\x0000": {RelationType: "z", Shard: "00"},
			"a\x00ff": {RelationType: "a", Shard: "ff"},
			"a\x0000": {RelationType: "a", Shard: "00", Edges: []graph.Edge{{ID: "b"}, {ID: "a"}}},
		})
		if shards[0].RelationType != "a" || shards[0].Shard != "00" ||
			shards[1].RelationType != "a" || shards[1].Shard != "ff" ||
			shards[2].RelationType != "z" || shards[2].Shard != "00" ||
			shards[0].Edges[0].ID != "a" {
			t.Fatalf("unstable shard or edge order: %#v", shards)
		}
	}
}

func TestShardedSnapshotRetryAcceptsLegacyCatalogOrder(t *testing.T) {
	ctx := context.Background()
	store := NewTenantStore(NewMemoryStore(), "test")
	mutations := graph.Mutations{UpsertEntities: []graph.Entity{
		{ID: "host:a", Kind: "host"}, {ID: "host:b", Kind: "host"},
	}}
	for i := 0; i < 12; i++ {
		mutations.UpsertRelationTypes = append(mutations.UpsertRelationTypes, graph.RelationType{
			Name: fmt.Sprintf("relation-%02d", i), FromKind: "host", ToKind: "host", Directed: true,
		})
		mutations.UpsertEdges = append(mutations.UpsertEdges, graph.Edge{
			ID: fmt.Sprintf("edge-%02d", i), Type: fmt.Sprintf("relation-%02d", i),
			From: "host:a", To: "host:b",
		})
	}
	manifest, err := store.Commit(ctx, "tenant-a", mutations, CommitOptions{})
	if err != nil {
		t.Fatal(err)
	}
	g, _, err := store.Load(ctx, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	// Simulate objects left behind before manifest publication. Older writers
	// emitted this same directory in arbitrary map iteration order.
	catalog, err := store.putShardedSnapshot(ctx, "tenant-a", g.Snapshot())
	if err != nil {
		t.Fatal(err)
	}
	catalog.EdgeShards[0], catalog.EdgeShards[1] = catalog.EdgeShards[1], catalog.EdgeShards[0]
	legacy, err := marshalParquetShardedSnapshotCatalog(ctx, catalog)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Objects.Put(ctx, catalog.Key, legacy); err != nil {
		t.Fatal(err)
	}
	decoded, err := decodeShardedSnapshotCatalogObject(ctx, legacy)
	if err != nil || !reflect.DeepEqual(decoded.EdgeShards, catalog.EdgeShards) {
		t.Fatalf("legacy catalog must remain readable in its original order: %v", err)
	}
	for attempt := 0; attempt < 8; attempt++ {
		if _, err := store.putShardedSnapshot(ctx, "tenant-a", g.Snapshot()); err != nil {
			t.Fatalf("identical snapshot retry %d: %v", attempt, err)
		}
	}
	compacted, err := store.Compact(ctx, "tenant-a")
	if err != nil {
		t.Fatalf("resume compact: %v", err)
	}
	if compacted.SnapshotVersion != manifest.Version || ManifestCommitTailLength(compacted) != 0 {
		t.Fatalf("compaction did not publish and clear the tail: %#v", compacted)
	}
	stored, err := store.Objects.Get(ctx, catalog.Key)
	if err != nil || !bytes.Equal(stored, legacy) {
		t.Fatalf("equivalent legacy catalog was overwritten: %v", err)
	}
	reader := NewTenantStore(store.Objects, "test")
	loaded, _, err := reader.Load(ctx, "tenant-a")
	if err != nil {
		t.Fatalf("load compacted legacy snapshot: %v", err)
	}
	if loaded.Entities.Len() != 2 || loaded.Edges.Len() != 12 {
		t.Fatalf("unexpected reloaded graph: %d entities, %d edges", loaded.Entities.Len(), loaded.Edges.Len())
	}
}

func TestSnapshotCatalogRetryOnlyIgnoresOrder(t *testing.T) {
	ctx := context.Background()
	original := ShardedSnapshotCatalog{
		LayoutVersion: CurrentObjectLayoutVersion, TenantID: "tenant-a", Version: 582,
		Key: "test/tenants/tenant-a/snapshots/sharded/v582/catalog.parquet", Format: snapshotFormatParquetSharded,
		UpdatedAt: time.Date(2026, 9, 11, 2, 0, 0, 0, time.UTC),
		Schema:    SnapshotSchemaSpec{Key: "schema.parquet", Format: "parquet", ContentHash: "schema-hash"},
		EntityPages: []SnapshotEntityPageSpec{
			{Shard: "00", Key: "test/tenants/tenant-a/snapshots/sharded/v581/entities/00", Format: "parquet", EntityCount: 2, ContentHash: "entity-00"},
			{Shard: "ff", Key: "entities/ff", Format: "parquet", EntityCount: 1, ContentHash: "entity-ff"},
		},
		EdgeShards: []SnapshotEdgeShardSpec{
			{RelationType: "a", Shard: "00", Key: "edges/a/00", Format: "parquet", EdgeCount: 2, ContentHash: "edge-a"},
			{RelationType: "b", Shard: "00", Key: "edges/b/00", Format: "parquet", EdgeCount: 1, ContentHash: "edge-b"},
		},
	}
	tests := []struct {
		name       string
		change     func(*ShardedSnapshotCatalog)
		equivalent bool
	}{
		{"identical", func(*ShardedSnapshotCatalog) {}, true},
		{"same_content_different_shard_version", func(c *ShardedSnapshotCatalog) {
			c.EntityPages[0].Key = strings.Replace(c.EntityPages[0].Key, "/v581/", "/v582/", 1)
		}, true},
		{"reordered", func(c *ShardedSnapshotCatalog) {
			c.EntityPages[0], c.EntityPages[1] = c.EntityPages[1], c.EntityPages[0]
			c.EdgeShards[0], c.EdgeShards[1] = c.EdgeShards[1], c.EdgeShards[0]
		}, true},
		{"tenant", func(c *ShardedSnapshotCatalog) { c.TenantID = "tenant-b" }, false},
		{"version", func(c *ShardedSnapshotCatalog) { c.Version++ }, false},
		{"key", func(c *ShardedSnapshotCatalog) { c.Key += "-different" }, false},
		{"format", func(c *ShardedSnapshotCatalog) { c.Format += "-different" }, false},
		{"timestamp", func(c *ShardedSnapshotCatalog) { c.UpdatedAt = c.UpdatedAt.Add(time.Second) }, false},
		{"schema", func(c *ShardedSnapshotCatalog) { c.Schema.ContentHash += "-different" }, false},
		{"entity_hash", func(c *ShardedSnapshotCatalog) { c.EntityPages[0].ContentHash += "-different" }, false},
		{"entity_count", func(c *ShardedSnapshotCatalog) { c.EntityPages[0].EntityCount++ }, false},
		{"entity_key", func(c *ShardedSnapshotCatalog) { c.EntityPages[0].Key += "-different" }, false},
		{"missing_entity_page", func(c *ShardedSnapshotCatalog) { c.EntityPages = c.EntityPages[:1] }, false},
		{"duplicate_entity_page", func(c *ShardedSnapshotCatalog) { c.EntityPages[1] = c.EntityPages[0] }, false},
		{"edge_hash", func(c *ShardedSnapshotCatalog) { c.EdgeShards[0].ContentHash += "-different" }, false},
		{"edge_count", func(c *ShardedSnapshotCatalog) { c.EdgeShards[0].EdgeCount++ }, false},
		{"edge_relation", func(c *ShardedSnapshotCatalog) { c.EdgeShards[0].RelationType += "-different" }, false},
		{"edge_shard", func(c *ShardedSnapshotCatalog) { c.EdgeShards[0].Shard += "-different" }, false},
		{"duplicate_edge_shard", func(c *ShardedSnapshotCatalog) { c.EdgeShards[1] = c.EdgeShards[0] }, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := NewTenantStore(NewMemoryStore(), "test")
			if _, err := store.putShardedSnapshotCatalogIfAbsentOrSame(ctx, original.Key, original); err != nil {
				t.Fatal(err)
			}
			before, err := store.Objects.Get(ctx, original.Key)
			if err != nil {
				t.Fatal(err)
			}
			candidate := normalizeShardedSnapshotCatalog(original)
			tt.change(&candidate)
			unchanged := normalizeShardedSnapshotCatalog(candidate)
			persisted, err := store.putShardedSnapshotCatalogIfAbsentOrSame(ctx, original.Key, candidate)
			if tt.equivalent && err != nil || !tt.equivalent && !errors.Is(err, ErrConflict) {
				t.Fatalf("equivalent=%v, err=%v", tt.equivalent, err)
			}
			if tt.equivalent && (!reflect.DeepEqual(persisted.EntityPages, original.EntityPages) || !reflect.DeepEqual(persisted.EdgeShards, original.EdgeShards)) {
				t.Fatal("retry returned references different from the persisted catalog")
			}
			if !reflect.DeepEqual(candidate, unchanged) {
				t.Fatal("comparison mutated caller's catalog")
			}
			after, err := store.Objects.Get(ctx, original.Key)
			if err != nil || !bytes.Equal(before, after) {
				t.Fatalf("existing catalog overwritten: %v", err)
			}
		})
	}
	t.Run("corrupt_existing_catalog", func(t *testing.T) {
		store := NewTenantStore(NewMemoryStore(), "test")
		corrupt := []byte("PAR1broken-parquetPAR1")
		if err := store.Objects.Put(ctx, original.Key, corrupt); err != nil {
			t.Fatal(err)
		}
		_, err := store.putShardedSnapshotCatalogIfAbsentOrSame(ctx, original.Key, original)
		if !errors.Is(err, ErrConflict) || !strings.Contains(err.Error(), "decode") {
			t.Fatalf("want conflict with decode cause, got %v", err)
		}
		stored, err := store.Objects.Get(ctx, original.Key)
		if err != nil || !bytes.Equal(stored, corrupt) {
			t.Fatalf("corrupt catalog overwritten: %v", err)
		}
	})
}

func TestSnapshotRetryAcrossPackPolicies(t *testing.T) {
	ctx := t.Context()
	const tenant = "tenant-a"
	changes := graph.Mutations{UpsertRelationTypes: []graph.RelationType{{Name: "links", FromKind: "host", ToKind: "host"}}}
	for i := 0; i < 80; i++ {
		id := fmt.Sprintf("host:%d", i)
		changes.UpsertEntities = append(changes.UpsertEntities, graph.Entity{ID: id, Kind: "host"})
		if i > 0 {
			changes.UpsertEdges = append(changes.UpsertEdges, graph.Edge{ID: fmt.Sprintf("edge:%d", i), Type: "links", From: id, To: "host:0"})
		}
	}
	for _, packed := range []bool{true, false} {
		t.Run(fmt.Sprintf("initialPack=%v", packed), func(t *testing.T) {
			store := NewTenantStore(NewMemoryStore(), "test")
			store.s3IndexOptimizations = packed
			if _, err := store.Commit(ctx, tenant, changes, CommitOptions{}); err != nil {
				t.Fatal(err)
			}
			g, _, err := store.Load(ctx, tenant)
			if err != nil {
				t.Fatal(err)
			}
			// A restart can change the packing policy after staging the catalog.
			before, err := store.putShardedSnapshot(ctx, tenant, g.Snapshot())
			if err != nil {
				t.Fatal(err)
			}
			store.s3IndexOptimizations = !packed
			retry, err := store.putShardedSnapshot(ctx, tenant, g.Snapshot())
			if err != nil || !reflect.DeepEqual(retry.EntityPages, before.EntityPages) || !reflect.DeepEqual(retry.EdgeShards, before.EdgeShards) {
				t.Fatalf("retry did not return actual persisted references: %v", err)
			}
			if _, err = store.Compact(ctx, tenant); err != nil {
				t.Fatal(err)
			}
			reader := NewTenantStore(store.Objects, "test")
			got, _, err := reader.Load(ctx, tenant)
			if err != nil || got.Entities.Len() != 80 || got.Edges.Len() != 79 {
				t.Fatalf("reopen: %v", err)
			}
			if !packed {
				return
			}
			bad := normalizeShardedSnapshotCatalog(before)
			key := bad.EntityPages[0].Key
			if !strings.Contains(key, "/pack_") {
				t.Fatal("fixture needs a packed object")
			}
			bad.EntityPages[0].Key = store.snapshotEntityPageKey(tenant, 1, bad.EntityPages[0].Shard)
			if _, err = store.putShardedSnapshotCatalogIfAbsentOrSame(ctx, before.Key, bad); !errors.Is(err, ErrConflict) {
				t.Fatalf("partially relabeled pack accepted: %v", err)
			}
			if err = store.Objects.Put(ctx, key, []byte("truncated")); err != nil {
				t.Fatal(err)
			}
			store.s3IndexOptimizations = true
			if _, err = store.putShardedSnapshot(ctx, tenant, g.Snapshot()); !errors.Is(err, ErrConflict) {
				t.Fatalf("corrupt immutable snapshot part accepted: %v", err)
			}
		})
	}
}
