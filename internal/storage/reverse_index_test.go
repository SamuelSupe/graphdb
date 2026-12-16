package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"github.com/SamuelSupe/graphdb/v3/internal/query"
)

func TestReverseIndexGCUsesCurrentCatalogAndRetainsUnpublishedVersions(t *testing.T) {
	ctx := context.Background()
	base := NewMemoryStore()
	objects := NewWriterObjectCache(base, WriterObjectCacheConfig{MaxKeys: 128, NegativeTTL: time.Minute})
	store := NewTenantStore(objects, "test")
	const tenant = "tenant-a"
	if _, err := store.InitTenant(ctx, tenant); err != nil {
		t.Fatal(err)
	}
	if _, err := store.GetReverseIndexCatalog(ctx, tenant, 0); !errors.Is(err, ErrNotFound) {
		t.Fatalf("reverse catalog before publication: %v", err)
	}
	orphan := store.reverseEdgeShardVersionKey(tenant, 1, "rel", "orphan")
	online := store.reverseEdgeShardVersionKey(tenant, 1, "rel", "live")
	current := store.reverseEdgeShardVersionKey(tenant, 2, "rel", "new")
	future := store.reverseEdgeShardVersionKey(tenant, 3, "rel", "future")
	for _, key := range []string{orphan, online, current, future} {
		if err := base.Put(ctx, key, []byte("page")); err != nil {
			t.Fatal(err)
		}
	}
	data, err := json.Marshal(ReverseIndexCatalog{
		LayoutVersion: reverseIndexLayoutVersion, TenantID: tenant, Version: 2,
		EdgeShards: []EdgeShard{{
			RelationType: "rel", Shard: "live", EdgeCount: 1, ContentHash: "hash",
			Objects: []IndexObject{{Key: online, ContentHash: "hash"}},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := base.Put(ctx, store.reverseIndexCatalogKey(tenant), data); err != nil {
		t.Fatal(err)
	}
	if _, err := store.RunGC(ctx, tenant, GCOptions{CleanupIndexOrphans: true}); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{online, current, future} {
		if _, err := base.Get(ctx, key); err != nil {
			t.Fatalf("retained object %s: %v", key, err)
		}
	}
	if _, err := base.Get(ctx, orphan); !errors.Is(err, ErrNotFound) {
		t.Fatalf("retired orphan: %v", err)
	}
}

func TestPersistedReverseIndexSupportsLazyBidirectionalTraversal(t *testing.T) {
	ctx := context.Background()
	store := NewTenantStore(NewMemoryStore(), "test")
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertRelationTypes: []graph.RelationType{
			{Name: "runs_on", FromKind: "service", ToKind: "host", Directed: true, ImpactDirection: "forward"},
			{Name: "owned_by", FromKind: "service", ToKind: "team", Directed: true, ImpactDirection: "reverse"},
		},
		UpsertEntities: []graph.Entity{
			{ID: "service:api", Kind: "service"},
			{ID: "host:app", Kind: "host"},
			{ID: "team:platform", Kind: "team"},
		},
		UpsertEdges: []graph.Edge{
			{Type: "runs_on", From: "service:api", To: "host:app"},
			{Type: "owned_by", From: "service:api", To: "team:platform"},
		},
	}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	catalog, err := store.RebuildIndexes(ctx, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	reverse, err := store.GetReverseIndexCatalog(ctx, "tenant-a", catalog.Version)
	if err != nil {
		t.Fatal(err)
	}
	lookup := &PersistedIndexLookup{Store: store, TenantID: "tenant-a", Version: catalog.Version, Catalog: catalog, ReverseCatalog: &reverse}
	out, ok, err := lookup.OutEdges(ctx, "service:api", map[string]struct{}{"runs_on": {}})
	if err != nil || !ok || len(out) != 1 || out[0].To != "host:app" {
		t.Fatalf("out=%#v ok=%v err=%v", out, ok, err)
	}
	in, ok, err := lookup.InEdges(ctx, "host:app", map[string]struct{}{"runs_on": {}})
	if err != nil || !ok || len(in) != 1 || in[0].From != "service:api" {
		t.Fatalf("in=%#v ok=%v err=%v", in, ok, err)
	}

	stats := catalog.PlannerStats()
	for _, shard := range reverse.EdgeShards {
		stats.ReverseEdgeShards = append(stats.ReverseEdgeShards, query.PlannerEdgeStat{
			RelationType:    shard.RelationType,
			ImpactDirection: shard.ImpactDirection,
			Shard:           shard.Shard,
			EdgeCount:       shard.EdgeCount,
		})
	}
	empty := graph.New()
	empty.Version = catalog.Version
	options := query.ExecuteOptions{PlannerStats: stats, IndexLookup: lookup, EntityLookup: lookup}
	response, err := query.ExecuteContextWithOptions(ctx, empty, query.Request{
		Op: "traverse", ID: "service:api", Direction: "out", RelationType: "runs_on", Depth: 1, Limit: 10,
	}, options)
	if err != nil || len(response.Results) != 1 || response.Results[0].Path == nil {
		t.Fatalf("lazy outgoing response=%#v err=%v", response, err)
	}
	response, err = query.ExecuteContextWithOptions(ctx, empty, query.Request{
		Op: "impact", ID: "service:api", Direction: "out", RelationType: "runs_on", Depth: 1, Limit: 10,
	}, options)
	if err != nil || len(response.Results) != 1 || response.Results[0].Path == nil {
		t.Fatalf("lazy impact response=%#v err=%v", response, err)
	}
	response, err = query.ExecuteContextWithOptions(ctx, empty, query.Request{
		Op: "impact", ID: "team:platform", Direction: "out", RelationType: "owned_by", Depth: 1, Limit: 10,
	}, options)
	if err != nil || len(response.Results) != 1 || response.Results[0].Path == nil ||
		response.Results[0].Path.Entities[1].ID != "service:api" {
		t.Fatalf("lazy reverse impact response=%#v err=%v", response, err)
	}
	response, err = query.ExecuteContextWithOptions(ctx, empty, query.Request{
		Op: "traverse", ID: "host:app", Direction: "in", RelationType: "runs_on", Depth: 1, Limit: 10,
	}, options)
	if err != nil || len(response.Results) != 1 || response.Results[0].Path == nil || response.Results[0].Path.Entities[1].ID != "service:api" {
		t.Fatalf("lazy reverse response=%#v err=%v", response, err)
	}
	response, err = query.ExecuteContextWithOptions(ctx, empty, query.Request{
		Op:    "pattern",
		Kind:  "host",
		Where: []query.Filter{{Field: "id", Op: "eq", Value: "host:app"}},
		Path: query.PathFilter{Steps: []query.PathStep{{
			Direction: "in", RelationTypes: []string{"runs_on"}, NodeKinds: []string{"service"},
		}}},
		Limit: 10,
	}, options)
	if err != nil || len(response.Results) != 1 || response.Results[0].Path == nil || response.Results[0].Path.Entities[1].ID != "service:api" {
		t.Fatalf("lazy pattern response=%#v err=%v", response, err)
	}

	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "service:worker", Kind: "service"}},
		UpsertEdges:    []graph.Edge{{Type: "runs_on", From: "service:worker", To: "host:app"}},
	}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	updatedCatalog, err := store.GetIndexCatalog(ctx, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	updatedReverse, err := store.GetReverseIndexCatalog(ctx, "tenant-a", updatedCatalog.Version)
	if err != nil {
		t.Fatal(err)
	}
	updatedLookup := &PersistedIndexLookup{
		Store: store, TenantID: "tenant-a", Version: updatedCatalog.Version,
		Catalog: updatedCatalog, ReverseCatalog: &updatedReverse,
	}
	in, ok, err = updatedLookup.InEdges(ctx, "host:app", map[string]struct{}{"runs_on": {}})
	if err != nil || !ok || len(in) != 2 {
		t.Fatalf("updated reverse edges=%#v ok=%v err=%v", in, ok, err)
	}
	if _, err := store.RunGC(ctx, "tenant-a", GCOptions{CleanupIndexOrphans: true}); err != nil {
		t.Fatal(err)
	}
	objects, err := store.Objects.List(ctx, store.reverseIndexPrefix("tenant-a"))
	if err != nil {
		t.Fatal(err)
	}
	referenced := map[string]struct{}{
		store.reverseIndexCatalogKey("tenant-a"): {},
	}
	for _, spec := range updatedReverse.EdgeShards {
		for _, object := range spec.Objects {
			referenced[object.Key] = struct{}{}
		}
	}
	for _, object := range objects {
		if _, ok := referenced[object.Key]; !ok {
			t.Fatalf("unreferenced reverse index object remains: %s", object.Key)
		}
	}
}

type partialGCDeleteStore struct {
	*MemoryStore
	waves     [][]string
	rejectOne bool
}

func (s *partialGCDeleteStore) DeleteBatch(ctx context.Context, keys []string) error {
	s.waves = append(s.waves, append([]string(nil), keys...))
	if s.rejectOne {
		s.rejectOne = false
		if err := s.MemoryStore.Delete(ctx, keys[0]); err != nil {
			return err
		}
		return ErrObjectStoreUnavailable
	}
	return s.MemoryStore.DeleteBatch(ctx, keys)
}

func TestS3GCImmutableDeletesRespectBudgetAndRecoverPartialFailure(t *testing.T) {
	ctx := t.Context()
	files := &partialGCDeleteStore{MemoryStore: NewMemoryStore(), rejectOne: true}
	store := NewTenantStore(files, "test")
	store.s3IndexOptimizations = true
	const tenant = "tenant-a"
	if _, err := store.InitTenant(ctx, tenant); err != nil {
		t.Fatal(err)
	}
	var orphans []string
	for i := range 6 {
		key := store.reverseEdgeShardVersionKey(tenant, 1, "rel", fmt.Sprintf("page%d", i))
		if err := files.Put(ctx, key, []byte("page")); err != nil {
			t.Fatal(err)
		}
		orphans = append(orphans, key)
	}
	kept := orphans[2]
	data, err := json.Marshal(ReverseIndexCatalog{LayoutVersion: reverseIndexLayoutVersion, TenantID: tenant, Version: 2, EdgeShards: []EdgeShard{{
		RelationType: "rel", Shard: "page2", EdgeCount: 1, ContentHash: "hash", Objects: []IndexObject{{Key: kept, ContentHash: "hash"}},
	}}})
	if err != nil {
		t.Fatal(err)
	}
	if err := files.Put(ctx, store.reverseIndexCatalogKey(tenant), data); err != nil {
		t.Fatal(err)
	}
	options := GCOptions{CleanupIndexOrphans: true, MaxDeletes: 3, DryRun: true}
	dry, err := store.RunGC(ctx, tenant, options)
	if err != nil || dry.Checkpoint.Planned != 3 || len(files.waves) != 0 {
		t.Fatalf("dry run wrote objects: %+v %v", dry.Checkpoint, err)
	}
	options.DryRun = false
	release, err := store.PinReadView(ctx, tenant)
	if err != nil {
		t.Fatal(err)
	}
	blocked, err := store.RunGC(ctx, tenant, options)
	release()
	if err != nil || blocked.Checkpoint.DeferredFiles < 5 || len(files.waves) != 0 {
		t.Fatalf("pinned: %+v %v", blocked.Checkpoint, err)
	}
	partial, err := store.RunGC(ctx, tenant, options)
	if !errors.Is(err, ErrObjectStoreUnavailable) || partial.Checkpoint.Completed || partial.Checkpoint.Deleted != 0 || len(files.waves) != 1 {
		t.Fatalf("ambiguous delete was acknowledged: %+v %v", partial.Checkpoint, err)
	}
	removed := 0
	for i := 0; i < 6; i++ {
		r, err := store.RunGC(ctx, tenant, options)
		if err != nil || r.Checkpoint.Deleted > options.MaxDeletes {
			t.Fatalf("retry: %+v %v", r.Checkpoint, err)
		}
		removed += r.Checkpoint.Deleted
		if r.Checkpoint.Completed {
			break
		}
		if !r.Checkpoint.Paused || r.Checkpoint.NextCursor == "" {
			t.Fatalf("lost cursor: %+v", r.Checkpoint)
		}
		options.CheckpointCursor = r.Checkpoint.NextCursor
	}
	if removed != 4 {
		t.Fatalf("removed %d after partial success", removed)
	}
	for _, wave := range files.waves {
		if len(wave) > options.MaxDeletes {
			t.Fatalf("oversized wave: %v", wave)
		}
	}
	for _, key := range orphans {
		_, err := files.Get(ctx, key)
		if (key == kept && err != nil) || (key != kept && !errors.Is(err, ErrNotFound)) {
			t.Fatalf("key %s, err %v", key, err)
		}
	}
}
