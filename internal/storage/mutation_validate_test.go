package storage

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
)

func TestValidateMutationRelationReferencesSkipsEntityOnlyRequest(t *testing.T) {
	store := NewTenantStore(nil, "test")
	err := store.ValidateMutationRelationReferences(context.Background(), "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}},
	})
	if err != nil {
		t.Fatalf("validate entity-only mutations: %v", err)
	}
}

func TestValidateMutationRelationReferencesLoadsOnlyRelationSchema(t *testing.T) {
	ctx := context.Background()
	base := NewMemoryStore()
	writer := NewTenantStore(base, "test")
	if _, err := writer.Commit(ctx, "tenant-a", sampleMutations(), CommitOptions{}); err != nil {
		t.Fatalf("seed commit: %v", err)
	}
	if _, err := writer.Compact(ctx, "tenant-a"); err != nil {
		t.Fatalf("compact: %v", err)
	}

	reads := &trackedSnapshotReadStore{ObjectStore: base, delay: 5 * time.Millisecond}
	validator := NewTenantStore(reads, "test")
	validateEdge := func(relationType string) error {
		return validator.ValidateMutationRelationReferences(ctx, "tenant-a", graph.Mutations{
			UpsertEdges: []graph.Edge{{
				ID: "edge:validate", Type: relationType, From: "person:alice", To: "company:acme",
			}},
		})
	}
	var group sync.WaitGroup
	errs := make(chan error, 8)
	for range 8 {
		group.Add(1)
		go func() {
			defer group.Done()
			errs <- validateEdge("works_at")
		}()
	}
	group.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("validate compacted relation: %v", err)
		}
	}
	if got := reads.SnapshotReads(); got != 2 {
		t.Fatalf("snapshot reads = %d, want catalog and schema only", got)
	}
	if got := reads.CommitReads(); got != 0 {
		t.Fatalf("commit reads = %d, want 0", got)
	}

	reads.Reset()
	if err := validateEdge("works_at"); err != nil {
		t.Fatalf("validate cached relation: %v", err)
	}
	if got := reads.SnapshotReads(); got != 0 {
		t.Fatalf("cached validation snapshot reads = %d, want 0", got)
	}
	if got := reads.CommitReads(); got != 0 {
		t.Fatalf("cached validation commit reads = %d, want 0", got)
	}

	if _, err := writer.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertRelationTypes: []graph.RelationType{{
			Name: "reports_to", Directed: true, AllowCrossKind: true,
		}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("incremental relation commit: %v", err)
	}
	reads.Reset()
	if err := validateEdge("reports_to"); err != nil {
		t.Fatalf("validate incremental relation: %v", err)
	}
	if got := reads.SnapshotReads(); got != 0 {
		t.Fatalf("incremental validation snapshot reads = %d, want 0", got)
	}
	if got := reads.CommitReads(); got != 1 {
		t.Fatalf("incremental validation commit reads = %d, want 1", got)
	}

	if _, err := writer.Commit(ctx, "tenant-a", graph.Mutations{
		DeleteRelationTypes: []string{"reports_to"},
	}, CommitOptions{}); err != nil {
		t.Fatalf("delete relation commit: %v", err)
	}
	reads.Reset()
	var missing *graph.MissingRelationTypeError
	if err := validateEdge("reports_to"); !errors.As(err, &missing) {
		t.Fatalf("validate deleted relation error = %v, want MissingRelationTypeError", err)
	}
	if got := reads.CommitReads(); got != 1 {
		t.Fatalf("deleted relation validation commit reads = %d, want 1", got)
	}
}

func TestRelationTypeCatalogCacheEvictsLeastRecentlyUsedTenant(t *testing.T) {
	store := NewTenantStore(nil, "test")
	store.MaxRelationCatalogTenants = 2
	catalog, err := graph.NewRelationTypeCatalog(graph.StandardRelationTypes())
	if err != nil {
		t.Fatalf("new relation catalog: %v", err)
	}
	cache := func(tenantID string, version int64) {
		store.setCachedRelationTypeCatalog(tenantID, cachedRelationTypeCatalog{
			manifest: Manifest{TenantID: tenantID, Version: version},
			catalog:  catalog,
		})
	}
	cache("tenant-a", 1)
	cache("tenant-b", 1)
	if _, ok := store.getCachedRelationTypeCatalog("tenant-a"); !ok {
		t.Fatal("tenant-a relation catalog cache miss")
	}
	cache("tenant-c", 1)

	if _, ok := store.getCachedRelationTypeCatalog("tenant-b"); ok {
		t.Fatal("least recently used tenant-b relation catalog was not evicted")
	}
	if _, ok := store.getCachedRelationTypeCatalog("tenant-a"); !ok {
		t.Fatal("recently used tenant-a relation catalog was evicted")
	}
	if _, ok := store.getCachedRelationTypeCatalog("tenant-c"); !ok {
		t.Fatal("new tenant-c relation catalog was evicted")
	}
}
