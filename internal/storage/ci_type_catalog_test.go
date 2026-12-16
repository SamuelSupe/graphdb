package storage

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

func TestListCITypesFreshReplaysSnapshotTail(t *testing.T) {
	for _, warmCache := range []bool{false, true} {
		name := "cold"
		if warmCache {
			name = "cached"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			base := NewMemoryStore()
			writer := NewTenantStore(base, "test")
			if _, err := writer.Commit(ctx, "tenant-a", graph.Mutations{
				UpsertCITypes: []graph.CIType{{Name: "host"}},
			}, CommitOptions{}); err != nil {
				t.Fatal(err)
			}
			if _, err := writer.Compact(ctx, "tenant-a"); err != nil {
				t.Fatal(err)
			}
			reads := newCITypeCatalogReadStore(base)
			reader := NewTenantStore(reads, "test")
			if warmCache {
				if _, _, err := reader.ListCITypesAtLeast(ctx, "tenant-a", 0); err != nil {
					t.Fatal(err)
				}
			}
			for _, mutations := range []graph.Mutations{
				{UpsertCITypes: []graph.CIType{{Name: "service"}}},
				{UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}}},
			} {
				if _, err := writer.Commit(ctx, "tenant-a", mutations, CommitOptions{}); err != nil {
					t.Fatal(err)
				}
			}
			reads.reset()
			items, manifest, err := reader.ListCITypesForRead(ctx, "tenant-a", 0, false)
			if err != nil {
				t.Fatalf("fresh list: %v", err)
			}
			if manifest.Version != 3 || len(items) != 2 || items[0].Name != "host" || items[1].Name != "service" {
				t.Fatalf("fresh manifest=%#v items=%#v", manifest, items)
			}
			if got := reads.countContains("/commits/"); got != 2 {
				t.Fatalf("commit reads=%d, want 2", got)
			}
			if got := reads.countContains("/entities/pages/"); got != 0 {
				t.Fatalf("entity page reads=%d, want schema-only loading", got)
			}
			// A subsequent fresh read must validate the head, but can reuse the
			// current projection without loading the snapshot or tail again.
			reads.reset()
			if _, manifest, err = reader.ListCITypesForRead(ctx, "tenant-a", 0, false); err != nil || manifest.Version != 3 {
				t.Fatalf("validated list: version=%d err=%v", manifest.Version, err)
			}
			if got := reads.countContains("/manifest.parquet"); got != 1 {
				t.Fatalf("manifest reads=%d, want 1", got)
			}
			if got := reads.countContains("/commits/") + reads.countContains("/snapshots/"); got != 0 {
				t.Fatalf("validated catalog reloaded %d snapshot/tail objects", got)
			}
		})
	}
}

func TestListCITypesFreshDoesNotFallBackOnManifestError(t *testing.T) {
	ctx := context.Background()
	reader := NewTenantStore(NewMemoryStore(), "test")
	if _, _, err := reader.ListCITypesAtLeast(ctx, "tenant-a", 0); err != nil {
		t.Fatal(err)
	}
	wantErr := errors.New("manifest unavailable")
	reader.Objects = &ciTypeCatalogManifestErrorStore{ObjectStore: reader.Objects, err: wantErr}
	if _, _, err := reader.ListCITypesForRead(ctx, "tenant-a", 0, false); !errors.Is(err, wantErr) {
		t.Fatalf("fresh read error=%v, want %v", err, wantErr)
	}
	if items, manifest, err := reader.ListCITypesForRead(ctx, "tenant-a", 0, true); err != nil || manifest.Version != 0 || len(items) != 0 {
		t.Fatalf("best-effort read: version=%d items=%v err=%v", manifest.Version, items, err)
	}
}

func TestListCITypesFreshWaitHonorsCancellation(t *testing.T) {
	reader := NewTenantStore(NewMemoryStore(), "test")
	if _, _, err := reader.ListCITypesAtLeast(context.Background(), "tenant-a", 0); err != nil {
		t.Fatal(err)
	}
	wait, leader := reader.beginCITypeCatalogLoad("tenant-a")
	if !leader {
		t.Fatal("unexpected existing catalog load")
	}
	defer reader.finishCITypeCatalogLoad("tenant-a", wait)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, _, err := reader.ListCITypesForRead(ctx, "tenant-a", 0, false); !errors.Is(err, context.Canceled) {
		t.Fatalf("fresh read error=%v, want context canceled instead of cached version 0", err)
	}
}

type ciTypeCatalogManifestErrorStore struct {
	ObjectStore
	err error
}

func (s *ciTypeCatalogManifestErrorStore) GetWithMeta(ctx context.Context, key string) ([]byte, ObjectMeta, error) {
	if strings.HasSuffix(key, "/manifest.parquet") {
		return nil, ObjectMeta{}, s.err
	}
	return s.ObjectStore.GetWithMeta(ctx, key)
}

func TestListCITypesAtLeastUsesSchemaOnlyAndStaleCache(t *testing.T) {
	ctx := context.Background()
	base := NewMemoryStore()
	writer := NewTenantStore(base, "test")
	if _, err := writer.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertCITypes:  []graph.CIType{{Name: "host"}},
		UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("seed commit: %v", err)
	}
	if _, err := writer.Compact(ctx, "tenant-a"); err != nil {
		t.Fatalf("compact: %v", err)
	}

	reads := newCITypeCatalogReadStore(base)
	reader := NewTenantStore(reads, "test")
	items, manifest, err := reader.ListCITypesAtLeast(ctx, "tenant-a", 0)
	if err != nil {
		t.Fatalf("cold list: %v", err)
	}
	if manifest.Version != 1 || len(items) != 1 || items[0].Name != "host" {
		t.Fatalf("cold list manifest=%#v items=%#v", manifest, items)
	}
	if got := reads.countContains("/snapshots/sharded/v1/catalog.parquet"); got != 1 {
		t.Fatalf("snapshot catalog reads = %d, want 1", got)
	}
	if got := reads.countContains("/snapshots/sharded/v1/schema.parquet"); got != 1 {
		t.Fatalf("snapshot schema reads = %d, want 1", got)
	}
	if got := reads.countContains("/entities/pages/"); got != 0 {
		t.Fatalf("entity page reads = %d, want 0", got)
	}
	if got := reads.countContains("/edges/"); got != 0 {
		t.Fatalf("edge shard reads = %d, want 0", got)
	}

	if _, err := writer.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertCITypes: []graph.CIType{{Name: "service"}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("schema commit: %v", err)
	}
	reads.reset()
	items, manifest, err = reader.ListCITypesAtLeast(ctx, "tenant-a", 0)
	if err != nil {
		t.Fatalf("stale cached list: %v", err)
	}
	if manifest.Version != 1 || len(items) != 1 || items[0].Name != "host" {
		t.Fatalf("stale cached list manifest=%#v items=%#v", manifest, items)
	}
	if got := reads.total(); got != 0 {
		t.Fatalf("stale cache object reads = %d, want 0", got)
	}

	items, manifest, err = reader.ListCITypesAtLeast(ctx, "tenant-a", 2)
	if err != nil {
		t.Fatalf("versioned list: %v", err)
	}
	if manifest.Version != 2 || len(items) != 2 || items[0].Name != "host" || items[1].Name != "service" {
		t.Fatalf("versioned list manifest=%#v items=%#v", manifest, items)
	}
	if got := reads.countContains("/snapshots/"); got != 0 {
		t.Fatalf("incremental snapshot reads = %d, want 0", got)
	}
	if got := reads.countContains("/commits/"); got != 1 {
		t.Fatalf("incremental commit reads = %d, want 1", got)
	}
}

func TestListCITypesBestEffortSkipsCommitTail(t *testing.T) {
	ctx := context.Background()
	base := NewMemoryStore()
	writer := NewTenantStore(base, "test")
	if _, err := writer.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertCITypes: []graph.CIType{{Name: "host"}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("seed schema: %v", err)
	}
	if _, err := writer.Compact(ctx, "tenant-a"); err != nil {
		t.Fatalf("compact: %v", err)
	}
	if _, err := writer.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertCITypes: []graph.CIType{{Name: "service"}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("tail schema commit: %v", err)
	}
	if _, err := writer.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("tail entity commit: %v", err)
	}

	reads := newCITypeCatalogReadStore(base)
	reader := NewTenantStore(reads, "test")
	items, manifest, err := reader.ListCITypesAtLeast(ctx, "tenant-a", 0)
	if err != nil {
		t.Fatalf("best-effort list: %v", err)
	}
	if manifest.Version != 1 || len(items) != 1 || items[0].Name != "host" {
		t.Fatalf("best-effort manifest=%#v items=%#v", manifest, items)
	}
	if manifest.HeadCommitID != "" || manifest.DataHash != "" || len(manifest.CommitKeys) != 0 || len(manifest.CommitSegments) != 0 {
		t.Errorf("snapshot projection exposed later commits: %+v", manifest)
	}
	if got := reads.countContains("/commits/"); got != 0 {
		t.Fatalf("best-effort commit reads = %d, want 0", got)
	}

	reads.reset()
	items, manifest, err = reader.ListCITypesAtLeast(ctx, "tenant-a", 3)
	if err != nil {
		t.Fatalf("authoritative list: %v", err)
	}
	if manifest.Version != 3 || len(items) != 2 || items[0].Name != "host" || items[1].Name != "service" {
		t.Fatalf("authoritative manifest=%#v items=%#v", manifest, items)
	}
	if got := reads.countContains("/commits/"); got != 2 {
		t.Fatalf("authoritative commit reads = %d, want 2", got)
	}
}

func TestListCITypesStaleCacheRefreshesFromNewSnapshot(t *testing.T) {
	ctx := context.Background()
	base := NewMemoryStore()
	writer := NewTenantStore(base, "test")
	if _, err := writer.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertCITypes: []graph.CIType{{Name: "host"}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("seed schema: %v", err)
	}
	if _, err := writer.Compact(ctx, "tenant-a"); err != nil {
		t.Fatalf("initial compact: %v", err)
	}
	reader := NewTenantStore(base, "test")
	reader.CITypeCatalogTTL = time.Nanosecond
	if _, _, err := reader.ListCITypesAtLeast(ctx, "tenant-a", 0); err != nil {
		t.Fatalf("warm cache: %v", err)
	}
	if _, err := writer.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertCITypes: []graph.CIType{{Name: "service"}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("new schema: %v", err)
	}
	if _, err := writer.Compact(ctx, "tenant-a"); err != nil {
		t.Fatalf("refresh compact: %v", err)
	}

	items, manifest, err := reader.ListCITypesAtLeast(ctx, "tenant-a", 0)
	if err != nil {
		t.Fatalf("stale list: %v", err)
	}
	if manifest.Version != 1 || len(items) != 1 || items[0].Name != "host" {
		t.Fatalf("stale response manifest=%#v items=%#v", manifest, items)
	}

	deadline := time.Now().Add(time.Second)
	for {
		cached, ok := reader.getCachedCITypeCatalog("tenant-a")
		if ok && cached.manifest.Version == 2 {
			items = cached.catalog.List()
			if len(items) != 2 || items[0].Name != "host" || items[1].Name != "service" {
				t.Fatalf("refreshed items=%#v", items)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for snapshot refresh")
		}
		time.Sleep(time.Millisecond)
	}
}

func TestCITypeCatalogCacheEvictsLeastRecentlyUsedTenant(t *testing.T) {
	store := NewTenantStore(nil, "test")
	store.MaxCITypeCatalogTenants = 2
	catalog, err := graph.NewCITypeCatalog([]graph.CIType{{Name: "host"}})
	if err != nil {
		t.Fatalf("new catalog: %v", err)
	}
	cache := func(tenantID string) {
		store.setCachedCITypeCatalog(tenantID, cachedCITypeCatalog{
			manifest: Manifest{TenantID: tenantID, Version: 1},
			catalog:  catalog,
		})
	}
	cache("tenant-a")
	cache("tenant-b")
	if _, ok := store.getCachedCITypeCatalog("tenant-a"); !ok {
		t.Fatal("tenant-a cache miss")
	}
	cache("tenant-c")
	if _, ok := store.getCachedCITypeCatalog("tenant-b"); ok {
		t.Fatal("least recently used tenant-b was not evicted")
	}
}

type ciTypeCatalogReadStore struct {
	ObjectStore
	mu   sync.Mutex
	gets map[string]int
}

func newCITypeCatalogReadStore(inner ObjectStore) *ciTypeCatalogReadStore {
	return &ciTypeCatalogReadStore{ObjectStore: inner, gets: map[string]int{}}
}

func (s *ciTypeCatalogReadStore) Get(ctx context.Context, key string) ([]byte, error) {
	s.record(key)
	return s.ObjectStore.Get(ctx, key)
}

func (s *ciTypeCatalogReadStore) GetWithMeta(ctx context.Context, key string) ([]byte, ObjectMeta, error) {
	s.record(key)
	return s.ObjectStore.GetWithMeta(ctx, key)
}

func (s *ciTypeCatalogReadStore) record(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.gets[key]++
}

func (s *ciTypeCatalogReadStore) reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.gets = map[string]int{}
}

func (s *ciTypeCatalogReadStore) total() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	total := 0
	for _, count := range s.gets {
		total += count
	}
	return total
}

func (s *ciTypeCatalogReadStore) countContains(fragment string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	total := 0
	for key, count := range s.gets {
		if strings.Contains(key, fragment) {
			total += count
		}
	}
	return total
}

func TestSchemaCacheCannotRelabelRecreatedTenant(t *testing.T) {
	ctx := t.Context()
	for _, compacted := range []bool{false, true} {
		name := "reused version"
		if compacted {
			name = "reused snapshot path"
		}
		t.Run(name, func(t *testing.T) {
			mem := NewMemoryStore()
			w := NewTenantStore(mem, "test")
			defer w.StopBackground()
			const tenant = "tenant-a"
			create := func(name string) {
				t.Helper()
				if _, err := w.CreateTenant(ctx, tenant, TenantCreateOptions{}); err != nil {
					t.Fatal(err)
				}
				if _, err := w.Commit(ctx, tenant, graph.Mutations{UpsertCITypes: []graph.CIType{{Name: name}}}, CommitOptions{}); err != nil {
					t.Fatal(err)
				}
				if compacted {
					if _, err := w.Compact(ctx, tenant); err != nil {
						t.Fatal(err)
					}
				}
			}
			create("old")
			// A second process can observe only persisted objects, without local change callbacks.
			r := NewTenantStore(newCITypeCatalogReadStore(mem), "test")
			defer r.StopBackground()
			if _, _, err := r.ListCITypesAtLeast(ctx, tenant, 1); err != nil {
				t.Fatal(err)
			}
			if _, err := w.SetTenantStatus(ctx, tenant, TenantStatusDeleted); err != nil {
				t.Fatal(err)
			}
			if _, err := w.PurgeTenant(ctx, tenant, false); err != nil {
				t.Fatal(err)
			}
			create("new")
			want := int64(1)
			if compacted {
				if _, err := w.Commit(ctx, tenant, graph.Mutations{UpsertEntities: []graph.Entity{{ID: "x", Kind: "new"}}}, CommitOptions{}); err != nil {
					t.Fatal(err)
				}
				want++
			} else if err := r.refreshCITypeCatalogFromSnapshot(ctx, tenant); err != nil {
				t.Fatal(err)
			}
			items, visible, err := r.ListCITypesAtLeast(ctx, tenant, want)
			if err != nil || visible.Version != want || len(items) != 1 || items[0].Name != "new" {
				t.Errorf("wanted new schema v%d, got %+v v%d err=%v", want, items, visible.Version, err)
			}
			if _, _, err := r.ListCITypesAtLeast(ctx, tenant, want+1); err == nil {
				t.Error("minimum version was not reached")
			}
		})
	}
}
func TestCatalogReadSetOwnedByItsCaller(t *testing.T) {
	ctx := t.Context()
	s := NewTenantStore(NewMemoryStore(), "test")
	defer s.StopBackground()
	want, err := s.Commit(ctx, "t", graph.Mutations{UpsertCITypes: []graph.CIType{{Name: "host"}}}, CommitOptions{})
	if err != nil {
		t.Fatal(err)
	}
	for i := range 3 {
		_, m, err := s.ListCITypesAtLeast(ctx, "t", 0)
		if err != nil || !sameManifestReadSet(m, want) {
			t.Fatalf("read %d got %+v want %+v err=%v", i, m, want, err)
		}
		m.CommitKeys[0] = "caller"
	}
}
