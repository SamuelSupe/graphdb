package storage

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v2/internal/graph"
)

func TestWriteCacheDefaultsTo128ActiveTenants(t *testing.T) {
	store := NewTenantStore(NewMemoryStore(), "test")
	if store.MaxWriteCacheTenants != 128 {
		t.Fatalf("max write cache tenants = %d, want 128", store.MaxWriteCacheTenants)
	}
}

func TestWriteCacheEvictsLeastRecentlyUsedTenant(t *testing.T) {
	store := NewTenantStore(NewMemoryStore(), "test")
	store.MaxWriteCacheTenants = 2
	store.setWriteCache("tenant-a", cachedGraph(1))
	store.setWriteCache("tenant-b", cachedGraph(1))
	if _, ok := store.getWriteCache("tenant-a"); !ok {
		t.Fatal("tenant-a missing before LRU refresh")
	}
	store.setWriteCache("tenant-c", cachedGraph(1))

	if _, ok := store.getWriteCache("tenant-b"); ok {
		t.Fatal("least recently used tenant-b was not evicted")
	}
	for _, tenantID := range []string{"tenant-a", "tenant-c"} {
		if _, ok := store.getWriteCache(tenantID); !ok {
			t.Fatalf("recent tenant %q was evicted", tenantID)
		}
	}
}

func TestDeleteWriteCacheRemovesLRUState(t *testing.T) {
	store := NewTenantStore(NewMemoryStore(), "test")
	store.MaxWriteCacheTenants = 1
	store.setWriteCache("tenant-a", cachedGraph(1))
	store.deleteWriteCache("tenant-a")
	store.setWriteCache("tenant-b", cachedGraph(1))

	if len(store.writeCacheOrder) != 1 || store.writeCacheOrder[0] != "tenant-b" {
		t.Fatalf("write cache order = %#v, want only tenant-b", store.writeCacheOrder)
	}
	if _, ok := store.getWriteCache("tenant-a"); ok {
		t.Fatal("deleted tenant remains cached")
	}
}

func TestWriteCacheEvictsLeastRecentlyUsedTenantByMemory(t *testing.T) {
	store := NewTenantStore(NewMemoryStore(), "test")
	store.MaxWriteCacheTenants = 10
	store.MaxWriteCacheBytes = 100
	first := cachedGraph(1)
	first.CacheBytes = 60
	second := cachedGraph(1)
	second.CacheBytes = 60
	store.setWriteCache("tenant-a", first)
	store.setWriteCache("tenant-b", second)

	if _, ok := store.getWriteCache("tenant-a"); ok {
		t.Fatal("least recently used tenant-a was not evicted by byte limit")
	}
	if _, ok := store.getWriteCache("tenant-b"); !ok {
		t.Fatal("tenant-b missing after byte-limit eviction")
	}
	if store.writeCacheBytes != 60 {
		t.Fatalf("write cache bytes = %d, want 60", store.writeCacheBytes)
	}
}

func TestWriteCacheRejectsOversizedGraphAndAccountsReplacement(t *testing.T) {
	store := NewTenantStore(NewMemoryStore(), "test")
	store.MaxWriteCacheTenants = 10
	store.MaxWriteCacheBytes = 100
	loaded := cachedGraph(1)
	loaded.CacheBytes = 80
	store.setWriteCache("tenant-a", loaded)
	loaded.CacheBytes = 30
	store.setWriteCache("tenant-a", loaded)
	if store.writeCacheBytes != 30 {
		t.Fatalf("replacement cache bytes = %d, want 30", store.writeCacheBytes)
	}

	oversized := cachedGraph(2)
	oversized.CacheBytes = 101
	store.setWriteCache("tenant-b", oversized)
	if _, ok := store.getWriteCache("tenant-b"); ok {
		t.Fatal("oversized graph should not be retained")
	}
	store.deleteWriteCache("tenant-a")
	if store.writeCacheBytes != 0 {
		t.Fatalf("cache bytes after delete = %d, want 0", store.writeCacheBytes)
	}
}

func TestWriteCacheAccountsVariableLengthPayload(t *testing.T) {
	store := NewTenantStore(NewMemoryStore(), "test")
	store.MaxWriteCacheTenants = 10
	store.MaxWriteCacheBytes = 1024 * 1024
	g := graph.New()
	g.Entities.Set("host:large", graph.Entity{
		ID:     "host:large",
		Kind:   "host",
		Fields: graph.Fields{"payload": strings.Repeat("x", 300*1024)},
	})
	loaded := loadedGraph{Graph: g, Manifest: Manifest{Version: 1}}
	if weight := normalizedWriteCacheBytes(loaded); weight <= store.MaxWriteCacheBytes {
		t.Fatalf("variable-length graph weight = %d, want above %d", weight, store.MaxWriteCacheBytes)
	}
	store.setWriteCache("tenant-a", loaded)
	if _, ok := store.getWriteCache("tenant-a"); ok {
		t.Fatal("oversized variable-length graph should not be retained")
	}
}

func TestWriterTakeoverPreservesPrewarmedReaderCacheAndRevalidatesExternalChanges(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	files, err := OpenFileStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	seedStore := NewTenantStore(files, "test")
	if _, err := seedStore.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{
		ID: "host:a", Kind: "host", Fields: graph.Fields{"state": "warm"},
	}}}, CommitOptions{}); err != nil {
		t.Fatalf("seed commit: %v", err)
	}
	_ = files.Close()

	// Reopen the directory as a restarted process with a fresh InstanceID.
	reopened, err := OpenFileStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	objects := newPathCountingStore(reopened)
	store := NewTenantStore(reopened, "test")
	store.Objects = objects
	cache := NewReaderCache(store, time.Minute)
	defer cache.Close()

	// Prewarm ReaderCache with a read (equivalent to GET /v1/export/snapshot).
	if err := cache.WithReadOnlyGraphAtLeast(ctx, "tenant-a", 0, func(g *graph.Graph, manifest Manifest) error {
		if manifest.Version != 1 || g.Entities.At("host:a").Fields["state"] != "warm" {
			return fmt.Errorf("unexpected prewarmed graph: version=%d", manifest.Version)
		}
		return nil
	}); err != nil {
		t.Fatalf("prewarm read: %v", err)
	}
	objects.reset()

	// First write takes over the writer lease from the old InstanceID.
	result, err := store.Ingest(ctx, "tenant-a", IngestRequest{
		Source:      "agent",
		CollectorID: "collector-a",
		BatchID:     "batch-takeover",
		Items: []IngestItem{{
			ExternalID: "host:b",
			Entity:     &graph.Entity{ID: "host:b", Kind: "host", Fields: graph.Fields{"state": "after-takeover"}},
		}},
	})
	if err != nil || result.Version != 2 {
		t.Fatalf("takeover ingest = %+v, err=%v", result, err)
	}
	if got := objects.countContains("/commits/"); got != 0 {
		t.Fatalf("takeover write reread %d commit objects instead of reusing prewarmed ReaderCache", got)
	}
	if version, ok := cache.CachedVersion("tenant-a"); !ok || version != 2 {
		t.Fatalf("reader cache after takeover write = (%d, %v), want (2, true)", version, ok)
	}

	// Verify takeover still forces manifest revalidation when an external writer
	// advances the manifest before this process takes over the lease.
	shared := NewMemoryStore()
	writerA := NewTenantStore(shared, "test")
	if _, err := writerA.Commit(ctx, "tenant-b", graph.Mutations{UpsertEntities: []graph.Entity{{
		ID: "host:1", Kind: "host",
	}}}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	writerB := NewTenantStore(shared, "test")
	cacheB := NewReaderCache(writerB, time.Minute)
	defer cacheB.Close()
	if _, manifest, err := cacheB.Load(ctx, "tenant-b"); err != nil || manifest.Version != 1 {
		t.Fatalf("prewarm shared reader cache: version=%d err=%v", manifest.Version, err)
	}
	if _, err := writerA.Commit(ctx, "tenant-b", graph.Mutations{UpsertEntities: []graph.Entity{{
		ID: "host:2", Kind: "host",
	}}}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := expireWriterLeaseForTakeover(ctx, shared, "tenant-b"); err != nil {
		t.Fatal(err)
	}
	if err := writerB.acquireWriterLease(ctx, "tenant-b"); err != nil {
		t.Fatal(err)
	}
	g, manifest, err := cacheB.Load(ctx, "tenant-b")
	if err != nil || manifest.Version != 2 {
		t.Fatalf("reader cache after external update + takeover = version %d, err=%v, want 2", manifest.Version, err)
	}
	if _, ok := g.GetEntity("host:2"); !ok {
		t.Fatal("revalidated graph after takeover missed externally committed entity")
	}
}

func TestExpectedVersionMismatchDoesNotLoadCommitHistory(t *testing.T) {
	ctx := context.Background()
	objects := newPathCountingStore(NewMemoryStore())
	store := NewTenantStore(objects, "test")
	for version := 1; version <= 4; version++ {
		if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{
			ID: "host:a", Kind: "host", Fields: graph.Fields{"version": version},
		}}}, CommitOptions{}); err != nil {
			t.Fatalf("commit %d: %v", version, err)
		}
	}
	store.deleteWriteCache("tenant-a")
	objects.reset()

	expected := int64(0)
	_, err := store.commitOnceLocked(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{
		ID: "host:b", Kind: "host",
	}}}, CommitOptions{ExpectedVersion: &expected})
	if err == nil || !strings.Contains(err.Error(), "expected version 0, current version 4") {
		t.Fatalf("error = %v, want expected-version mismatch", err)
	}
	if got := objects.countContains("/commits/"); got != 0 {
		t.Fatalf("commit history reads = %d, want 0", got)
	}
	if got := objects.countContains("/manifest.parquet"); got != 1 {
		t.Fatalf("manifest reads = %d, want 1", got)
	}
}

func TestWriteCacheRetainsComputedContentHash(t *testing.T) {
	ctx := context.Background()
	store := NewTenantStore(NewMemoryStore(), "test")
	mutations := graph.Mutations{UpsertEntities: []graph.Entity{{
		ID: "host:a", Kind: "host", Fields: graph.Fields{"state": "ready"},
	}}}
	first, err := store.CommitWithReport(ctx, "tenant-a", mutations, CommitOptions{})
	if err != nil {
		t.Fatalf("first commit: %v", err)
	}
	cached, ok := store.getWriteCache("tenant-a")
	if !ok || cached.DataHash == "" || cached.DataHash != first.DataHash {
		t.Fatalf("cached hash = %q, result hash = %q", cached.DataHash, first.DataHash)
	}
	if cached.CacheBytes < minimumWriteCacheBytes {
		t.Fatalf("cached memory weight = %d, want at least %d", cached.CacheBytes, minimumWriteCacheBytes)
	}
	second, err := store.CommitWithReport(ctx, "tenant-a", mutations, CommitOptions{})
	if err != nil {
		t.Fatalf("skipped commit: %v", err)
	}
	if !second.Skipped || second.DataHash != first.DataHash {
		t.Fatalf("second result = %#v, want skipped with retained hash", second)
	}
}

func TestReplicatedLeaseRefreshRetainsGraphWithoutReplayingHistory(t *testing.T) {
	files, err := OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	objects := newPathCountingStore(files)
	store := NewTenantStore(files, "test")
	store.Objects = objects
	for version := int64(1); version <= 3; version++ {
		objects.reset()
		_, err := files.ApplyReplicated(context.Background(), uint64(version), fmt.Sprint(version), time.Unix(version, 0), func(ctx context.Context) ([]byte, error) {
			result, err := store.CommitWithReport(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{
				ID: "host:a", Kind: "host", Fields: graph.Fields{"version": version},
			}}}, CommitOptions{})
			if err == nil && result.Version != version {
				return nil, fmt.Errorf("version = %d, want %d", result.Version, version)
			}
			return nil, err
		})
		if err != nil {
			t.Fatal(err)
		}
		if got := objects.countContains("/commits/"); got != 0 {
			t.Fatalf("version %d reread commit history %d times", version, got)
		}
		lease, err := store.GetWriterLease(context.Background(), "tenant-a")
		if err != nil || !lease.UpdatedAt.Equal(time.Unix(version, 0)) {
			t.Fatalf("lease refresh not persisted: %+v, %v", lease, err)
		}
	}
}

func cachedGraph(version int64) loadedGraph {
	g := graph.New()
	g.Version = version
	return loadedGraph{Graph: g, Manifest: Manifest{Version: version}}
}

type pathCountingStore struct {
	ObjectStore
	mu    sync.Mutex
	reads []string
}

func newPathCountingStore(objects ObjectStore) *pathCountingStore {
	return &pathCountingStore{ObjectStore: objects}
}

func (s *pathCountingStore) Get(ctx context.Context, key string) ([]byte, error) {
	s.record(key)
	return s.ObjectStore.Get(ctx, key)
}

func (s *pathCountingStore) GetWithMeta(ctx context.Context, key string) ([]byte, ObjectMeta, error) {
	s.record(key)
	return s.ObjectStore.GetWithMeta(ctx, key)
}

func (s *pathCountingStore) record(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reads = append(s.reads, key)
}

func (s *pathCountingStore) reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reads = nil
}

func (s *pathCountingStore) countContains(fragment string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	count := 0
	for _, key := range s.reads {
		if strings.Contains(key, fragment) {
			count++
		}
	}
	return count
}
