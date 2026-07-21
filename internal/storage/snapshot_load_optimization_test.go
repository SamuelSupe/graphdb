package storage

import (
	"context"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
)

func TestLoadSnapshotFromCatalogUsesBoundedConcurrency(t *testing.T) {
	ctx := context.Background()
	base := NewMemoryStore()
	writer := NewTenantStore(base, "test")
	mutations := graph.Mutations{}
	seen := map[string]struct{}{}
	for i := 0; len(seen) < 16; i++ {
		id := "host:parallel-" + strconv.Itoa(i)
		shard := entityShardID(id)
		if _, ok := seen[shard]; ok {
			continue
		}
		seen[shard] = struct{}{}
		mutations.UpsertEntities = append(mutations.UpsertEntities, graph.Entity{ID: id, Kind: "host"})
	}
	if _, err := writer.Commit(ctx, "tenant-a", mutations, CommitOptions{}); err != nil {
		t.Fatalf("commit: %v", err)
	}
	if _, err := writer.Compact(ctx, "tenant-a"); err != nil {
		t.Fatalf("compact: %v", err)
	}
	catalog, _, err := writer.CurrentShardedSnapshotCatalog(ctx, "tenant-a")
	if err != nil {
		t.Fatalf("snapshot catalog: %v", err)
	}
	reads := &trackedSnapshotReadStore{ObjectStore: base, delay: 10 * time.Millisecond}
	reader := NewTenantStore(reads, "test")
	reader.SnapshotLoadConcurrency = 4
	recorder := installStorageSpanRecorder(t)
	snapshot, stats, err := reader.loadSnapshotFromCatalog(ctx, "tenant-a", catalog)
	if err != nil {
		t.Fatalf("load snapshot: %v", err)
	}
	if len(snapshot.Entities) != len(mutations.UpsertEntities) {
		t.Fatalf("entities = %d, want %d", len(snapshot.Entities), len(mutations.UpsertEntities))
	}
	if reads.MaxInflight() < 2 || reads.MaxInflight() > reader.SnapshotLoadConcurrency {
		t.Fatalf("max concurrent reads = %d, want 2..%d", reads.MaxInflight(), reader.SnapshotLoadConcurrency)
	}
	if stats.entities != len(mutations.UpsertEntities) {
		t.Fatalf("trace stats entities = %d", stats.entities)
	}
	span := requireStorageSpan(t, recorder.Ended(), "graphdb.storage.load_snapshot_entity_pages")
	assertStorageSpanAttribute(t, span, "graphdb.snapshot.load_concurrency", int64(4))
	assertStorageSpanAttribute(t, span, "graphdb.snapshot.entity_pages", int64(len(catalog.EntityPages)))
}

func TestReaderCacheIncrementallyReplaysCommitsAfterCachedSnapshot(t *testing.T) {
	ctx := context.Background()
	base := NewMemoryStore()
	writer := NewTenantStore(base, "test")
	if _, err := writer.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}}}, CommitOptions{}); err != nil {
		t.Fatalf("commit v1: %v", err)
	}
	if _, err := writer.Compact(ctx, "tenant-a"); err != nil {
		t.Fatalf("compact v1: %v", err)
	}
	reads := &trackedSnapshotReadStore{ObjectStore: base}
	reader := NewTenantStore(reads, "test")
	observer := &testCacheObserver{}
	cache := NewReaderCache(reader, time.Nanosecond)
	cache.Observer = observer
	if _, manifest, err := cache.Load(ctx, "tenant-a"); err != nil || manifest.Version != 1 {
		t.Fatalf("warm cache manifest=%#v err=%v", manifest, err)
	}
	reads.Reset()
	if _, err := writer.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:b", Kind: "host"}}}, CommitOptions{}); err != nil {
		t.Fatalf("commit v2: %v", err)
	}
	time.Sleep(time.Microsecond)
	g, manifest, err := cache.Load(ctx, "tenant-a")
	if err != nil {
		t.Fatalf("incremental cache load: %v", err)
	}
	if manifest.Version != 2 {
		t.Fatalf("manifest version = %d, want 2", manifest.Version)
	}
	if _, ok := g.GetEntity("host:b"); !ok {
		t.Fatal("incremental graph is missing host:b")
	}
	if got := reads.SnapshotReads(); got != 0 {
		t.Fatalf("snapshot reads during incremental refresh = %d, want 0", got)
	}
	if got := reads.CommitReads(); got != 1 {
		t.Fatalf("commit reads during incremental refresh = %d, want 1", got)
	}
	if observer.cache["tenant-a\x00incremental"] != 1 {
		t.Fatalf("cache events = %#v, want incremental refresh", observer.cache)
	}
}

type trackedSnapshotReadStore struct {
	ObjectStore
	delay time.Duration

	mu            sync.Mutex
	inflight      int
	maxInflight   int
	snapshotReads int
	commitReads   int
}

func (s *trackedSnapshotReadStore) Get(ctx context.Context, key string) ([]byte, error) {
	done, err := s.begin(ctx, key)
	if err != nil {
		return nil, err
	}
	defer done()
	return s.ObjectStore.Get(ctx, key)
}

func (s *trackedSnapshotReadStore) GetWithMeta(ctx context.Context, key string) ([]byte, ObjectMeta, error) {
	done, err := s.begin(ctx, key)
	if err != nil {
		return nil, ObjectMeta{}, err
	}
	defer done()
	return s.ObjectStore.GetWithMeta(ctx, key)
}

func (s *trackedSnapshotReadStore) begin(ctx context.Context, key string) (func(), error) {
	tracked := strings.Contains(key, "/snapshots/") || strings.Contains(key, "/commits/")
	if !tracked {
		return func() {}, nil
	}
	s.mu.Lock()
	s.inflight++
	if s.inflight > s.maxInflight {
		s.maxInflight = s.inflight
	}
	if strings.Contains(key, "/snapshots/") {
		s.snapshotReads++
	}
	if strings.Contains(key, "/commits/") {
		s.commitReads++
	}
	s.mu.Unlock()
	if s.delay > 0 {
		select {
		case <-time.After(s.delay):
		case <-ctx.Done():
			s.finish()
			return nil, ctx.Err()
		}
	}
	return s.finish, nil
}

func (s *trackedSnapshotReadStore) finish() {
	s.mu.Lock()
	s.inflight--
	s.mu.Unlock()
}

func (s *trackedSnapshotReadStore) Reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.maxInflight = 0
	s.snapshotReads = 0
	s.commitReads = 0
}

func (s *trackedSnapshotReadStore) MaxInflight() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.maxInflight
}

func (s *trackedSnapshotReadStore) SnapshotReads() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.snapshotReads
}

func (s *trackedSnapshotReadStore) CommitReads() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.commitReads
}
