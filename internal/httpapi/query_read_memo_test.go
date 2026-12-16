package httpapi

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"github.com/SamuelSupe/graphdb/v3/internal/query"
	"github.com/SamuelSupe/graphdb/v3/internal/storage"
)

func TestQueryReadMemoAvoidsDuplicateManifestAndCatalogReads(t *testing.T) {
	ctx := context.Background()
	base := storage.NewMemoryStore()
	writer := storage.NewTenantStore(base, "test")
	if _, err := writer.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}}}, storage.CommitOptions{}); err != nil {
		t.Fatalf("commit: %v", err)
	}
	if _, err := writer.RebuildIndexes(ctx, "tenant-a"); err != nil {
		t.Fatalf("rebuild indexes: %v", err)
	}
	objects := &queryCountingStore{ObjectStore: base}
	server := &Server{Store: storage.NewTenantStore(objects, "test")}
	memoCtx := storage.WithQueryReadMemo(ctx)
	request := httptest.NewRequest("GET", "/v1/query", nil).WithContext(memoCtx)
	if _, err := server.readTarget(request, "tenant-a", readFreshness{}); err != nil {
		t.Fatalf("first target: %v", err)
	}
	if _, err := server.readTarget(request, "tenant-a", readFreshness{}); err != nil {
		t.Fatalf("second target: %v", err)
	}
	if _, _, ok := server.Store.QueryOptions(memoCtx, "tenant-a", 1, false); !ok {
		t.Fatal("lazy query options unavailable")
	}
	secondRequestCtx := storage.WithQueryReadMemo(context.Background())
	if _, _, ok := server.Store.QueryOptions(secondRequestCtx, "tenant-a", 1, false); !ok {
		t.Fatal("cross-request lazy query options unavailable")
	}
	if _, _, ok := server.Store.QueryOptions(storage.WithQueryReadMemo(context.Background()), "tenant-a", unconstrainedVersion, false); !ok {
		t.Fatal("allow-stale catalog options unavailable")
	}
	if got := objects.countContains("/manifest.parquet"); got != 1 {
		t.Fatalf("manifest reads = %d, want 1", got)
	}
	if got := objects.countContains("/indexes/catalog.parquet"); got != 1 {
		t.Fatalf("catalog reads = %d, want 1", got)
	}
	if got := objects.countContains("/reverse-index/catalog.json"); got != 0 {
		t.Fatalf("match query reverse catalog reads = %d, want 0", got)
	}
	reverseCtx := storage.WithQueryReadMemo(context.Background())
	if _, _, ok := server.Store.QueryOptions(
		reverseCtx,
		"tenant-a",
		1,
		true,
	); !ok {
		t.Fatal("reverse query options unavailable")
	}
	if got := objects.countContains("/reverse-index/catalog.json"); got != 1 {
		t.Fatalf("incoming query reverse catalog reads = %d, want 1", got)
	}
	if _, _, ok := server.Store.QueryOptions(
		storage.WithQueryReadMemo(context.Background()),
		"tenant-a",
		1,
		true,
	); !ok {
		t.Fatal("cached reverse query options unavailable")
	}
	if got := objects.countContains("/reverse-index/catalog.json"); got != 1 {
		t.Fatalf("cached reverse catalog reads = %d, want 1 total", got)
	}
}

func TestScanConfirmsOneHeadPerRequestAndRechecksMinimum(t *testing.T) {
	ctx := t.Context()
	base := storage.NewMemoryStore()
	writer := storage.NewTenantStore(base, "test")
	defer writer.ShutdownTasks(ctx)
	if _, err := writer.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertRelationTypes: []graph.RelationType{{Name: "links", FromKind: "host", ToKind: "host", Directed: true}},
		UpsertEntities:      []graph.Entity{{ID: "host:a", Kind: "host"}, {ID: "host:b", Kind: "host"}},
		UpsertEdges:         []graph.Edge{{ID: "e1", From: "host:a", To: "host:b", Type: "links"}},
	}, storage.CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.RebuildIndexes(ctx, "tenant-a"); err != nil {
		t.Fatal(err)
	}
	objects := &queryCountingStore{ObjectStore: base}
	reader := storage.NewTenantStore(objects, "test")
	reader.ReadOnly = true
	defer reader.ShutdownTasks(ctx)
	handler := (&Server{Store: reader, Mode: "reader"}).Handler()
	scan := func(path string, status int, version int64) {
		t.Helper()
		before := objects.countContains("/manifest.parquet")
		w := serveJSON(handler, http.MethodGet, "/v1/"+path, "tenant-a", nil)
		if w.Code != status {
			t.Fatalf("%s: %d %s", path, w.Code, w.Body.String())
		}
		if got := objects.countContains("/manifest.parquet") - before; got != 1 {
			t.Fatalf("%s: %d head reads within one request", path, got)
		}
		if status == http.StatusOK {
			var header struct{ Version int64 }
			if err := json.NewDecoder(w.Body).Decode(&header); err != nil || header.Version != version {
				t.Fatalf("%s: version %d, want %d: %v", path, header.Version, version, err)
			}
		}
	}
	for _, path := range []string{"entities?limit=1", "edges?limit=1", "entities/stream", "edges/stream"} {
		scan(path, http.StatusOK, 1)
	}
	scan("entities?min_version=2", http.StatusServiceUnavailable, 0)
	if _, err := writer.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:c", Kind: "host"}}}, storage.CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.RebuildIndexes(ctx, "tenant-a"); err != nil {
		t.Fatal(err)
	}
	scan("entities?min_version=2", http.StatusOK, 2)
}

func TestAllowStaleWithoutMinimumSkipsManifestProbe(t *testing.T) {
	objects := &queryCountingStore{ObjectStore: storage.NewMemoryStore()}
	server := &Server{Store: storage.NewTenantStore(objects, "test")}
	request := httptest.NewRequest("GET", "/v1/query?allow_stale=true", nil)
	target, err := server.readTarget(request, "tenant-a", readFreshness{})
	if err != nil {
		t.Fatalf("read target: %v", err)
	}
	if !target.AllowStale || target.TargetVersion != 0 || target.ManifestVersion != unconstrainedVersion {
		t.Fatalf("target = %#v", target)
	}
	if got := objects.countContains("/manifests/"); got != 0 {
		t.Fatalf("manifest reads = %d, want 0", got)
	}
}

func TestQueryReadMemoKeysIndexCatalogByVersion(t *testing.T) {
	ctx := context.Background()
	base := storage.NewMemoryStore()
	store := storage.NewTenantStore(base, "test")
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}},
	}, storage.CommitOptions{}); err != nil {
		t.Fatalf("commit version 1: %v", err)
	}
	if _, err := store.RebuildIndexes(ctx, "tenant-a"); err != nil {
		t.Fatalf("rebuild indexes version 1: %v", err)
	}

	server := &Server{Store: store}
	memoCtx := storage.WithQueryReadMemo(ctx)
	first, err := server.Store.QueryCatalog(memoCtx, "tenant-a", 1)
	if err != nil {
		t.Fatalf("catalog version 1: %v", err)
	}

	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:b", Kind: "host"}},
	}, storage.CommitOptions{}); err != nil {
		t.Fatalf("commit version 2: %v", err)
	}
	if _, err := store.RebuildIndexes(ctx, "tenant-a"); err != nil {
		t.Fatalf("rebuild indexes version 2: %v", err)
	}
	second, err := server.Store.QueryCatalog(memoCtx, "tenant-a", 2)
	if err != nil {
		t.Fatalf("catalog version 2: %v", err)
	}
	if first.Version != 1 || second.Version != 2 {
		t.Fatalf("catalog versions = %d, %d; want 1, 2", first.Version, second.Version)
	}
}

func TestLazyIndexFailureBacksOffBeforeMaterializedRetry(t *testing.T) {
	ctx := context.Background()
	base := storage.NewMemoryStore()
	writer := storage.NewTenantStore(base, "test")
	if _, err := writer.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertCITypes:  []graph.CIType{{Name: "host"}},
		UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}},
	}, storage.CommitOptions{}); err != nil {
		t.Fatalf("commit: %v", err)
	}
	if _, err := writer.RebuildIndexes(ctx, "tenant-a"); err != nil {
		t.Fatalf("rebuild indexes: %v", err)
	}
	objects, err := base.List(ctx, "test/tenants/tenant-a/indexes/")
	if err != nil {
		t.Fatal(err)
	}
	deleted := 0
	for _, object := range objects {
		if !strings.Contains(object.Key, "/entities/pages/") {
			continue
		}
		if err := base.Delete(ctx, object.Key); err != nil {
			t.Fatal(err)
		}
		deleted++
	}
	if deleted == 0 {
		t.Fatal("no entity page objects were deleted")
	}
	counting := &queryCountingStore{ObjectStore: base}
	reader := storage.NewTenantStore(counting, "test")
	server := &Server{
		Store: reader,
		Cache: storage.NewReaderCache(reader, time.Minute),
		Mode:  "reader",
	}
	handler := server.Handler()
	request := query.Request{Op: "match", Kind: "host", Limit: 1}
	first := serveJSON(handler, http.MethodPost, "/v1/query", "tenant-a", request)
	if first.Code != http.StatusOK {
		t.Fatalf("first fallback = %d body=%s", first.Code, first.Body.String())
	}
	pageReads := counting.countContains("/entities/pages/")
	if pageReads == 0 {
		t.Fatal("first query did not attempt the stale lazy index")
	}
	second := serveJSON(handler, http.MethodPost, "/v1/query", "tenant-a", request)
	if second.Code != http.StatusOK {
		t.Fatalf("second fallback = %d body=%s", second.Code, second.Body.String())
	}
	if got := counting.countContains("/entities/pages/"); got != pageReads {
		t.Fatalf("entity page reads = %d, want %d during lazy backoff", got, pageReads)
	}
}

type queryCountingStore struct {
	storage.ObjectStore
	mu   sync.Mutex
	gets map[string]int
}

func (s *queryCountingStore) GetWithMeta(ctx context.Context, key string) ([]byte, storage.ObjectMeta, error) {
	s.mu.Lock()
	if s.gets == nil {
		s.gets = map[string]int{}
	}
	s.gets[key]++
	s.mu.Unlock()
	return s.ObjectStore.GetWithMeta(ctx, key)
}

func (s *queryCountingStore) countContains(fragment string) int {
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
