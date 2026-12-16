package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"github.com/SamuelSupe/graphdb/v3/internal/storage"
)

type blockingScanGraphStore struct {
	storage.ObjectStore
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func (s *blockingScanGraphStore) Get(ctx context.Context, key string) ([]byte, error) {
	if strings.Contains(key, "/commits/") || strings.Contains(key, "/snapshots/") {
		s.once.Do(func() { close(s.started) })
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-s.release:
		}
	}
	return s.ObjectStore.Get(ctx, key)
}

func TestHTTPListEntitiesEdgesAndExportSnapshot(t *testing.T) {
	ctx := context.Background()
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	seedHTTPScanTenant(t, ctx, store)
	if _, err := store.RebuildIndexes(ctx, "tenant-a"); err != nil {
		t.Fatalf("rebuild indexes: %v", err)
	}
	handler := (&Server{Store: store, Mode: "all"}).Handler()

	first := serveJSON(handler, http.MethodGet, "/v1/entities?kind=host&limit=1", "tenant-a", nil)
	if first.Code != http.StatusOK {
		t.Fatalf("entities first page = %d body=%s", first.Code, first.Body.String())
	}
	var firstPage storage.EntityScanResult
	if err := json.Unmarshal(first.Body.Bytes(), &firstPage); err != nil {
		t.Fatalf("decode first page: %v", err)
	}
	if len(firstPage.Entities) != 1 || firstPage.NextCursor == "" || !firstPage.IndexedRead {
		t.Fatalf("first page = %#v", firstPage)
	}
	second := serveJSON(handler, http.MethodGet, "/v1/entities?kind=host&limit=1&cursor="+firstPage.NextCursor, "tenant-a", nil)
	if second.Code != http.StatusOK {
		t.Fatalf("entities second page = %d body=%s", second.Code, second.Body.String())
	}
	var secondPage storage.EntityScanResult
	if err := json.Unmarshal(second.Body.Bytes(), &secondPage); err != nil {
		t.Fatalf("decode second page: %v", err)
	}
	if len(secondPage.Entities) != 1 || secondPage.NextCursor != "" {
		t.Fatalf("second page = %#v", secondPage)
	}

	manual := serveJSON(handler, http.MethodGet, "/v1/entities?source=manual", "tenant-a", nil)
	if manual.Code != http.StatusOK || !strings.Contains(manual.Body.String(), `"id":"host:b"`) || strings.Contains(manual.Body.String(), `"id":"host:a"`) {
		t.Fatalf("manual entities = %d body=%s", manual.Code, manual.Body.String())
	}
	edges := serveJSON(handler, http.MethodGet, "/v1/edges?type=runs_on&from=service:api", "tenant-a", nil)
	if edges.Code != http.StatusOK || !strings.Contains(edges.Body.String(), `"from":"service:api"`) {
		t.Fatalf("edges = %d body=%s", edges.Code, edges.Body.String())
	}
	snapshot := serveJSON(handler, http.MethodGet, "/v1/export/snapshot", "tenant-a", nil)
	if snapshot.Code != http.StatusOK || !strings.Contains(snapshot.Body.String(), `"snapshot"`) || !strings.Contains(snapshot.Body.String(), `"entities"`) {
		t.Fatalf("snapshot = %d body=%s", snapshot.Code, snapshot.Body.String())
	}
}

func TestHTTPListEntitiesCursorStaysOnPinnedVersionAfterManifestAdvance(t *testing.T) {
	ctx := context.Background()
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	seedHTTPScanTenant(t, ctx, store)
	catalog, err := store.RebuildIndexes(ctx, "tenant-a")
	if err != nil {
		t.Fatalf("rebuild indexes: %v", err)
	}
	handler := (&Server{Store: store, Mode: "reader"}).Handler()

	first := serveJSON(handler, http.MethodGet, "/v1/entities?kind=host&limit=1", "tenant-a", nil)
	if first.Code != http.StatusOK {
		t.Fatalf("entities first page = %d body=%s", first.Code, first.Body.String())
	}
	var firstPage storage.EntityScanResult
	if err := json.Unmarshal(first.Body.Bytes(), &firstPage); err != nil {
		t.Fatalf("decode first page: %v", err)
	}
	if firstPage.Version != catalog.Version || firstPage.NextCursor == "" {
		t.Fatalf("first page = %#v, want cursor pinned to catalog version %d", firstPage, catalog.Version)
	}
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:c", Kind: "host", Fields: graph.Fields{"hostname": "app-c"}}},
	}, storage.CommitOptions{}); err != nil {
		t.Fatalf("advance manifest: %v", err)
	}

	second := serveJSON(handler, http.MethodGet, "/v1/entities?kind=host&limit=1&cursor="+firstPage.NextCursor, "tenant-a", nil)
	if second.Code != http.StatusOK {
		t.Fatalf("entities second page = %d body=%s", second.Code, second.Body.String())
	}
	var secondPage storage.EntityScanResult
	if err := json.Unmarshal(second.Body.Bytes(), &secondPage); err != nil {
		t.Fatalf("decode second page: %v", err)
	}
	if secondPage.Version != catalog.Version ||
		len(secondPage.Entities) != 1 ||
		secondPage.NextCursor != "" ||
		strings.Contains(second.Body.String(), `"id":"host:c"`) {
		t.Fatalf("second page = %#v body=%s, want pinned version %d without new entity", secondPage, second.Body.String(), catalog.Version)
	}
}

func TestHTTPWarmScanCursorSurvivesManifestAdvanceAndCacheClear(t *testing.T) {
	ctx := context.Background()
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	seedHTTPScanTenant(t, ctx, store)
	catalog, err := store.RebuildIndexes(ctx, "tenant-a")
	if err != nil {
		t.Fatalf("rebuild indexes: %v", err)
	}
	cache := storage.NewReaderCache(store, time.Minute)
	if _, _, err := cache.Load(ctx, "tenant-a"); err != nil {
		t.Fatalf("warm cache: %v", err)
	}
	handler := (&Server{Store: store, Cache: cache, Mode: "all"}).Handler()

	first := serveJSON(handler, http.MethodGet, "/v1/entities?kind=host&limit=1", "tenant-a", nil)
	if first.Code != http.StatusOK {
		t.Fatalf("warm entities first page = %d body=%s", first.Code, first.Body.String())
	}
	var firstPage storage.EntityScanResult
	if err := json.Unmarshal(first.Body.Bytes(), &firstPage); err != nil {
		t.Fatalf("decode warm first page: %v", err)
	}
	if len(firstPage.Entities) != 1 || firstPage.NextCursor == "" || firstPage.Version != catalog.Version || firstPage.IndexedRead {
		t.Fatalf("warm first page = %#v, want graph view at catalog version %d", firstPage, catalog.Version)
	}
	firstID := firstPage.Entities[0].ID

	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:c", Kind: "host", Fields: graph.Fields{"hostname": "app-c"}}},
	}, storage.CommitOptions{}); err != nil {
		t.Fatalf("advance manifest: %v", err)
	}
	cache.Invalidate("tenant-a")

	second := serveJSON(handler, http.MethodGet, "/v1/entities?kind=host&limit=1&cursor="+firstPage.NextCursor, "tenant-a", nil)
	if second.Code != http.StatusOK {
		t.Fatalf("persisted continuation = %d body=%s", second.Code, second.Body.String())
	}
	var secondPage storage.EntityScanResult
	if err := json.Unmarshal(second.Body.Bytes(), &secondPage); err != nil {
		t.Fatalf("decode persisted continuation: %v", err)
	}
	if len(secondPage.Entities) != 1 || secondPage.NextCursor != "" || secondPage.Version != catalog.Version || !secondPage.IndexedRead {
		t.Fatalf("persisted continuation = %#v, want one remaining v%d indexed entity", secondPage, catalog.Version)
	}
	if secondPage.Entities[0].ID == firstID || secondPage.Entities[0].ID == "host:c" {
		t.Fatalf("persisted continuation entity = %#v, want a distinct pre-advance entity", secondPage.Entities[0])
	}
}

func TestHTTPWarmS3ScanRebindsRepeatedPage(t *testing.T) {
	ctx := t.Context()
	s3 := newHTTPTestS3Server(t, "graphdb")
	objects := s3.newS3Store(t)
	writer := storage.NewTenantStore(objects, "test")
	defer writer.StopBackground()
	seedHTTPScanTenant(t, ctx, writer)
	store := storage.NewTenantStore(s3.newS3Store(t), "test")
	defer store.StopBackground()
	cache := storage.NewReaderCache(store, time.Minute)
	defer cache.Close()
	if _, _, err := cache.Load(ctx, "tenant-a"); err != nil {
		t.Fatal(err)
	}
	h := (&Server{Store: store, Cache: cache, Mode: "all", StorageBackend: "s3"}).Handler()
	const hosts = "/v1/entities?kind=host&limit=1"
	read := func(path string) storage.EntityScanResult {
		t.Helper()
		r := serveJSON(h, http.MethodGet, path, "tenant-a", nil)
		var result storage.EntityScanResult
		if r.Code != http.StatusOK || json.Unmarshal(r.Body.Bytes(), &result) != nil || result.IndexedRead || len(result.Entities) != 1 {
			t.Fatalf("page %d %s", r.Code, r.Body)
		}
		return result
	}
	first := read(hosts)
	for range 3 {
		if p := read(hosts); !reflect.DeepEqual(p, first) || p.NextCursor == "" {
			t.Fatalf("inconsistent first page %+v", p)
		}
	}
	if err := objects.Put(ctx, "test/control/tenant-generations/tenant-a.json", []byte("3")); err != nil {
		t.Fatal(err)
	}
	fresh := read(hosts)
	if fresh.NextCursor == first.NextCursor || !reflect.DeepEqual(fresh.Entities, first.Entities) {
		t.Fatalf("page generation %+v", fresh)
	}
	if p := read(hosts + "&cursor=" + fresh.NextCursor); p.NextCursor != "" || p.Entities[0].ID == first.Entities[0].ID {
		t.Fatalf("invalid continuation %+v", p)
	}
	if p := read("/v1/entities?kind=service&limit=1"); p.Entities[0].Kind != "service" {
		t.Fatalf("wrong kind %+v", p)
	}
	if r := serveJSON(h, http.MethodGet, hosts+"&min_version=2", "tenant-a", nil); r.Code == http.StatusOK {
		t.Fatal("served a page below min_version")
	}
}

func TestHTTPWarmScanChecksGenerationOncePerReadPath(t *testing.T) {
	for _, indexed := range []bool{false, true} {
		t.Run(fmt.Sprintf("indexed=%v", indexed), func(t *testing.T) {
			ctx := context.Background()
			base := storage.NewMemoryStore()
			counting := &queryCountingStore{ObjectStore: base}
			protected := storage.NewReadProtectedObjectStore(counting, storage.ReadProtectionConfig{})
			objects := storage.NewWriterObjectCache(protected, storage.WriterObjectCacheConfig{MaxKeys: 256, NegativeTTL: time.Minute})
			store := storage.NewTenantStore(objects, "test")
			store.LifecycleCacheTTL = time.Minute
			seedHTTPScanTenant(t, ctx, store)
			if indexed {
				if _, err := store.RebuildIndexes(ctx, "tenant-a"); err != nil {
					t.Fatal(err)
				}
			}
			cache := storage.NewReaderCache(store, time.Minute)
			defer cache.Close()
			if _, _, err := cache.Load(ctx, "tenant-a"); err != nil {
				t.Fatal(err)
			}
			handler := (&Server{Store: store, Cache: cache, Mode: "all"}).Handler()
			const path = "/v1/entities?kind=host&limit=1"
			firstPage := func() storage.EntityScanResult {
				t.Helper()
				before := counting.countContains("/control/tenant-generations/")
				first := serveJSON(handler, http.MethodGet, path, "tenant-a", nil)
				var page storage.EntityScanResult
				if first.Code != http.StatusOK || json.Unmarshal(first.Body.Bytes(), &page) != nil || len(page.Entities) != 1 || page.IndexedRead || page.NextCursor == "" {
					t.Fatalf("warm page = %d %s", first.Code, first.Body.String())
				}
				if got := counting.countContains("/control/tenant-generations/") - before; got != 1 {
					t.Errorf("warm page read generation %d times, want one fresh lookup", got)
				}
				return page
			}
			original := firstPage()
			before := counting.countContains("/control/tenant-generations/")
			edges := serveJSON(handler, http.MethodGet, "/v1/edges?type=runs_on&limit=1", "tenant-a", nil)
			if got := counting.countContains("/control/tenant-generations/") - before; edges.Code != http.StatusOK || got != 1 {
				t.Fatalf("warm edges = %d %s, generation lookups = %d", edges.Code, edges.Body.String(), got)
			}
			// Simulate another writer advancing the generation without changing
			// the cached graph version or invalidating this node's object cache.
			if err := base.Put(ctx, "test/control/tenant-generations/tenant-a.json", []byte("3")); err != nil {
				t.Fatal(err)
			}
			if stale := serveJSON(handler, http.MethodGet, path+"&cursor="+original.NextCursor, "tenant-a", nil); stale.Code == http.StatusOK {
				t.Fatalf("accepted cursor from previous generation: %s", stale.Body.String())
			}
			fresh := firstPage()
			before = counting.countContains("/control/tenant-generations/")
			second := serveJSON(handler, http.MethodGet, path+"&cursor="+fresh.NextCursor, "tenant-a", nil)
			var page storage.EntityScanResult
			if second.Code != http.StatusOK || json.Unmarshal(second.Body.Bytes(), &page) != nil ||
				len(page.Entities) != 1 || page.Entities[0].ID == fresh.Entities[0].ID || page.NextCursor != "" || page.IndexedRead != indexed {
				t.Fatalf("new generation continuation = %d %s", second.Code, second.Body.String())
			}
			if got := counting.countContains("/control/tenant-generations/") - before; indexed && got != 1 {
				t.Errorf("index continuation read generation %d times, want one fresh lookup", got)
			}
		})
	}
}

func TestHTTPListEdgesCursorStaysOnPinnedVersionAfterManifestAdvance(t *testing.T) {
	ctx := context.Background()
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	seedHTTPScanTenant(t, ctx, store)
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEdges: []graph.Edge{{
			ID:         "collector-edge-2",
			Type:       "runs_on",
			From:       "service:api",
			To:         "host:b",
			Source:     "agent",
			ExternalID: "edge-2",
		}},
	}, storage.CommitOptions{}); err != nil {
		t.Fatalf("seed second edge: %v", err)
	}
	catalog, err := store.RebuildIndexes(ctx, "tenant-a")
	if err != nil {
		t.Fatalf("rebuild indexes: %v", err)
	}
	handler := (&Server{Store: store, Mode: "reader"}).Handler()

	first := serveJSON(handler, http.MethodGet, "/v1/edges?type=runs_on&limit=1", "tenant-a", nil)
	if first.Code != http.StatusOK {
		t.Fatalf("edges first page = %d body=%s", first.Code, first.Body.String())
	}
	var firstPage storage.EdgeScanResult
	if err := json.Unmarshal(first.Body.Bytes(), &firstPage); err != nil {
		t.Fatalf("decode first page: %v", err)
	}
	if firstPage.Version != catalog.Version || firstPage.NextCursor == "" {
		t.Fatalf("first edge page = %#v, want cursor pinned to catalog version %d", firstPage, catalog.Version)
	}
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:c", Kind: "host", Fields: graph.Fields{"hostname": "app-c"}}},
		UpsertEdges: []graph.Edge{{
			ID:         "collector-edge-3",
			Type:       "runs_on",
			From:       "service:api",
			To:         "host:c",
			Source:     "agent",
			ExternalID: "edge-3",
		}},
	}, storage.CommitOptions{}); err != nil {
		t.Fatalf("advance manifest: %v", err)
	}

	second := serveJSON(handler, http.MethodGet, "/v1/edges?type=runs_on&limit=1&cursor="+firstPage.NextCursor, "tenant-a", nil)
	if second.Code != http.StatusOK {
		t.Fatalf("edges second page = %d body=%s", second.Code, second.Body.String())
	}
	var secondPage storage.EdgeScanResult
	if err := json.Unmarshal(second.Body.Bytes(), &secondPage); err != nil {
		t.Fatalf("decode second page: %v", err)
	}
	if secondPage.Version != catalog.Version ||
		len(secondPage.Edges) != 1 ||
		secondPage.NextCursor != "" ||
		strings.Contains(second.Body.String(), `"to":"host:c"`) {
		t.Fatalf("second edge page = %#v body=%s, want pinned version %d without new edge", secondPage, second.Body.String(), catalog.Version)
	}
}

func TestHTTPStreamEntitiesCursorStaysOnPinnedVersionAfterManifestAdvance(t *testing.T) {
	ctx := context.Background()
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	seedHTTPScanTenant(t, ctx, store)
	catalog, err := store.RebuildIndexes(ctx, "tenant-a")
	if err != nil {
		t.Fatalf("rebuild indexes: %v", err)
	}
	handler := (&Server{Store: store, Mode: "reader"}).Handler()

	first := serveJSON(handler, http.MethodGet, "/v1/entities?kind=host&limit=1", "tenant-a", nil)
	if first.Code != http.StatusOK {
		t.Fatalf("entities first page = %d body=%s", first.Code, first.Body.String())
	}
	var firstPage storage.EntityScanResult
	if err := json.Unmarshal(first.Body.Bytes(), &firstPage); err != nil {
		t.Fatalf("decode first page: %v", err)
	}
	if firstPage.Version != catalog.Version || firstPage.NextCursor == "" {
		t.Fatalf("first page = %#v, want cursor pinned to catalog version %d", firstPage, catalog.Version)
	}
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:c", Kind: "host", Fields: graph.Fields{"hostname": "app-c"}}},
	}, storage.CommitOptions{}); err != nil {
		t.Fatalf("advance manifest: %v", err)
	}

	stream := serveJSON(handler, http.MethodGet, "/v1/entities/stream?kind=host&cursor="+firstPage.NextCursor, "tenant-a", nil)
	body := stream.Body.String()
	if stream.Code != http.StatusOK ||
		!strings.Contains(body, `"done":true`) ||
		strings.Contains(body, "cursor version") ||
		strings.Contains(body, `"id":"host:c"`) {
		t.Fatalf("entity stream continuation = %d body=%s", stream.Code, body)
	}
}

func TestHTTPStreamEdgesCursorStaysOnPinnedVersionAfterManifestAdvance(t *testing.T) {
	ctx := context.Background()
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	seedHTTPScanTenant(t, ctx, store)
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEdges: []graph.Edge{{
			ID:         "collector-edge-2",
			Type:       "runs_on",
			From:       "service:api",
			To:         "host:b",
			Source:     "agent",
			ExternalID: "edge-2",
		}},
	}, storage.CommitOptions{}); err != nil {
		t.Fatalf("seed second edge: %v", err)
	}
	catalog, err := store.RebuildIndexes(ctx, "tenant-a")
	if err != nil {
		t.Fatalf("rebuild indexes: %v", err)
	}
	handler := (&Server{Store: store, Mode: "reader"}).Handler()

	first := serveJSON(handler, http.MethodGet, "/v1/edges?type=runs_on&limit=1", "tenant-a", nil)
	if first.Code != http.StatusOK {
		t.Fatalf("edges first page = %d body=%s", first.Code, first.Body.String())
	}
	var firstPage storage.EdgeScanResult
	if err := json.Unmarshal(first.Body.Bytes(), &firstPage); err != nil {
		t.Fatalf("decode first page: %v", err)
	}
	if firstPage.Version != catalog.Version || firstPage.NextCursor == "" {
		t.Fatalf("first edge page = %#v, want cursor pinned to catalog version %d", firstPage, catalog.Version)
	}
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:c", Kind: "host", Fields: graph.Fields{"hostname": "app-c"}}},
		UpsertEdges: []graph.Edge{{
			ID:         "collector-edge-3",
			Type:       "runs_on",
			From:       "service:api",
			To:         "host:c",
			Source:     "agent",
			ExternalID: "edge-3",
		}},
	}, storage.CommitOptions{}); err != nil {
		t.Fatalf("advance manifest: %v", err)
	}

	stream := serveJSON(handler, http.MethodGet, "/v1/edges/stream?type=runs_on&cursor="+firstPage.NextCursor, "tenant-a", nil)
	body := stream.Body.String()
	if stream.Code != http.StatusOK ||
		!strings.Contains(body, `"done":true`) ||
		strings.Contains(body, "cursor version") ||
		strings.Contains(body, `"to":"host:c"`) {
		t.Fatalf("edge stream continuation = %d body=%s", stream.Code, body)
	}
}

func TestHTTPScanMinVersionFallsBackWhenCatalogIsStale(t *testing.T) {
	ctx := context.Background()
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	seedHTTPScanTenant(t, ctx, store)
	if _, err := store.RebuildIndexes(ctx, "tenant-a"); err != nil {
		t.Fatalf("rebuild indexes: %v", err)
	}
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:c", Kind: "host", Fields: graph.Fields{"hostname": "app-c"}}},
	}, storage.CommitOptions{}); err != nil {
		t.Fatalf("commit v2: %v", err)
	}
	handler := (&Server{Store: store, Mode: "reader"}).Handler()

	rr := serveJSON(handler, http.MethodGet, "/v1/entities?kind=host&min_version=2", "tenant-a", nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("entities = %d body=%s", rr.Code, rr.Body.String())
	}
	var page storage.EntityScanResult
	if err := json.Unmarshal(rr.Body.Bytes(), &page); err != nil {
		t.Fatalf("decode page: %v", err)
	}
	if page.Version != 2 || len(page.Entities) != 3 || !strings.Contains(rr.Body.String(), `"id":"host:c"`) {
		t.Fatalf("page = %#v", page)
	}
}

func TestHTTPListEntitiesCursorKeepsGraphFallbackWhenCatalogIsStale(t *testing.T) {
	ctx := context.Background()
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	seedHTTPScanTenant(t, ctx, store)
	if _, err := store.RebuildIndexes(ctx, "tenant-a"); err != nil {
		t.Fatalf("rebuild indexes: %v", err)
	}
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertRelationTypes: []graph.RelationType{{
			Name: "depends_on", FromKind: "service", ToKind: "service", Directed: true,
		}},
	}, storage.CommitOptions{}); err != nil {
		t.Fatalf("commit v2: %v", err)
	}
	handler := (&Server{Store: store, Mode: "reader"}).Handler()

	cursor := ""
	seen := map[string]struct{}{}
	for pageNumber := 1; ; pageNumber++ {
		path := "/v1/entities?kind=host&limit=1"
		if cursor == "" {
			path += "&min_version=2"
		} else {
			path += "&cursor=" + cursor
		}
		rr := serveJSON(handler, http.MethodGet, path, "tenant-a", nil)
		if rr.Code != http.StatusOK {
			t.Fatalf("page %d = %d body=%s", pageNumber, rr.Code, rr.Body.String())
		}
		var page storage.EntityScanResult
		if err := json.Unmarshal(rr.Body.Bytes(), &page); err != nil {
			t.Fatalf("decode page %d: %v", pageNumber, err)
		}
		if page.Version != 2 || page.IndexedRead || len(page.Entities) != 1 {
			t.Fatalf("page %d = %#v, want graph fallback at version 2", pageNumber, page)
		}
		seen[page.Entities[0].ID] = struct{}{}
		cursor = page.NextCursor
		if cursor == "" {
			break
		}
		if pageNumber > 3 {
			t.Fatalf("pagination did not finish: seen=%#v", seen)
		}
	}
	if len(seen) != 2 {
		t.Fatalf("paged entities = %#v, want both hosts", seen)
	}
	for _, id := range []string{"host:a", "host:b"} {
		if _, ok := seen[id]; !ok {
			t.Fatalf("paged entities = %#v, missing %s", seen, id)
		}
	}
}

func TestHTTPScanReadAdmissionReturns429(t *testing.T) {
	ctx := context.Background()
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	seedHTTPScanTenant(t, ctx, store)
	admission := NewQueryAdmission(1, 1, 0)
	release, err := admission.Acquire(ctx, "tenant-a")
	if err != nil {
		t.Fatalf("hold admission: %v", err)
	}
	defer release()
	admission.queueTimeout = time.Millisecond
	handler := (&Server{Store: store, Mode: "reader", ReadAdmission: admission}).Handler()

	rr := serveJSON(handler, http.MethodGet, "/v1/entities?kind=host", "tenant-a", nil)
	if rr.Code != http.StatusTooManyRequests ||
		!strings.Contains(rr.Body.String(), `"code":"too_many_requests"`) ||
		!strings.Contains(rr.Body.String(), "read admission queue timeout") {
		t.Fatalf("read admission = %d body=%s", rr.Code, rr.Body.String())
	}
}

func TestHTTPScanFallbackUsesReaderCacheLoadAdmission(t *testing.T) {
	ctx := context.Background()
	objects := storage.NewMemoryStore()
	writer := storage.NewTenantStore(objects, "test")
	for _, tenantID := range []string{"tenant-a", "tenant-b"} {
		if _, err := writer.Commit(ctx, tenantID, graph.Mutations{
			UpsertEntities: []graph.Entity{{ID: "host:" + tenantID, Kind: "host"}},
		}, storage.CommitOptions{}); err != nil {
			t.Fatalf("commit %s: %v", tenantID, err)
		}
	}
	blocked := &blockingScanGraphStore{
		ObjectStore: objects,
		started:     make(chan struct{}),
		release:     make(chan struct{}),
	}
	released := false
	defer func() {
		if !released {
			close(blocked.release)
		}
	}()
	reader := storage.NewTenantStore(blocked, "test")
	cache := storage.NewReaderCache(reader, time.Minute)
	cache.ConfigureLoadAdmission(1, 10*time.Millisecond)
	firstDone := make(chan error, 1)
	go func() {
		_, _, err := cache.Load(ctx, "tenant-a")
		firstDone <- err
	}()
	select {
	case <-blocked.started:
	case <-time.After(time.Second):
		t.Fatal("first graph load did not start")
	}

	handler := (&Server{Store: reader, Cache: cache, Mode: "reader"}).Handler()
	rr := serveJSON(handler, http.MethodGet, "/v1/entities?kind=host", "tenant-b", nil)
	if rr.Code != http.StatusTooManyRequests ||
		rr.Header().Get("Retry-After") == "" ||
		!strings.Contains(rr.Body.String(), `"code":"too_many_requests"`) ||
		!strings.Contains(rr.Body.String(), "reader graph load admission timeout") {
		t.Fatalf("scan fallback admission = %d headers=%#v body=%s", rr.Code, rr.Header(), rr.Body.String())
	}

	close(blocked.release)
	released = true
	if err := <-firstDone; err != nil {
		t.Fatalf("first graph load: %v", err)
	}
}

func TestHTTPScanStreamsNDJSON(t *testing.T) {
	ctx := context.Background()
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	seedHTTPScanTenant(t, ctx, store)
	if _, err := store.RebuildIndexes(ctx, "tenant-a"); err != nil {
		t.Fatalf("rebuild indexes: %v", err)
	}
	handler := (&Server{Store: store, Mode: "all"}).Handler()

	entities := serveJSON(handler, http.MethodGet, "/v1/entities/stream?kind=host", "tenant-a", nil)
	if entities.Code != http.StatusOK || !strings.Contains(entities.Body.String(), `"resource":"entity"`) || !strings.Contains(entities.Body.String(), `"entity"`) || !strings.Contains(entities.Body.String(), `"done":true`) {
		t.Fatalf("entity stream = %d body=%s", entities.Code, entities.Body.String())
	}
	edges := serveJSON(handler, http.MethodGet, "/v1/edges/stream?type=runs_on", "tenant-a", nil)
	if edges.Code != http.StatusOK || !strings.Contains(edges.Body.String(), `"resource":"edge"`) || !strings.Contains(edges.Body.String(), `"edge"`) || !strings.Contains(edges.Body.String(), `"done":true`) {
		t.Fatalf("edge stream = %d body=%s", edges.Code, edges.Body.String())
	}
	snapshot := serveJSON(handler, http.MethodGet, "/v1/export/snapshot/stream?inline=true", "tenant-a", nil)
	if snapshot.Code != http.StatusOK || !strings.Contains(snapshot.Body.String(), `"stream":"snapshot"`) || !strings.Contains(snapshot.Body.String(), `"entity"`) || !strings.Contains(snapshot.Body.String(), `"edge"`) {
		t.Fatalf("snapshot stream = %d body=%s", snapshot.Code, snapshot.Body.String())
	}
}

func TestHTTPStreamEntitiesPinsCatalogAcrossManifestAdvance(t *testing.T) {
	ctx := context.Background()
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	entities := make([]graph.Entity, 0, scanStreamPageSize+1)
	for i := 0; i < scanStreamPageSize+1; i++ {
		entities = append(entities, graph.Entity{
			ID:     fmt.Sprintf("host:stream-%03d", i),
			Kind:   "host",
			Fields: graph.Fields{"hostname": fmt.Sprintf("stream-%03d", i)},
		})
	}
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: entities}, storage.CommitOptions{}); err != nil {
		t.Fatalf("seed commit: %v", err)
	}
	if _, err := store.RebuildIndexes(ctx, "tenant-a"); err != nil {
		t.Fatalf("rebuild indexes: %v", err)
	}
	handler := (&Server{Store: store, Mode: "all"}).Handler()
	req := httptest.NewRequest(http.MethodGet, "/v1/entities/stream?kind=host", nil)
	req.Header.Set("X-Tenant-ID", "tenant-a")
	rr := &commitOnStreamWriteRecorder{
		ResponseRecorder: httptest.NewRecorder(),
		commit: func() error {
			_, err := store.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{
				ID:     "host:stream-new",
				Kind:   "host",
				Fields: graph.Fields{"hostname": "stream-new"},
			}}}, storage.CommitOptions{})
			return err
		},
	}

	handler.ServeHTTP(rr, req)
	if rr.commitErr != nil {
		t.Fatalf("advance commit: %v", rr.commitErr)
	}
	if !rr.committed {
		t.Fatal("test did not advance manifest during stream")
	}
	body := rr.Body.String()
	if rr.Code != http.StatusOK ||
		strings.Contains(body, "cursor version") ||
		strings.Contains(body, `"code":"bad_request"`) ||
		!strings.Contains(body, `"done":true`) ||
		strings.Contains(body, "host:stream-new") {
		t.Fatalf("stream status=%d body=%s", rr.Code, body)
	}
}

type commitOnStreamWriteRecorder struct {
	*httptest.ResponseRecorder
	committed bool
	commit    func() error
	commitErr error
}

func (r *commitOnStreamWriteRecorder) Write(data []byte) (int, error) {
	if !r.committed && strings.Contains(string(data), `"resource":"entity"`) {
		r.committed = true
		r.commitErr = r.commit()
	}
	return r.ResponseRecorder.Write(data)
}

type commitOnSnapshotWriteRecorder struct {
	*httptest.ResponseRecorder
	committed bool
	commit    func() error
	commitErr error
}

func (r *commitOnSnapshotWriteRecorder) Write(data []byte) (int, error) {
	if !r.committed && strings.Contains(string(data), `"stream":"snapshot"`) {
		r.committed = true
		r.commitErr = r.commit()
	}
	return r.ResponseRecorder.Write(data)
}

func TestHTTPStreamSnapshotUsesShardedCatalogRefs(t *testing.T) {
	ctx := context.Background()
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	seedHTTPScanTenant(t, ctx, store)
	manifest, err := store.Compact(ctx, "tenant-a")
	if err != nil {
		t.Fatalf("compact: %v", err)
	}
	if _, err := store.RebuildIndexes(ctx, "tenant-a"); err != nil {
		t.Fatalf("rebuild indexes: %v", err)
	}
	if err := store.Objects.Delete(ctx, manifest.SnapshotKey); err != nil {
		t.Fatalf("delete snapshot object: %v", err)
	}
	handler := (&Server{Store: store, Mode: "all"}).Handler()

	snapshot := serveJSON(handler, http.MethodGet, "/v1/export/snapshot/stream", "tenant-a", nil)
	if snapshot.Code != http.StatusOK ||
		!strings.Contains(snapshot.Body.String(), `"stream":"snapshot"`) ||
		!strings.Contains(snapshot.Body.String(), `"mode":"refs"`) ||
		!strings.Contains(snapshot.Body.String(), `"sharded":true`) ||
		!strings.Contains(snapshot.Body.String(), `"entity_page"`) ||
		!strings.Contains(snapshot.Body.String(), `"edge_shard"`) {
		t.Fatalf("snapshot stream = %d body=%s", snapshot.Code, snapshot.Body.String())
	}
	inline := serveJSON(handler, http.MethodGet, "/v1/export/snapshot/stream?inline=true", "tenant-a", nil)
	if inline.Code != http.StatusOK ||
		!strings.Contains(inline.Body.String(), `"indexed_read":true`) ||
		!strings.Contains(inline.Body.String(), `"entity"`) ||
		!strings.Contains(inline.Body.String(), `"edge"`) {
		t.Fatalf("inline snapshot stream = %d body=%s", inline.Code, inline.Body.String())
	}
}

func TestHTTPWarmSnapshotStreamKeepsCompleteVersionDuringWrite(t *testing.T) {
	ctx := context.Background()
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertCITypes: []graph.CIType{{
			Name:   "host",
			Fields: map[string]graph.FieldSpec{"hostname": {Type: "string", Indexed: true}},
		}},
		UpsertRelationTypes: []graph.RelationType{{
			Name: "runs_on", FromKind: "service", ToKind: "host", Directed: true,
		}},
		UpsertEntities: []graph.Entity{
			{ID: "host:a", Kind: "host", Fields: graph.Fields{"hostname": "app-a"}},
			{ID: "service:api", Kind: "service", Fields: graph.Fields{"name": "api"}},
		},
		UpsertEdges: []graph.Edge{{
			ID: "edge:api-host", Type: "runs_on", From: "service:api", To: "host:a",
		}},
	}, storage.CommitOptions{}); err != nil {
		t.Fatalf("seed snapshot graph: %v", err)
	}
	cache := storage.NewReaderCache(store, time.Minute)
	loaded, manifest, err := cache.Load(ctx, "tenant-a")
	if err != nil {
		t.Fatalf("warm snapshot cache: %v", err)
	}
	if loaded.Version != 1 || manifest.Version != 1 {
		t.Fatalf("warm snapshot version = %d/%d, want 1/1", loaded.Version, manifest.Version)
	}
	expected := loaded.Snapshot()
	handler := (&Server{Store: store, Cache: cache, Mode: "all"}).Handler()
	recorder := &commitOnSnapshotWriteRecorder{
		ResponseRecorder: httptest.NewRecorder(),
		commit: func() error {
			_, err := store.Commit(ctx, "tenant-a", graph.Mutations{
				UpsertEntities: []graph.Entity{{ID: "host:new", Kind: "host", Fields: graph.Fields{"hostname": "app-new"}}},
				UpsertEdges:    []graph.Edge{{ID: "edge:new", Type: "runs_on", From: "service:api", To: "host:new"}},
			}, storage.CommitOptions{})
			return err
		},
	}
	req := httptest.NewRequest(http.MethodGet, "/v1/export/snapshot/stream?inline=true", nil)
	req.Header.Set("X-Tenant-ID", "tenant-a")
	handler.ServeHTTP(recorder, req)
	if recorder.commitErr != nil {
		t.Fatalf("advance during snapshot: %v", recorder.commitErr)
	}
	if !recorder.committed {
		t.Fatal("test did not advance manifest while snapshot was being encoded")
	}

	var headerVersion, doneVersion int64
	var ciTypes []graph.CIType
	var relationTypes []graph.RelationType
	var entities []graph.Entity
	var edges []graph.Edge
	decoder := json.NewDecoder(strings.NewReader(recorder.Body.String()))
	for {
		var item struct {
			Stream       string              `json:"stream"`
			Done         bool                `json:"done"`
			Version      int64               `json:"version"`
			CIType       *graph.CIType       `json:"ci_type"`
			RelationType *graph.RelationType `json:"relation_type"`
			Entity       *graph.Entity       `json:"entity"`
			Edge         *graph.Edge         `json:"edge"`
		}
		err := decoder.Decode(&item)
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("decode snapshot stream: %v body=%s", err, recorder.Body.String())
		}
		if item.Stream == "snapshot" {
			headerVersion = item.Version
		}
		if item.Done {
			doneVersion = item.Version
		}
		if item.CIType != nil {
			ciTypes = append(ciTypes, *item.CIType)
		}
		if item.RelationType != nil {
			relationTypes = append(relationTypes, *item.RelationType)
		}
		if item.Entity != nil {
			entities = append(entities, *item.Entity)
		}
		if item.Edge != nil {
			edges = append(edges, *item.Edge)
		}
	}
	if recorder.Code != http.StatusOK || headerVersion != 1 || doneVersion != 1 {
		t.Fatalf("snapshot response status/version = %d/%d/%d body=%s", recorder.Code, headerVersion, doneVersion, recorder.Body.String())
	}
	if !jsonEqual(ciTypes, expected.CITypes) {
		t.Fatalf("snapshot CI types = %#v, want selected-version schema %#v", ciTypes, expected.CITypes)
	}
	if !jsonEqual(relationTypes, expected.RelationTypes) {
		t.Fatalf("snapshot relation types = %#v, want selected-version schema %#v", relationTypes, expected.RelationTypes)
	}
	if !jsonEqual(entities, expected.Entities) || !jsonEqual(edges, expected.Edges) {
		t.Fatalf("snapshot graph entities/edges = %#v/%#v, want selected version %#v/%#v", entities, edges, expected.Entities, expected.Edges)
	}
	for _, entity := range entities {
		if entity.ID == "host:new" {
			t.Fatalf("snapshot included entity written after selected version: %#v", entity)
		}
	}
	if edges[0].To != "host:a" || len(edges[0].Sources) != 1 || edges[0].Sources[0].EdgeID != "edge:api-host" {
		t.Fatalf("snapshot edges = %#v, want v1 edge only", edges)
	}
}

func jsonEqual(left, right any) bool {
	leftJSON, leftErr := json.Marshal(left)
	rightJSON, rightErr := json.Marshal(right)
	return leftErr == nil && rightErr == nil && bytes.Equal(leftJSON, rightJSON)
}

func seedHTTPScanTenant(t *testing.T, ctx context.Context, store *storage.TenantStore) {
	t.Helper()
	_, err := store.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertRelationTypes: []graph.RelationType{{
			Name:     "runs_on",
			FromKind: "service",
			ToKind:   "host",
			Directed: true,
		}},
		UpsertEntities: []graph.Entity{
			{ID: "host:a", Kind: "host", Source: "aws", ExternalID: "i-a", Fields: graph.Fields{"hostname": "app-a"}},
			{ID: "host:b", Kind: "host", Source: "manual", ExternalID: "host-b", Fields: graph.Fields{"hostname": "app-b"}},
			{ID: "service:api", Kind: "service", Source: "agent", ExternalID: "svc-api", Fields: graph.Fields{"name": "api"}},
		},
		UpsertEdges: []graph.Edge{{
			ID:         "collector-edge-1",
			Type:       "runs_on",
			From:       "service:api",
			To:         "host:a",
			Source:     "agent",
			ExternalID: "edge-1",
		}},
	}, storage.CommitOptions{})
	if err != nil {
		t.Fatalf("seed commit: %v", err)
	}
}

type delayedSnapshotWriter struct {
	http.ResponseWriter
	delayed bool
}

func (w *delayedSnapshotWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }
func (w *delayedSnapshotWriter) Write(data []byte) (int, error) {
	if bytes.Contains(data, []byte(`"entity":`)) && !w.delayed {
		w.delayed = true
		time.Sleep(100 * time.Millisecond)
	}
	return w.ResponseWriter.Write(data)
}

func TestSnapshotStreamRenewsWriteDeadlineAfterProgress(t *testing.T) {
	g := graph.New()
	if err := g.ApplyCommit(graph.Commit{ID: "stream", Version: 1, Mutations: graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}}}}); err != nil {
		t.Fatal(err)
	}
	api := &Server{}
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		api.streamGraphSnapshot(&delayedSnapshotWriter{ResponseWriter: w}, r, "tenant-a", g, 1)
	}))
	server.Config.WriteTimeout = 40 * time.Millisecond
	server.Start()
	defer server.Close()
	response, err := server.Client().Get(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	data, err := io.ReadAll(response.Body)
	if err != nil || !bytes.Contains(data, []byte(`"done":true`)) {
		t.Fatalf("incomplete stream: %s err=%v", data, err)
	}
}

func TestIncrementalSnapshotJSONMatchesSnapshotContract(t *testing.T) {
	for _, populated := range []bool{false, true} {
		store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
		if populated {
			seedHTTPScanTenant(t, context.Background(), store)
		}
		g, manifest, err := store.Load(context.Background(), "tenant-a")
		if err != nil {
			t.Fatal(err)
		}
		response := httptest.NewRecorder()
		if err := writeGraphSnapshotJSON(response, context.Background(), "tenant-a", manifest.Version, g); err != nil {
			t.Fatal(err)
		}
		want, err := json.Marshal(map[string]any{"tenant_id": "tenant-a", "version": manifest.Version, "snapshot": g.Snapshot()})
		if err != nil {
			t.Fatal(err)
		}
		var actual, expected any
		if err := json.Unmarshal(response.Body.Bytes(), &actual); err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(want, &expected); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(actual, expected) {
			t.Fatalf("snapshot changed: got=%s want=%s", response.Body.Bytes(), want)
		}
	}
}
