package httpapi

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
	"gitlab.jiagouyun.com/guance/graphdb/internal/storage"
)

func TestHTTPCITypesUsesBestEffortCacheAndHonorsMinVersion(t *testing.T) {
	ctx := context.Background()
	objects := storage.NewMemoryStore()
	writer := storage.NewTenantStore(objects, "test")
	if _, err := writer.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertCITypes: []graph.CIType{{Name: "host"}},
	}, storage.CommitOptions{}); err != nil {
		t.Fatalf("seed commit: %v", err)
	}
	reader := storage.NewTenantStore(objects, "test")
	handler := (&Server{Store: reader, Mode: "reader"}).Handler()

	assertCITypesResponse(t, serveJSON(handler, http.MethodGet, "/v1/ci-types?allow_stale=true", "tenant-a", nil), 1, "host")
	if _, err := writer.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertCITypes: []graph.CIType{{Name: "service"}},
	}, storage.CommitOptions{}); err != nil {
		t.Fatalf("schema commit: %v", err)
	}
	assertCITypesResponse(t, serveJSON(handler, http.MethodGet, "/v1/ci-types?allow_stale=true", "tenant-a", nil), 1, "host")
	assertCITypesResponse(t, serveJSON(handler, http.MethodGet, "/v1/ci-types?allow_stale=true&min_version=2", "tenant-a", nil), 2, "host", "service")
	assertCITypesResponse(t, serveJSON(handler, http.MethodGet, "/v1/entity-types", "tenant-a", nil), 2, "host", "service")
}

func TestHTTPCITypesFreshReadBypassesVersionZeroCache(t *testing.T) {
	for _, route := range []string{"/v1/ci-types", "/v1/entity-types"} {
		for _, test := range []struct {
			name   string
			query  string
			header string
		}{
			{name: "default"},
			{name: "query", query: "?allow_stale=false"},
			{name: "zero_minimum", query: "?allow_stale=false&min_version=0"},
			{name: "positive_minimum", query: "?allow_stale=false&min_version=1"},
			{name: "minimum_overrides_stale", query: "?allow_stale=true&min_version=1"},
			{name: "header", header: "false"},
			{name: "header_overrides_query", query: "?allow_stale=true", header: "false"},
		} {
			t.Run(route+"/"+test.name, func(t *testing.T) {
				store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
				// Match the production trace: the catalog is cached, but the full
				// writer graph is absent and there is no compacted snapshot.
				store.MaxWriteCacheBytes = 0
				handler := (&Server{Store: store, Mode: "all"}).Handler()
				assertCITypesResponse(t, serveJSON(handler, http.MethodGet, route, "tenant-a", nil), 0)
				if _, err := store.Commit(context.Background(), "tenant-a", graph.Mutations{
					UpsertCITypes: []graph.CIType{{Name: "host"}},
				}, storage.CommitOptions{}); err != nil {
					t.Fatalf("seed schema: %v", err)
				}

				recorder := installSpanRecorder(t)
				request := httptest.NewRequest(http.MethodGet, route+test.query, nil)
				request.Header.Set("X-Tenant-ID", "tenant-a")
				if test.header != "" {
					request.Header.Set(headerReadAllowStale, test.header)
				}
				response := httptest.NewRecorder()
				handler.ServeHTTP(response, request)
				assertCITypesResponse(t, response, 1, "host")
				load := requireRecordedSpan(t, recorder.Ended(), "graphdb.storage.load_ci_type_catalog")
				assertSpanAttribute(t, load, "graphdb.ci_type_catalog.stale_cache_allowed", false)

				var catalog struct {
					Version int64 `json:"version"`
				}
				if err := json.Unmarshal(response.Body.Bytes(), &catalog); err != nil {
					t.Fatal(err)
				}
				commit := CommitRequest{ExpectedVersion: &catalog.Version, Mutations: graph.Mutations{
					UpsertCITypes: []graph.CIType{{Name: "service"}},
				}}
				response = serveJSON(handler, http.MethodPost, "/v1/commits", "tenant-a", commit)
				if response.Code != http.StatusOK {
					t.Fatalf("commit after fresh read: status=%d body=%s", response.Code, response.Body.String())
				}
				// Fresh reads must not disable optimistic concurrency protection.
				response = serveJSON(handler, http.MethodPost, "/v1/commits", "tenant-a", commit)
				if response.Code != http.StatusConflict {
					t.Fatalf("stale commit: status=%d body=%s", response.Code, response.Body.String())
				}
			})
		}
	}
}

func assertCITypesResponse(t *testing.T, response *httptest.ResponseRecorder, version int64, names ...string) {
	t.Helper()
	if response.Code != http.StatusOK {
		t.Fatalf("status = %d body=%s", response.Code, response.Body.String())
	}
	var payload struct {
		Version     int64          `json:"version"`
		CITypes     []graph.CIType `json:"ci_types"`
		EntityTypes []graph.CIType `json:"entity_types"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &payload); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	items := payload.CITypes
	if items == nil {
		items = payload.EntityTypes
	}
	if payload.Version != version || len(items) != len(names) {
		t.Fatalf("response version=%d items=%#v, want version=%d names=%#v", payload.Version, items, version, names)
	}
	for index, name := range names {
		if items[index].Name != name {
			t.Fatalf("item %d = %q, want %q", index, items[index].Name, name)
		}
	}
}
