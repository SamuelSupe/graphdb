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

	assertCITypesResponse(t, serveJSON(handler, http.MethodGet, "/v1/ci-types", "tenant-a", nil), 1, "host")
	if _, err := writer.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertCITypes: []graph.CIType{{Name: "service"}},
	}, storage.CommitOptions{}); err != nil {
		t.Fatalf("schema commit: %v", err)
	}
	assertCITypesResponse(t, serveJSON(handler, http.MethodGet, "/v1/ci-types", "tenant-a", nil), 1, "host")
	assertCITypesResponse(t, serveJSON(handler, http.MethodGet, "/v1/ci-types?min_version=2", "tenant-a", nil), 2, "host", "service")
	assertCITypesResponse(t, serveJSON(handler, http.MethodGet, "/v1/entity-types", "tenant-a", nil), 2, "host", "service")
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
