package httpapi

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"

	"gitlab.jiagouyun.com/guance/graphdb/internal/query"
	"gitlab.jiagouyun.com/guance/graphdb/internal/storage"
)

func TestHTTPDistinctNeighborsPersistedLazyRead(t *testing.T) {
	handler := lazyReadHandler(t) // Rejects snapshot/commit reads: persisted indexes must suffice.
	request := query.Request{Op: "neighbors_page", ID: "service:api", Direction: "out", RelationType: "runs_on", Limit: 1}
	rr := serveJSON(handler, "POST", "/v1/query", "tenant-a", request)
	if rr.Code != http.StatusOK {
		t.Fatalf("query: %d %s", rr.Code, rr.Body.String())
	}
	var response query.Response
	if err := json.Unmarshal(rr.Body.Bytes(), &response); err != nil {
		t.Fatal(err)
	}
	if response.Aggregates["total_count"] != float64(1) || response.Aggregates["complete"] != true || len(response.Results) != 1 || response.Results[0].Entity.ID != "host:app-01" {
		t.Fatalf("response: %#v", response)
	}
	request.Op = "neighbors_count"
	request.ID = ""
	request.Limit = 0
	request.Where = []query.Filter{{Field: "id", Op: "in", Value: []string{"service:api", "missing", "service:api"}}}
	rr = serveJSON(handler, "POST", "/v1/query", "tenant-a", request)
	if rr.Code != http.StatusOK {
		t.Fatalf("count: %d %s", rr.Code, rr.Body.String())
	}
	response = query.Response{}
	if err := json.Unmarshal(rr.Body.Bytes(), &response); err != nil {
		t.Fatal(err)
	}
	if len(response.Groups) != 2 || response.Groups[0].Aggregates["count"] != float64(1) || response.Groups[1].Aggregates["count"] != float64(0) {
		t.Fatalf("groups: %#v", response.Groups)
	}
}

func TestHTTPDistinctNeighborsEmptyTenant(t *testing.T) {
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	if _, err := store.CreateTenant(context.Background(), "tenant-empty", storage.TenantCreateOptions{}); err != nil {
		t.Fatal(err)
	}
	handler := (&Server{Store: store}).Handler()
	for _, tenant := range []string{"tenant-empty", "tenant-unseen"} {
		page := query.Request{Op: "neighbors_page", ID: "service:api", Direction: "out", Limit: 20}
		rr := serveJSON(handler, "POST", "/v1/query", tenant, page)
		if rr.Code != http.StatusOK {
			t.Fatalf("%s page: %d %s", tenant, rr.Code, rr.Body.String())
		}
		var response query.Response
		if err := json.Unmarshal(rr.Body.Bytes(), &response); err != nil {
			t.Fatal(err)
		}
		if response.Aggregates["parent_exists"] != false || response.Aggregates["total_count"] != float64(0) {
			t.Fatalf("empty response: %#v", response)
		}
		count := query.Request{Op: "neighbors_count", Direction: "out", Where: []query.Filter{{Field: "id", Op: "in", Value: []string{"service:api"}}}}
		rr = serveJSON(handler, "POST", "/v1/query", tenant, count)
		if rr.Code != http.StatusOK {
			t.Fatalf("%s count: %d %s", tenant, rr.Code, rr.Body.String())
		}
		response = query.Response{}
		if err := json.Unmarshal(rr.Body.Bytes(), &response); err != nil {
			t.Fatal(err)
		}
		if len(response.Groups) != 1 || response.Groups[0].Aggregates["count"] != float64(0) {
			t.Fatalf("empty count: %#v", response)
		}
	}
}
