package httpapi

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"github.com/SamuelSupe/graphdb/v3/internal/storage"
)

func TestArch_P2_3_HTTPOpsDRProbeCostAndPrometheusMetrics(t *testing.T) {
	ctx := context.Background()
	metered := storage.NewMeteredObjectStore(storage.NewMemoryStore(), nil, nil)
	store := storage.NewTenantStore(metered, "graphdb")
	srv := &Server{Store: store, Mode: "all"}
	handler := srv.Handler()

	if _, err := store.Commit(ctx, "t-ops-1", graph.Mutations{
		UpsertCITypes:  []graph.CIType{{Name: "host"}},
		UpsertEntities: []graph.Entity{{ID: "host:1", Kind: "host"}},
	}, storage.CommitOptions{}); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	// 1. GET /v1/ops/dr/probe
	req1 := httptest.NewRequest(http.MethodGet, "/v1/ops/dr/probe", nil)
	rec1 := httptest.NewRecorder()
	handler.ServeHTTP(rec1, req1)
	if rec1.Code != http.StatusOK {
		t.Fatalf("GET /v1/ops/dr/probe status=%d body=%s", rec1.Code, rec1.Body.String())
	}
	var drRep storage.ShadowDRProbeReport
	if err := json.Unmarshal(rec1.Body.Bytes(), &drRep); err != nil || !drRep.Healthy || drRep.TotalTenants != 1 {
		t.Fatalf("unexpected DR probe response: %+v err=%v", drRep, err)
	}

	// 2. GET /v1/ops/cost
	req2 := httptest.NewRequest(http.MethodGet, "/v1/ops/cost", nil)
	rec2 := httptest.NewRecorder()
	handler.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusOK {
		t.Fatalf("GET /v1/ops/cost status=%d body=%s", rec2.Code, rec2.Body.String())
	}
	var costRep storage.CostAndLeaseReport
	if err := json.Unmarshal(rec2.Body.Bytes(), &costRep); err != nil || costRep.Totals.TotalAPIOps == 0 || costRep.Totals.BytesWritten == 0 {
		t.Fatalf("unexpected cost response: %+v err=%v", costRep, err)
	}

	// 3. GET /metrics must include both DR probe gauges and S3 cost/lease counters!
	req3 := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rec3 := httptest.NewRecorder()
	handler.ServeHTTP(rec3, req3)
	if rec3.Code != http.StatusOK {
		t.Fatalf("GET /metrics status=%d", rec3.Code)
	}
	body := rec3.Body.String()
	for _, metric := range []string{
		"graphdb_dr_probe_healthy 1",
		"graphdb_dr_probe_intact_ratio 1",
		"graphdb_s3_cost_api_ops_total",
		"graphdb_s3_cost_bytes_written_total",
		"graphdb_writer_lease_handovers_total",
		"graphdb_writer_lease_conflicts_total",
		"graphdb_out_of_core_commits_total",
	} {
		if !strings.Contains(body, metric) {
			t.Fatalf("/metrics missing expected line %q", metric)
		}
	}
}
