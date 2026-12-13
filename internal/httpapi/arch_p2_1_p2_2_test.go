package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"github.com/SamuelSupe/graphdb/v3/internal/storage"
)

func TestArch_P2_2_HTTPPITRHistoryGraphAtAndBranchClone(t *testing.T) {
	ctx := context.Background()
	store := storage.NewTenantStore(storage.NewMemoryStore(), "graphdb")
	srv := &Server{Store: store, Mode: "all"}
	handler := srv.Handler()

	t0 := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
	if _, err := store.Commit(storage.WithMutationTime(ctx, t0), "t-http-pitr", graph.Mutations{
		UpsertCITypes:  []graph.CIType{{Name: "host"}},
		UpsertEntities: []graph.Entity{{ID: "host:1", Kind: "host"}},
	}, storage.CommitOptions{}); err != nil {
		t.Fatalf("commit v1: %v", err)
	}
	if _, err := store.Commit(storage.WithMutationTime(ctx, t0.Add(5*time.Minute)), "t-http-pitr", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:2", Kind: "host"}},
	}, storage.CommitOptions{}); err != nil {
		t.Fatalf("commit v2: %v", err)
	}

	// 1. GET /v1/history
	req := httptest.NewRequest(http.MethodGet, "/v1/history?limit=10", nil)
	req.Header.Set("X-Tenant-ID", "t-http-pitr")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /v1/history status=%d body=%s", rec.Code, rec.Body.String())
	}
	var histResp struct {
		TenantID string                        `json:"tenant_id"`
		History  []storage.VersionHistoryEntry `json:"history"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &histResp); err != nil || len(histResp.History) != 2 || histResp.History[0].Version != 2 {
		t.Fatalf("history body=%s err=%v", rec.Body.String(), err)
	}

	// 2. GET /v1/graph/at?version=1
	req2 := httptest.NewRequest(http.MethodGet, "/v1/graph/at?version=1", nil)
	req2.Header.Set("X-Tenant-ID", "t-http-pitr")
	rec2 := httptest.NewRecorder()
	handler.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusOK {
		t.Fatalf("GET /v1/graph/at?version=1 status=%d body=%s", rec2.Code, rec2.Body.String())
	}
	var atResp struct {
		Version  int64          `json:"version"`
		Snapshot graph.Snapshot `json:"snapshot"`
	}
	if err := json.Unmarshal(rec2.Body.Bytes(), &atResp); err != nil || atResp.Version != 1 || len(atResp.Snapshot.Entities) != 1 {
		t.Fatalf("graph/at?version=1 = %+v err=%v", atResp, err)
	}

	// 3. GET /v1/graph/at?at=... (resolves to v1)
	req3 := httptest.NewRequest(http.MethodGet, "/v1/graph/at?at="+t0.Add(2*time.Minute).Format(time.RFC3339), nil)
	req3.Header.Set("X-Tenant-ID", "t-http-pitr")
	rec3 := httptest.NewRecorder()
	handler.ServeHTTP(rec3, req3)
	if rec3.Code != http.StatusOK {
		t.Fatalf("GET /v1/graph/at?at status=%d body=%s", rec3.Code, rec3.Body.String())
	}
	atResp = struct {
		Version  int64          `json:"version"`
		Snapshot graph.Snapshot `json:"snapshot"`
	}{}
	if err := json.Unmarshal(rec3.Body.Bytes(), &atResp); err != nil || atResp.Version != 1 || len(atResp.Snapshot.Entities) != 1 {
		t.Fatalf("graph/at?at = %+v err=%v", atResp, err)
	}

	// 4. POST /v1/tenants/t-http-pitr/branch-at
	body := bytes.NewBufferString(`{"target_tenant_id":"t-http-branch","version":1}`)
	req4 := httptest.NewRequest(http.MethodPost, "/v1/tenants/t-http-pitr/branch-at", body)
	req4.Header.Set("Content-Type", "application/json")
	rec4 := httptest.NewRecorder()
	handler.ServeHTTP(rec4, req4)
	if rec4.Code != http.StatusCreated {
		t.Fatalf("POST branch-at status=%d body=%s", rec4.Code, rec4.Body.String())
	}
	gBranch, _, err := store.Load(ctx, "t-http-branch")
	if err != nil || gBranch.Entities.Len() != 1 {
		t.Fatalf("branched tenant entities=%d err=%v, want 1", gBranch.Entities.Len(), err)
	}
}
