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

func TestBranchAtRequiresUnusedTenantAndCompleteRequest(t *testing.T) {
	ctx := t.Context()
	objects := storage.NewMemoryStore()
	store := storage.NewTenantStore(objects, "graphdb")
	handler := (&Server{Store: store, Mode: "all"}).Handler()
	seed, err := store.Commit(ctx, "source", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:1", Kind: "host"}},
	}, storage.CommitOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreateTenant(ctx, "reserved", storage.TenantCreateOptions{Name: "existing"}); err != nil {
		t.Fatal(err)
	}

	const path = "/v1/tenants/source/branch-at"
	t.Run("existing tenant at version zero", func(t *testing.T) {
		resp := serveJSON(handler, http.MethodPost, path, "", map[string]any{
			"target_tenant_id": "reserved", "at": seed.UpdatedAt,
		})
		if resp.Code != http.StatusConflict {
			t.Errorf("branch into reserved tenant = %d, want 409", resp.Code)
		}
		info, err := store.GetTenantInfo(ctx, "reserved")
		if err != nil || info.Name != "existing" || info.ManifestVersion != 0 {
			t.Fatalf("reserved tenant changed: %+v, err=%v", info, err)
		}
	})
	t.Run("empty branch persists", func(t *testing.T) {
		body := map[string]any{"target_tenant_id": "empty", "version": 0}
		if resp := serveJSON(handler, http.MethodPost, path, "", body); resp.Code != http.StatusCreated {
			t.Fatalf("branch at version zero: %d %s", resp.Code, resp.Body)
		}
		cold := storage.NewTenantStore(objects, "graphdb")
		info, err := cold.GetTenantInfo(ctx, "empty")
		if err != nil || !info.Exists || info.Status != storage.TenantStatusActive || info.ManifestVersion != 0 {
			t.Errorf("empty branch is not an initialized tenant: %+v, err=%v", info, err)
		}
		if resp := serveJSON(handler, http.MethodPost, path, "", body); resp.Code != http.StatusConflict {
			t.Fatalf("duplicate empty branch = %d, want 409", resp.Code)
		}
	})
	t.Run("unknown source", func(t *testing.T) {
		resp := serveJSON(handler, http.MethodPost, "/v1/tenants/missing/branch-at", "", map[string]any{"target_tenant_id": "from-missing", "version": 0})
		if resp.Code != http.StatusNotFound {
			t.Fatalf("branch from missing source = %d, want 404", resp.Code)
		}
	})
	t.Run("trailing document", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, path, bytes.NewBufferString(`{"target_tenant_id":"invalid","version":1} {}`))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Errorf("invalid branch request = %d, want 400", rec.Code)
		}
		if resp := serveJSON(handler, http.MethodGet, "/v1/tenants/invalid", "", nil); resp.Code != http.StatusNotFound {
			t.Fatalf("invalid request created a tenant: %d", resp.Code)
		}
	})
}
