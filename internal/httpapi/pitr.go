package httpapi

import (
	"encoding/json"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/storage"
)

type branchTenantAtRequest struct {
	TargetTenantID string `json:"target_tenant_id"`
	Version        *int64 `json:"version,omitempty"`
	At             string `json:"at,omitempty"`
}

func (s *Server) listVersionHistory(w http.ResponseWriter, r *http.Request) {
	tenantID, ok := tenantFromRequest(w, r)
	if !ok {
		return
	}
	release, ok := s.enterRead(w, r, tenantID)
	if !ok {
		return
	}
	defer release()
	limit := 100
	if raw := strings.TrimSpace(r.URL.Query().Get("limit")); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 0 {
			writeError(w, http.StatusBadRequest, "limit must be a non-negative integer")
			return
		}
		limit = n
	}
	entries, err := s.Store.ListVersionHistory(r.Context(), tenantID, limit)
	if err != nil {
		writeStorageError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"tenant_id": tenantID,
		"history":   entries,
	})
}

func (s *Server) graphAt(w http.ResponseWriter, r *http.Request) {
	tenantID, ok := tenantFromRequest(w, r)
	if !ok {
		return
	}
	release, ok := s.enterRead(w, r, tenantID)
	if !ok {
		return
	}
	defer release()
	verStr := strings.TrimSpace(r.URL.Query().Get("version"))
	atStr := strings.TrimSpace(r.URL.Query().Get("at"))
	if verStr == "" && atStr == "" {
		writeError(w, http.StatusBadRequest, "either version or at query parameter is required")
		return
	}
	if verStr != "" && atStr != "" {
		writeError(w, http.StatusBadRequest, "specify only one of version or at")
		return
	}
	if verStr != "" {
		ver, err := strconv.ParseInt(verStr, 10, 64)
		if err != nil || ver < 0 {
			writeError(w, http.StatusBadRequest, "version must be a non-negative integer")
			return
		}
		g, manifest, err := s.Store.LoadAtVersion(r.Context(), tenantID, ver)
		if err != nil {
			writeStorageError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"tenant_id": tenantID,
			"version":   manifest.Version,
			"timestamp": manifest.UpdatedAt,
			"data_hash": manifest.DataHash,
			"snapshot":  g.Snapshot(),
		})
		return
	}
	targetTime, err := time.Parse(time.RFC3339Nano, atStr)
	if err != nil {
		writeError(w, http.StatusBadRequest, "at must be a valid RFC3339 timestamp")
		return
	}
	g, manifest, err := s.Store.LoadAtTime(r.Context(), tenantID, targetTime)
	if err != nil {
		writeStorageError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"tenant_id": tenantID,
		"version":   manifest.Version,
		"timestamp": manifest.UpdatedAt,
		"data_hash": manifest.DataHash,
		"snapshot":  g.Snapshot(),
	})
}

func (s *Server) branchTenantAt(w http.ResponseWriter, r *http.Request) {
	if !s.writeAllowed() {
		writeError(w, http.StatusMethodNotAllowed, "writes are disabled in reader mode")
		return
	}
	escaped := strings.TrimPrefix(r.URL.EscapedPath(), "/v1/tenants/")
	parts := strings.Split(escaped, "/")
	if len(parts) != 2 || parts[0] == "" {
		writeError(w, http.StatusBadRequest, "tenant id is required in path")
		return
	}
	srcTenantID, err := url.PathUnescape(parts[0])
	if err != nil || storage.ValidateTenantID(srcTenantID) != nil {
		writeError(w, http.StatusBadRequest, "invalid source tenant id")
		return
	}
	if !s.tenantScopeAllows(w, r, srcTenantID) {
		return
	}
	var req branchTenantAtRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&req); err != nil {
		writeErrorDetail(w, http.StatusBadRequest, ErrorCodeInvalidJSON, "invalid JSON request body", false, nil)
		return
	}
	if req.TargetTenantID == "" {
		writeError(w, http.StatusBadRequest, "target_tenant_id is required")
		return
	}
	if !s.tenantScopeAllows(w, r, req.TargetTenantID) {
		return
	}
	if (req.Version == nil && strings.TrimSpace(req.At) == "") || (req.Version != nil && strings.TrimSpace(req.At) != "") {
		writeError(w, http.StatusBadRequest, "specify exactly one of version or at")
		return
	}
	var targetVersion int64
	if req.Version != nil {
		targetVersion = *req.Version
	} else {
		targetTime, parseErr := time.Parse(time.RFC3339Nano, strings.TrimSpace(req.At))
		if parseErr != nil {
			writeError(w, http.StatusBadRequest, "at must be a valid RFC3339 timestamp")
			return
		}
		resolvedVer, resolveErr := s.Store.ResolveVersionAtTime(r.Context(), srcTenantID, targetTime)
		if resolveErr != nil {
			writeStorageError(w, resolveErr)
			return
		}
		targetVersion = resolvedVer
	}
	manifest, err := s.Store.CloneTenantAtVersion(r.Context(), srcTenantID, targetVersion, req.TargetTenantID)
	if err != nil {
		writeStorageError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{
		"source_tenant_id": srcTenantID,
		"source_version":   targetVersion,
		"target_tenant_id": req.TargetTenantID,
		"manifest":         manifest,
	})
}
