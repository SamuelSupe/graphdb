package httpapi

import (
	"context"
	"net/http"
	"time"

	"github.com/SamuelSupe/graphdb/v2/internal/storage"
)

func (s *Server) tenantUsage(w http.ResponseWriter, r *http.Request) {
	tenantID, ok := tenantFromRequest(w, r)
	if !ok {
		return
	}
	release, ok := s.enterRead(w, r, tenantID)
	if !ok {
		return
	}
	defer release()
	now := time.Now().UTC()
	report, err := s.cachedTenantUsage(r.Context(), tenantID, now)
	if err != nil {
		if report, ok := s.usageCache.stale(tenantID, now, sanitizeStaleUsageError(err)); ok {
			writeJSON(w, http.StatusOK, report)
			return
		}
		writeStorageError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, report)
}

func sanitizeStaleUsageError(err error) string {
	response := errorResponseFor(http.StatusInternalServerError, err, "", nil)
	if response.Code == ErrorCodeInternal {
		return "internal storage error"
	}
	return response.Message
}

func (s *Server) cachedTenantUsage(
	ctx context.Context,
	tenantID string,
	now time.Time,
) (storage.TenantUsageReport, error) {
	return s.usageCache.getOrLoad(ctx, tenantID, now, s.Store.TenantUsage)
}
