package httpapi

import (
	"context"
	"net/http"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/storage"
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
		if report, ok := s.usageCache.stale(tenantID, now, err.Error()); ok {
			writeJSON(w, http.StatusOK, report)
			return
		}
		writeStorageError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, report)
}

func (s *Server) cachedTenantUsage(
	ctx context.Context,
	tenantID string,
	now time.Time,
) (storage.TenantUsageReport, error) {
	c := s.usageCache
	report, err := c.getOrLoad(ctx, tenantID, now, s.Store.TenantUsage)
	if err == nil && report.Cached && report.ObjectCount >= 1000 && c.ttl > 0 && report.CacheAgeMS >= (c.ttl-c.ttl/4).Milliseconds() {
		s.refreshTenantUsage(tenantID, now)
	}
	return report, err
}

// Refresh at most one large tenant at a time, while the previous sample
// is still valid. Expired foreground reads join the same bounded scan.
func (s *Server) refreshTenantUsage(tenantID string, now time.Time) {
	c := s.usageCache
	c.mu.Lock()
	entry, ok := c.entries[tenantID]
	if !ok || c.refreshing || c.loading[tenantID] != nil || now.Sub(entry.cachedAt) < c.ttl-c.ttl/4 {
		c.mu.Unlock()
		return
	}
	c.refreshing = true
	c.mu.Unlock()
	finish := func() { c.mu.Lock(); c.refreshing = false; c.mu.Unlock() }
	if !s.Store.StartBackground(context.Background(), func(ctx context.Context) {
		defer finish()
		scan, cancel := context.WithTimeout(ctx, time.Minute)
		defer cancel()
		_, _ = c.load(scan, tenantID, time.Now().UTC(), s.Store.TenantUsage, &entry.cachedAt)
	}) {
		finish()
	}
}
