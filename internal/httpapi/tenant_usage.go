package httpapi

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/storage"
)

const largeTenantUsageObjects = 1000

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
	ctx := r.Context()
	// A full object listing may take longer than the client deadline. Only
	// bound foreground refreshes when a previous large sample is available.
	if s.usageCache.expiredLargeSample(tenantID, now) {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, time.Minute)
		defer cancel()
	}
	report, err := s.cachedTenantUsage(ctx, tenantID, now)
	if err != nil {
		now = time.Now().UTC()
		if report, ok := s.usageCache.stale(tenantID, now, sanitizeStaleUsageError(err)); ok {
			if errors.Is(ctx.Err(), context.DeadlineExceeded) && r.Context().Err() == nil {
				s.refreshTenantUsage(tenantID, now)
			}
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
	if err == nil && report.Cached && report.ObjectCount >= largeTenantUsageObjects && c.ttl > 0 && report.CacheAgeMS >= (c.ttl/2).Milliseconds() {
		s.refreshTenantUsage(tenantID, now)
	}
	return report, err
}

func sanitizeStaleUsageError(err error) string {
	response := errorResponseFor(http.StatusInternalServerError, err, "", nil)
	if response.Code == ErrorCodeInternal {
		return "internal storage error"
	}
	return response.Message
}

// Refresh at most one large tenant at a time. Start early enough for a
// 30-second poller to refresh a one-minute cache before expiration.
func (s *Server) refreshTenantUsage(tenantID string, now time.Time) {
	c := s.usageCache
	c.mu.Lock()
	entry, ok := c.entries[tenantID]
	if !ok || c.refreshing || c.loading[tenantID] != nil || now.Sub(entry.cachedAt) < c.ttl/2 {
		c.mu.Unlock()
		return
	}
	c.refreshing = true
	c.mu.Unlock()
	finish := func() { c.mu.Lock(); c.refreshing = false; c.mu.Unlock() }
	if !s.Store.StartBackground(context.Background(), func(ctx context.Context) {
		defer finish()
		scan, cancel := context.WithTimeout(ctx, 3*time.Minute)
		defer cancel()
		_, _ = c.load(scan, tenantID, time.Now().UTC(), s.Store.TenantUsage, &entry.cachedAt)
	}) {
		finish()
	}
}
