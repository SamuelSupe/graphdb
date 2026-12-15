package httpapi

import (
	"context"
	"sync"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/storage"
)

const (
	defaultTenantUsageCacheTTL = 60 * time.Second
	maxTenantUsageCacheEntries = 4096
)

type tenantUsageCache struct {
	mu           sync.Mutex
	ttl          time.Duration
	entries      map[string]tenantUsageCacheEntry
	loading      map[string]*tenantUsageLoad
	invalidation map[string]uint64
	globalEpoch  uint64
	refreshing   bool
}

type tenantUsageCacheEntry struct {
	report   storage.TenantUsageReport
	cachedAt time.Time
}

type tenantUsageLoad struct {
	done     chan struct{}
	report   storage.TenantUsageReport
	err      error
	canceled bool
	cached   bool
	cachedAt time.Time
}

func newTenantUsageCache(ttl time.Duration) *tenantUsageCache {
	return &tenantUsageCache{
		ttl:          ttl,
		entries:      map[string]tenantUsageCacheEntry{},
		loading:      map[string]*tenantUsageLoad{},
		invalidation: map[string]uint64{},
	}
}

func (c *tenantUsageCache) invalidate(tenantID string) {
	if c == nil {
		return
	}
	c.mu.Lock()
	delete(c.entries, tenantID)
	if c.invalidation == nil {
		c.invalidation = map[string]uint64{}
	}
	if _, exists := c.invalidation[tenantID]; !exists && len(c.invalidation) >= maxTenantUsageCacheEntries {
		clear(c.invalidation)
		c.globalEpoch++
	} else {
		c.invalidation[tenantID]++
	}
	c.mu.Unlock()
}

func (c *tenantUsageCache) expiredLargeSample(tenantID string, now time.Time) bool {
	if c == nil || c.ttl <= 0 {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	entry, ok := c.entries[tenantID]
	return ok && entry.report.ObjectCount >= largeTenantUsageObjects && now.Sub(entry.cachedAt) > c.ttl
}

func (c *tenantUsageCache) freshLocked(
	tenantID string,
	now time.Time,
) (storage.TenantUsageReport, bool) {
	entry, ok := c.entries[tenantID]
	if !ok || now.Sub(entry.cachedAt) > c.ttl {
		return storage.TenantUsageReport{}, false
	}
	report := cloneTenantUsageReport(entry.report)
	report.Cached = true
	report.CacheAgeMS = nonNegativeDuration(now.Sub(entry.cachedAt)).Milliseconds()
	return report, true
}

func (c *tenantUsageCache) getOrLoad(ctx context.Context, tenantID string, now time.Time, loader func(context.Context, string) (storage.TenantUsageReport, error)) (storage.TenantUsageReport, error) {
	return c.load(ctx, tenantID, now, loader, nil)
}

func (c *tenantUsageCache) load(
	ctx context.Context,
	tenantID string,
	now time.Time,
	loader func(context.Context, string) (storage.TenantUsageReport, error),
	refreshEntry *time.Time,
) (storage.TenantUsageReport, error) {
	if c == nil {
		return loader(ctx, tenantID)
	}
	for {
		c.mu.Lock()
		if refreshEntry != nil {
			// A mutation or a foreground refresh may have replaced this sample
			// between scheduling the worker and actually starting its scan.
			if entry, ok := c.entries[tenantID]; !ok || !entry.cachedAt.Equal(*refreshEntry) || c.loading[tenantID] != nil {
				c.mu.Unlock()
				return storage.TenantUsageReport{}, nil
			}
		} else if c.ttl >= 0 {
			if report, ok := c.freshLocked(tenantID, now); ok {
				c.mu.Unlock()
				return report, nil
			}
		}
		if active := c.loading[tenantID]; active != nil {
			c.mu.Unlock()
			select {
			case <-active.done:
				if active.canceled && ctx.Err() == nil {
					now = time.Now().UTC()
					continue
				}
				report := cloneTenantUsageReport(active.report)
				if active.cached {
					report.Cached = true
					report.CacheAgeMS = nonNegativeDuration(
						time.Since(active.cachedAt),
					).Milliseconds()
				}
				return report, active.err
			case <-ctx.Done():
				return storage.TenantUsageReport{}, ctx.Err()
			}
		}
		startGlobal := c.globalEpoch
		startTenant := c.invalidation[tenantID]
		active := &tenantUsageLoad{done: make(chan struct{})}
		c.loading[tenantID] = active
		c.mu.Unlock()

		var report storage.TenantUsageReport
		var err error
		func() {
			defer func() {
				if recovered := recover(); recovered != nil {
					active.canceled = true
					c.mu.Lock()
					delete(c.loading, tenantID)
					close(active.done)
					c.mu.Unlock()
					panic(recovered)
				}
			}()
			report, err = loader(ctx, tenantID)
			finished := time.Now().UTC()
			if finished.Before(now) {
				finished = now
			}
			active.report = cloneTenantUsageReport(report)
			active.err = err
			active.canceled = err != nil && ctx.Err() != nil
			active.cachedAt = finished

			c.mu.Lock()
			invalidated := c.globalEpoch != startGlobal || c.invalidation[tenantID] != startTenant
			active.cached = err == nil && c.ttl >= 0 && !invalidated
			if active.cached {
				c.putLocked(tenantID, report, finished)
			}
			delete(c.loading, tenantID)
			close(active.done)
			c.mu.Unlock()
		}()
		return report, err
	}
}

func (c *tenantUsageCache) stale(tenantID string, now time.Time, reason string) (storage.TenantUsageReport, bool) {
	if c == nil {
		return storage.TenantUsageReport{}, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	entry, ok := c.entries[tenantID]
	if !ok {
		return storage.TenantUsageReport{}, false
	}
	report := cloneTenantUsageReport(entry.report)
	report.Cached = true
	report.Stale = true
	report.CacheAgeMS = nonNegativeDuration(now.Sub(entry.cachedAt)).Milliseconds()
	report.StaleReason = reason
	return report, true
}

func (c *tenantUsageCache) putLocked(
	tenantID string,
	report storage.TenantUsageReport,
	now time.Time,
) {
	if _, exists := c.entries[tenantID]; !exists &&
		len(c.entries) >= maxTenantUsageCacheEntries {
		evicted := false
		if c.ttl >= 0 {
			for cachedTenantID, entry := range c.entries {
				if now.Sub(entry.cachedAt) > c.ttl {
					delete(c.entries, cachedTenantID)
					evicted = true
					break
				}
			}
		}
		if !evicted {
			oldestID := ""
			var oldestTime time.Time
			for cachedTenantID, entry := range c.entries {
				if oldestID == "" || entry.cachedAt.Before(oldestTime) {
					oldestID, oldestTime = cachedTenantID, entry.cachedAt
				}
			}
			if oldestID != "" {
				delete(c.entries, oldestID)
			}
		}
	}
	report.Cached = false
	report.Stale = false
	report.CacheAgeMS = 0
	report.StaleReason = ""
	c.entries[tenantID] = tenantUsageCacheEntry{report: cloneTenantUsageReport(report), cachedAt: now}
}

func nonNegativeDuration(value time.Duration) time.Duration {
	if value < 0 {
		return 0
	}
	return value
}

func cloneTenantUsageReport(report storage.TenantUsageReport) storage.TenantUsageReport {
	report.Categories = append([]storage.TenantUsageCategory(nil), report.Categories...)
	return report
}
