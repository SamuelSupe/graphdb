package maintenance

import (
	"context"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/storage"
)

// Discovery only reads the tenant registry, manifests and configuration. It must not run
// usage scans, compaction or index builds: one slow tenant used to delay all
// newly due GC work, even though continuation workers were already independent.
func (s *Runner) runGCDiscovery(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for ctx.Err() == nil {
		s.discoverGC(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (s *Runner) discoverGC(ctx context.Context) {
	tenants, err := s.Store.ListManagedTenants(ctx)
	if err != nil {
		if ctx.Err() == nil {
			s.auditError("maintenance_gc_schedule_failed", "", err, map[string]any{"phase": "list_tenants"})
		}
		return
	}
	for _, tenant := range tenants {
		if ctx.Err() != nil {
			return
		}
		if heldByOther, leaseErr := s.Store.TenantWriterLeaseHeldByOther(ctx, tenant); leaseErr == nil && heldByOther {
			s.forgetGC(tenant)
			continue
		}
		manifest, err := s.Store.CurrentManifest(ctx, tenant)
		if err == nil && uninitializedManifest(manifest) {
			s.forgetGC(tenant)
			continue
		}
		if err != nil {
			if gcTenantGone(err) {
				s.forgetGC(tenant)
			} else if ctx.Err() == nil {
				s.auditError("maintenance_gc_schedule_failed", tenant, err, map[string]any{"phase": "manifest"})
			}
			continue
		}
		config, _, err := s.Store.GetTenantConfig(ctx, tenant)
		if err != nil {
			if gcTenantGone(err) {
				s.forgetGC(tenant)
			} else if ctx.Err() == nil {
				s.auditError("maintenance_gc_schedule_failed", tenant, err, map[string]any{"phase": "tenant_config"})
			}
			continue
		}
		config = storage.TenantConfigWithDefaults(config)
		report, tenantReport := MaintenanceReport{}, TenantMaintenanceReport{TenantID: tenant}
		s.scheduleGC(ctx, tenant, time.Now().UTC(), config.Maintenance, &report, &tenantReport)
	}
}

func (s *state) gcInterval(configured time.Duration, pressureInterval time.Duration) time.Duration {
	if s.gcInodePressure && pressureInterval > 0 {
		return min(configured, pressureInterval)
	}
	return configured
}
