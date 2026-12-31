package maintenance

import (
	"context"
	"time"

	"github.com/SamuelSupe/graphdb/v2/internal/storage"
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
	if disk, err := s.Store.DiskSpace(ctx); err == nil {
		s.updateGCPressure(disk)
	} else if ctx.Err() == nil {
		// Keep the last known pressure state, rather than postponing GC on a
		// transient statfs failure. No deletion or retention rule changes here.
		s.auditError("maintenance_gc_schedule_failed", "", err, map[string]any{"phase": "disk_space"})
	}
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

func (s *Runner) updateGCPressure(disk storage.DiskSpaceStatus) {
	gc := s.gcConfig()
	state := &s.maintenance
	state.mu.Lock()
	previous := state.gcInodePressure
	pressure := false
	if gc.InodePressureInterval > 0 && disk.InodesKnown && disk.MinimumFreeInodes > 0 {
		// Enter before admission starts rejecting writes; leave with
		// InodePressureMultiplier headroom to avoid oscillation.
		margin := max(int64(1), (disk.TotalInodes*gc.InodePressureMarginPercent)/100)
		if previous {
			margin *= gc.InodePressureMultiplier
		}
		pressure = disk.AvailableInodes < disk.MinimumFreeInodes+margin
	}
	state.gcInodePressure = pressure
	if previous != pressure {
		for tenant, work := range state.gcWork {
			if work.periodic && !work.running && !work.dispatched && work.interval > 0 {
				if last, ok := state.lastGC[tenant]; ok {
					state.queuePeriodicGC(tenant, last.Add(state.gcInterval(work.interval, gc.InodePressureInterval)))
				}
			}
		}
	}
	state.mu.Unlock()
	if previous != pressure {
		s.auditInfo("maintenance_gc_pressure_changed", "", map[string]any{
			"inode_pressure": pressure, "available_inodes": disk.AvailableInodes,
			"minimum_free_inodes":       disk.MinimumFreeInodes,
			"pressure_interval_seconds": gc.InodePressureInterval.Seconds(),
		})
	}
}
