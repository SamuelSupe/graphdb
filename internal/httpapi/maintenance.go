package httpapi

import (
	"context"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/maintenance"
	"github.com/SamuelSupe/graphdb/v3/internal/storage"
)

type MaintenanceReport = maintenance.MaintenanceReport
type TenantMaintenanceReport = maintenance.TenantMaintenanceReport
type StorageLayoutFinding = maintenance.StorageLayoutFinding

func (s *Server) maintenanceRuntime() *maintenance.Runner {
	s.maintenanceOnce.Do(func() {
		s.maintenance = &maintenance.Runner{Store: s.Store, GC: s.MaintenanceGC, GCWorkers: s.GCWorkers,
			IngestReceiptGCEnabled: s.IngestReceiptGCEnabled,
			IngestReceiptMaxAge:    s.IngestReceiptMaxAge,
			Usage: func(ctx context.Context, tenant string) (storage.TenantUsageReport, error) {
				now := time.Now().UTC()
				if s.StorageBackend == "s3" {
					// The periodic caller can wait until expiry. Reserve early
					// refreshes of large inventories for interactive usage queries.
					return s.usageCache.getOrLoad(ctx, tenant, now, s.Store.TenantUsage)
				}
				return s.cachedTenantUsage(ctx, tenant, now)
			},
			Audit: func(event, tenant string, err error, fields map[string]any) {
				if err != nil {
					s.auditError(context.Background(), event, tenant, err, fields)
				} else {
					s.auditInfo(context.Background(), event, tenant, fields)
				}
			},
		}
		if ingest, ok := s.IngestService.(interface {
			CommitTailRecoveryReason(string) (storage.BackpressureReason, bool)
			WakeTenantAfterRecovery(context.Context, string) error
		}); ok {
			s.maintenance.Ingest = ingest
		}
	})
	return s.maintenance
}

func (s *Server) StartMaintenanceLoop(ctx context.Context, interval time.Duration) {
	s.prepareHandler()
	if s.writeAllowed() {
		s.maintenanceRuntime().Start(ctx, interval)
	}
}

func (s *Server) runMaintenanceOnce(ctx context.Context, now time.Time) MaintenanceReport {
	if !s.writeAllowed() {
		return MaintenanceReport{StartedAt: now, FinishedAt: time.Now().UTC()}
	}
	return s.maintenanceRuntime().Run(ctx, now)
}
