package maintenance

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/storage"
)

type panicOnceObjectStore struct {
	storage.ObjectStore
	armed atomic.Bool
}

func (s *panicOnceObjectStore) List(ctx context.Context, prefix string) ([]storage.ObjectInfo, error) {
	if s.armed.Swap(false) {
		panic("injected maintenance GC object-store panic")
	}
	return s.ObjectStore.List(ctx, prefix)
}

// TestProp_Round4_MaintenanceWorkerRecoversFromPanicWithoutWedging verifies that
// a panic inside a tenant's GC run is caught, audited, and releases the tenant's
// running/dispatched reservation so subsequent runs succeed cleanly.
func TestProp_Round4_MaintenanceWorkerRecoversFromPanicWithoutWedging(t *testing.T) {
	ctx := context.Background()
	mem := storage.NewMemoryStore()
	wrapper := &panicOnceObjectStore{ObjectStore: mem}
	store := storage.NewTenantStore(wrapper, "test")
	defer store.StopBackground()

	if _, err := store.CreateTenant(ctx, "tenant-a", storage.TenantCreateOptions{}); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	var auditedPanic atomic.Bool
	runner := &Runner{
		Store: store,
		Audit: func(event, tenant string, err error, fields map[string]any) {
			if strings.Contains(event, "panic") && tenant == "tenant-a" && err != nil {
				auditedPanic.Store(true)
			}
		},
	}

	gcInterval := int64(1)
	cfg := storage.TenantMaintenanceConfig{GCIntervalSeconds: &gcInterval}
	wrapper.armed.Store(true)

	var report MaintenanceReport
	var tenantReport TenantMaintenanceReport
	runner.maybeRunGC(ctx, "tenant-a", time.Now().UTC(), cfg, false, &report, &tenantReport)

	if !auditedPanic.Load() {
		t.Fatal("expected maintenance_gc_panic audit event after injected panic")
	}

	// Verify running flag was cleanly cleared (not wedged!) so next claim succeeds after retry window.
	runner.maintenance.mu.Lock()
	work := runner.maintenance.gcWork["tenant-a"]
	running := work != nil && work.running
	if work != nil {
		work.retryAt = time.Time{}
	}
	runner.maintenance.mu.Unlock()
	if running {
		t.Fatal("tenant-a GC work remained stuck in running=true after panic!")
	}

	var report2 MaintenanceReport
	var tenantReport2 TenantMaintenanceReport
	runner.maybeRunGC(ctx, "tenant-a", time.Now().UTC().Add(time.Minute), cfg, false, &report2, &tenantReport2)
	if len(report2.Errors) != 0 {
		t.Fatalf("subsequent GC run after panic recovery failed: %+v", report2.Errors)
	}
}
