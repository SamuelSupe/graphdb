package storage

import (
	"errors"
	"testing"
)

func TestHistoricalGCReclaimsIndexesReplacedWhileCandidateGCWasDisabled(t *testing.T) {
	ctx, store, objects, previous := indexCandidateFixture(t)
	const tenant = "tenant-a"
	config := DefaultTenantConfig()
	*config.Maintenance.CleanupIndexOrphans = false
	if _, err := store.PutTenantConfig(ctx, tenant, config); err != nil {
		t.Fatal(err)
	}
	current := indexCandidateHeartbeat(t, ctx, store, 2)
	replaced := indexCandidateReplacedKeys(t, store, previous, current)
	live := indexCandidatePublishedKeys(t, ctx, store, current)
	for _, key := range replaced {
		if _, err := objects.Get(ctx, key); err != nil {
			t.Fatalf("disabled publication removed %q: %v", key, err)
		}
	}
	if tenants := store.PendingIndexGCTenants(); len(tenants) != 0 {
		t.Fatalf("disabled publication queued candidates for %v", tenants)
	}

	if _, err := store.PutTenantConfig(ctx, tenant, DefaultTenantConfig()); err != nil {
		t.Fatal(err)
	}
	report, err := store.RunGC(ctx, tenant, GCOptions{CleanupIndexOrphans: true})
	if err != nil || !report.Checkpoint.Completed {
		t.Fatalf("historical scan did not complete: %+v, %v", report.Checkpoint, err)
	}
	for _, key := range replaced {
		if _, err := objects.Get(ctx, key); !errors.Is(err, ErrNotFound) {
			t.Errorf("historical scan did not reclaim %q: %v", key, err)
		}
	}
	for key := range live {
		if _, err := objects.Get(ctx, key); err != nil {
			t.Errorf("historical scan removed current object %q: %v", key, err)
		}
	}
}
