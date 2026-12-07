package storage

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strconv"
	"sync/atomic"
	"testing"
	"time"
)

func candidatePolicyCatalog(s *TenantStore, tenant string, keys int) IndexCatalog {
	objects := make([]IndexObject, keys)
	for i := range objects {
		objects[i].Key = s.parquetEntityPageVersionKey(tenant, 1, strconv.Itoa(i))
	}
	return IndexCatalog{Version: 1, EntityPages: []EntityPageSpec{{Shard: "page", Objects: objects}}}
}

func TestIndexCandidateGCDisabledTenantsLeaveProcessCapacityForEnabledTenant(t *testing.T) {
	ctx := context.Background()
	files, err := OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	store := NewTenantStore(files, "test")
	defer store.ShutdownTasks(ctx)
	// Each of these publications replaces a full tenant quota. Together they
	// would exhaust every slot and cause the final enabled publisher to drop.
	for i := range maxIndexGCCandidates / maxIndexGCCandidatesPerTenant {
		tenant := fmt.Sprintf("disabled-%d", i)
		config := DefaultTenantConfig()
		if i%2 == 0 {
			*config.Maintenance.GCIntervalSeconds = 0
		} else {
			*config.Maintenance.CleanupIndexOrphans = false
		}
		if _, err := store.PutTenantConfig(ctx, tenant, config); err != nil {
			t.Fatal(err)
		}
		store.enqueueObsoleteIndexObjects(ctx, tenant, candidatePolicyCatalog(store, tenant, maxIndexGCCandidatesPerTenant), IndexCatalog{Version: 2})
	}
	store.enqueueObsoleteIndexObjects(ctx, "enabled", candidatePolicyCatalog(store, "enabled", 1), IndexCatalog{Version: 2})
	if got := store.PendingIndexGCTenants(); !reflect.DeepEqual(got, []string{"enabled"}) {
		t.Fatalf("tenants using shared capacity = %v, want [enabled]", got)
	}
	if pending, dropped := store.indexGCCandidates.stats("enabled"); pending != 1 || dropped != 0 {
		t.Fatalf("enabled publication: pending=%d dropped=%d", pending, dropped)
	}
}

type candidatePolicyReadProbe struct {
	*FileStore
	configKey       string
	pause           atomic.Bool
	fail            atomic.Bool
	reads           atomic.Int32
	started, resume chan struct{}
}

func (p *candidatePolicyReadProbe) UnwrapObjectStore() ObjectStore { return p.FileStore }

func (p *candidatePolicyReadProbe) GetWithMeta(ctx context.Context, key string) ([]byte, ObjectMeta, error) {
	if key != p.configKey {
		return p.FileStore.GetWithMeta(ctx, key)
	}
	p.reads.Add(1)
	if p.fail.Load() {
		return nil, ObjectMeta{}, errors.New("config unavailable")
	}
	data, meta, err := p.FileStore.GetWithMeta(ctx, key)
	if p.pause.CompareAndSwap(true, false) {
		close(p.started)
		select {
		case <-p.resume:
		case <-ctx.Done():
			return nil, ObjectMeta{}, ctx.Err()
		}
	}
	return data, meta, err
}

func TestIndexCandidateGCPolicyColdReadsAndConcurrentDisable(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	files, err := OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	const tenant = "tenant"
	probe := &candidatePolicyReadProbe{FileStore: files, started: make(chan struct{}), resume: make(chan struct{})}
	store := NewTenantStore(probe, "test")
	defer store.ShutdownTasks(ctx)
	probe.configKey = store.tenantConfigKey(tenant)
	old, next := candidatePolicyCatalog(store, tenant, 2), IndexCatalog{Version: 2}
	// The paused read has already observed the old, absent configuration.
	blocked, stop := context.WithTimeout(ctx, 10*time.Second)
	defer stop()
	probe.pause.Store(true)
	done := make(chan struct{})
	go func() {
		defer close(done)
		store.enqueueObsoleteIndexObjects(blocked, tenant, old, next)
	}()
	select {
	case <-probe.started:
	case <-blocked.Done():
		t.Fatal(blocked.Err())
	}
	disabled := false
	cfg := TenantConfig{Maintenance: TenantMaintenanceConfig{CleanupIndexOrphans: &disabled}}
	if _, err := store.PutTenantConfig(ctx, tenant, cfg); err != nil {
		t.Fatal(err)
	}
	close(probe.resume)
	<-done
	actual, _, _, err := store.getTenantConfigForWrite(ctx, tenant)
	if err != nil || actual.Maintenance.CleanupIndexOrphans == nil || *actual.Maintenance.CleanupIndexOrphans {
		t.Fatalf("stale read refilled the writer cache: %+v %v", actual, err)
	}
	if got := store.PendingIndexGCTenants(); len(got) != 0 {
		t.Fatalf("old publication refilled disabled queue: %v", got)
	}

	// A fresh process must honor disk state, without repeatedly reading the
	// config for each hot catalog update. A failed cold read cannot admit work.
	reopened := NewTenantStore(probe, "test")
	defer reopened.ShutdownTasks(ctx)
	probe.fail.Store(true)
	reopened.enqueueObsoleteIndexObjects(ctx, tenant, old, next)
	probe.fail.Store(false)
	probe.reads.Store(0)
	for range 5 {
		reopened.enqueueObsoleteIndexObjects(ctx, tenant, old, next)
	}
	if got := reopened.PendingIndexGCTenants(); len(got) != 0 || probe.reads.Load() != 1 {
		t.Fatalf("cold disabled tenant: pending=%v config reads=%d", got, probe.reads.Load())
	}
}

func TestIndexCandidateGCDiscardedPolicyCannotRepublishAfterEnable(t *testing.T) {
	ctx, store, _, _ := indexCandidateFixture(t)
	const tenant = "tenant-a"
	old, next := candidatePolicyCatalog(store, tenant, 3), IndexCatalog{Version: 2}
	policy, err := store.tenantConfigForWrite(ctx, tenant)
	if err != nil {
		t.Fatal(err)
	}
	store.enqueueObsoleteIndexObjects(ctx, tenant, old, next)
	store.enqueueObsoleteIndexObjects(ctx, "other", candidatePolicyCatalog(store, "other", 1), next)
	q := &store.indexGCCandidates
	otherBytes := q.tenants["other"].bytes
	// Include sleeping work: disabling must release its accounting too.
	item := q.batch(tenant, 1)[0]
	q.finishRetry(tenant, item, indexGCRetryError, nil, next.Version, time.Now())
	zero := int64(0)
	cfg, err := store.PutTenantConfig(ctx, tenant, TenantConfig{Maintenance: TenantMaintenanceConfig{GCIntervalSeconds: &zero}})
	if err != nil {
		t.Fatal(err)
	}
	// Mutating a caller-owned pointer is not a persisted re-enable.
	*cfg.Maintenance.GCIntervalSeconds = 5
	store.enqueueObsoleteIndexObjects(ctx, tenant, old, next)
	if q.count != 1 || q.bytes != otherBytes || q.tenants[tenant] != nil {
		t.Fatalf("disable retained shared capacity: count=%d bytes=%d want=%d", q.count, q.bytes, otherBytes)
	}
	if _, err := store.PutTenantConfig(ctx, tenant, TenantConfig{}); err != nil {
		t.Fatal(err)
	}
	// A diff prepared under the pre-disable policy can finish after re-enable.
	store.publishIndexGCCandidates(tenant, policy, map[string]struct{}{item.key: {}}, 0, 2)
	if pending, _ := q.stats(tenant); pending != 0 {
		t.Fatalf("obsolete publication resurrected %d candidates", pending)
	}
	store.enqueueObsoleteIndexObjects(ctx, tenant, old, next)
	if pending, _ := q.stats(tenant); pending != 3 || q.count != 4 {
		t.Fatalf("enabled publication: pending=%d total=%d", pending, q.count)
	}
}

func TestIndexCandidateGCWorkerDiscardsDisabledHintsWithoutDeleting(t *testing.T) {
	ctx, store, objects, previous := indexCandidateFixture(t)
	current := indexCandidateHeartbeat(t, ctx, store, 2)
	key := indexCandidateReplacedKeys(t, store, previous, current)[0]
	off := false
	if _, err := store.PutTenantConfig(ctx, "tenant-a", TenantConfig{Maintenance: TenantMaintenanceConfig{CleanupIndexOrphans: &off}}); err != nil {
		t.Fatal(err)
	}
	// Model work already dispatched under the prior policy.
	store.indexGCCandidates.add("tenant-a", key)
	for _, dry := range []bool{true, false} {
		wantPending := 0
		if dry {
			wantPending = 1
		}
		report, err := store.RunIndexCandidateGC(ctx, "tenant-a", GCOptions{DryRun: dry})
		if err != nil || report.IndexCleanupSkippedReason != "disabled" || report.Checkpoint.VisitedObjects != 0 ||
			report.Checkpoint.Deleted != 0 || report.Checkpoint.Planned != 0 || report.Pending != wantPending {
			t.Fatalf("dry=%t disabled candidate GC: %+v %v", dry, report, err)
		}
		if _, err := objects.Get(ctx, key); err != nil {
			t.Fatalf("disabled policy changed obsolete file: %v", err)
		}
	}
}
