package maintenance

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v2/internal/graph"
	"github.com/SamuelSupe/graphdb/v2/internal/storage"
)

func TestGCDiscoveryAndPeriodicRunsDoNotWaitForMaintenanceSweep(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	files, err := storage.OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	store, prefix := gcBacklogFixture(t, files, 1)
	defer func() {
		cancel()
		if err := store.ShutdownTasks(context.Background()); err != nil {
			t.Error(err)
		}
	}()
	interval := int64(1)
	if _, err := store.PutTenantConfig(ctx, "tenant-a", storage.TenantConfig{Maintenance: storage.TenantMaintenanceConfig{GCIntervalSeconds: &interval}}); err != nil {
		t.Fatal(err)
	}
	completed := make(chan string, 16)
	entered, unblock := make(chan struct{}), make(chan struct{})
	var once sync.Once
	release := sync.OnceFunc(func() { close(unblock) })
	defer release()
	runner := &Runner{Store: store, Usage: func(ctx context.Context, tenant string) (storage.TenantUsageReport, error) {
		once.Do(func() { close(entered) })
		select {
		case <-ctx.Done():
		case <-unblock:
		}
		return storage.TenantUsageReport{}, ctx.Err()
	}, Audit: func(event, tenant string, err error, fields map[string]any) {
		if event == "maintenance_gc_completed" && fields["completed"] == true {
			select {
			case completed <- tenant:
			case <-ctx.Done():
			}
		}
	}}
	// No main sweep (or second discovery tick) is due during this test. Initial
	// GC must be discovered independently and subsequent rounds self-scheduled.
	runner.Start(ctx, time.Hour)
	wait := func(tenant string) {
		t.Helper()
		for {
			select {
			case got := <-completed:
				if got == tenant {
					return
				}
			case <-ctx.Done():
				t.Fatalf("GC for %s depended on the main sweep", tenant)
			}
		}
	}
	wait("tenant-a")
	key := prefix + "next.adj.json"
	if err := files.Put(ctx, key, []byte("{}")); err != nil {
		t.Fatal(err)
	}
	// Block the main sweep before it can see a newly created tenant. Discovery
	// and already scheduled rounds must still run, without deleting live data.
	done := make(chan struct{})
	go func() { runner.Run(ctx, time.Now()); close(done) }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("main maintenance did not enter usage scan")
	}
	if _, err := store.Commit(ctx, "tenant-b", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:b", Kind: "host"}}}, storage.CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.RebuildIndexes(ctx, "tenant-b"); err != nil {
		t.Fatal(err)
	}
	other := "test/tenants/tenant-b/indexes/parquet/versions/v0/adjacency/orphan/one.adj.json"
	if err := files.Put(ctx, other, []byte("{}")); err != nil {
		t.Fatal(err)
	}
	runner.discoverGC(ctx)
	wait("tenant-b")
	wait("tenant-a")
	for _, key := range []string{key, other} {
		if _, err := files.Get(ctx, key); !errors.Is(err, storage.ErrNotFound) {
			t.Fatalf("orphan %s remains: %v", key, err)
		}
	}
	for _, tenant := range []string{"tenant-a", "tenant-b"} {
		g, _, err := store.Load(ctx, tenant)
		if err != nil || g.Entities.Len() != 1 {
			t.Fatalf("current graph %s damaged: %v", tenant, err)
		}
	}
	release()
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal("main sweep did not stop")
	}
}

func TestGCPressureReschedulesOnlyPeriodicWork(t *testing.T) {
	runner := &Runner{}
	state := &runner.maintenance
	state.gcStarted = true
	now := time.Now()
	state.lastGC = map[string]time.Time{"periodic": now}
	state.gcWorkFor("periodic").interval = 30 * time.Minute
	state.queuePeriodicGC("periodic", now.Add(30*time.Minute))
	state.gcWorkFor("retry").interval = 30 * time.Minute
	state.queueGC("retry", maintenanceGCErrorRetry)
	retryAt := state.gcWork["retry"].retryAt
	disk := storage.DiskSpaceStatus{TotalInodes: 10000, MinimumFreeInodes: 500, AvailableInodes: 590, InodesKnown: true}
	runner.updateGCPressure(disk)
	if !state.gcInodePressure || !state.gcWork["periodic"].retryAt.Equal(now.Add(DefaultGCConfig().InodePressureInterval)) {
		t.Fatal("periodic GC not advanced as inode reserve approaches")
	}
	if !state.gcWork["retry"].retryAt.Equal(retryAt) {
		t.Fatal("pressure bypassed failure backoff")
	}
	if got := state.gcInterval(10*time.Second, DefaultGCConfig().InodePressureInterval); got != 10*time.Second {
		t.Fatalf("pressure slowed a shorter configured interval: %v", got)
	}
	disk.AvailableInodes = 650
	runner.updateGCPressure(disk)
	if !state.gcInodePressure {
		t.Fatal("no hysteresis near inode admission threshold")
	}
	disk.AvailableInodes = 700
	runner.updateGCPressure(disk)
	if state.gcInodePressure || !state.gcWork["periodic"].retryAt.Equal(now.Add(30*time.Minute)) {
		t.Fatal("normal interval not restored after pressure cleared")
	}
	// A worker already dispatched under the old interval must requeue itself
	// if pressure/configuration relaxes before it claims the work.
	work := state.gcWork["periodic"]
	work.queued, work.dispatched = false, true
	state.gcQueue = nil
	if _, ok := runner.claimGC("periodic", now.Add(time.Minute), time.Hour, gcRetentionPolicy{}); ok {
		t.Fatal("ignored extended interval")
	}
	runner.finishGCDispatch("periodic")
	if !work.queued || !work.periodic || !work.retryAt.Equal(now.Add(time.Hour)) {
		t.Fatal("next periodic run was lost after interval change")
	}
}

func TestGCDiscoveryHonorsDisabledTenantUnderPressure(t *testing.T) {
	ctx := context.Background()
	store, prefix := gcBacklogFixture(t, storage.NewMemoryStore(), 1)
	disabled := int64(0)
	config := storage.TenantConfig{Maintenance: storage.TenantMaintenanceConfig{GCIntervalSeconds: &disabled}}
	if _, err := store.PutTenantConfig(ctx, "tenant-a", config); err != nil {
		t.Fatal(err)
	}
	runner := &Runner{Store: store}
	runner.maintenance.gcStarted, runner.maintenance.gcInodePressure = true, true
	runner.maintenance.queuePeriodicGC("tenant-a", time.Now())
	report, tenantReport := MaintenanceReport{}, TenantMaintenanceReport{}
	runner.scheduleGC(ctx, "tenant-a", time.Now(), config.Maintenance, &report, &tenantReport)
	if len(runner.maintenance.gcQueue) != 0 || runner.maintenance.gcWork["tenant-a"] != nil {
		t.Fatal("pressure re-enabled explicitly disabled GC")
	}
	if objects, err := store.Objects.List(ctx, prefix); err != nil || len(objects) != 1 {
		t.Fatalf("disabled GC deleted data: %v %v", objects, err)
	}
}
