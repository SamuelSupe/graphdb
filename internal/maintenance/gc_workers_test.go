package maintenance

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
	"gitlab.jiagouyun.com/guance/graphdb/internal/storage"
)

type gcWorkerProbeStore struct {
	storage.ObjectStore
	entered         chan string
	release         chan struct{}
	mu              sync.Mutex
	active, maximum int
	byTenant        map[string]int
	duplicate       bool
}

func (s *gcWorkerProbeStore) UnwrapObjectStore() storage.ObjectStore { return s.ObjectStore }

func (s *gcWorkerProbeStore) Delete(ctx context.Context, key string) error {
	if !strings.Contains(key, "/adjacency/orphan/") {
		return s.ObjectStore.Delete(ctx, key)
	}
	tenant := strings.Split(key, "/")[2]
	s.mu.Lock()
	s.active++
	s.maximum = max(s.maximum, s.active)
	s.byTenant[tenant]++
	s.duplicate = s.duplicate || s.byTenant[tenant] > 1
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		s.active--
		s.byTenant[tenant]--
		s.mu.Unlock()
	}()
	select {
	case s.entered <- tenant:
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case <-s.release:
	case <-ctx.Done():
		return ctx.Err()
	}
	return s.ObjectStore.Delete(ctx, key)
}

func TestGCWorkerPoolBoundsConcurrencyAndStops(t *testing.T) {
	for _, tt := range []struct {
		name          string
		workers, want int
		pool          int
		cancel, local bool
	}{
		{"default", 0, 6, 0, false, false}, {"one", 1, 1, 0, false, false}, {"two", 2, 2, 0, false, false}, {"four", 4, 4, 0, false, false},
		{"eight", 8, 8, 0, false, false}, {"pool_limited", 4, 2, 2, false, false},
		{"shutdown", 2, 2, 0, true, false}, {"local_two", 2, 2, 0, false, true}, {"local_shutdown", 2, 2, 0, true, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			var base storage.ObjectStore = storage.NewMemoryStore()
			if tt.local {
				files, err := storage.OpenFileStore(t.TempDir())
				if err != nil {
					t.Fatal(err)
				}
				defer files.Close()
				base = files
			}
			tenantCount := max(6, tt.want+2)
			objects := &gcWorkerProbeStore{ObjectStore: base, entered: make(chan string, tenantCount), release: make(chan struct{}), byTenant: make(map[string]int)}
			unblock := sync.OnceFunc(func() { close(objects.release) })
			defer unblock()
			var store *storage.TenantStore
			if tt.pool > 0 {
				store = storage.NewTenantStoreWithOptions(objects, "test", storage.TenantStoreOptions{MaxMaintenanceConcurrent: tt.pool})
			} else {
				store = storage.NewTenantStore(objects, "test")
			}
			defer func() {
				cancel()
				shutdown, stop := context.WithTimeout(context.Background(), 2*time.Second)
				defer stop()
				if err := store.ShutdownTasks(shutdown); err != nil {
					t.Error(err)
				}
			}()
			var tenants, keys []string
			for i := range tenantCount {
				tenant := fmt.Sprintf("tenant-%c", 'a'+i)
				if _, err := store.Commit(ctx, tenant, graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}}}, storage.CommitOptions{}); err != nil {
					t.Fatal(err)
				}
				if _, err := store.RebuildIndexes(ctx, tenant); err != nil {
					t.Fatal(err)
				}
				key := "test/tenants/" + tenant + "/indexes/parquet/versions/v0/adjacency/orphan/one.adj.json"
				if err := objects.Put(ctx, key, []byte("{}")); err != nil {
					t.Fatal(err)
				}
				tenants, keys = append(tenants, tenant), append(keys, key)
			}
			completed := make(chan string, tenantCount*2)
			runner := &Runner{Store: store, GCWorkers: tt.workers, Audit: func(event, tenant string, err error, fields map[string]any) {
				if event == "maintenance_gc_completed" && fields["completed"].(bool) {
					completed <- tenant
				}
			}}
			runner.Start(ctx, time.Hour)
			runner.Start(ctx, time.Hour) // Must not multiply the GC pool.
			// Queue all tenants atomically so idle workers share a single wakeup.
			runner.maintenance.mu.Lock()
			for _, tenant := range tenants {
				runner.maintenance.queueGC(tenant, 0)
			}
			runner.maintenance.mu.Unlock()
			for range tt.want {
				select {
				case <-objects.entered:
				case <-ctx.Done():
					t.Fatal("configured workers did not execute concurrently")
				}
			}
			// Repeated scheduling during deletion must not dispatch this tenant
			// again or consume another worker waiting for its tenant lock.
			for range 10 {
				report, tenantReport := MaintenanceReport{}, TenantMaintenanceReport{}
				runner.scheduleGC(ctx, tenants[0], time.Now(), storage.DefaultTenantConfig().Maintenance, &report, &tenantReport)
			}
			select {
			case tenant := <-objects.entered:
				t.Fatalf("worker limit exceeded by %s", tenant)
			case <-time.After(50 * time.Millisecond):
			}
			if tt.cancel {
				cancel() // Shutdown must stop all blocked workers without opening the gate.
			} else {
				unblock()
				seen := make(map[string]bool)
				for len(seen) < len(tenants) {
					select {
					case tenant := <-completed:
						if seen[tenant] {
							t.Fatalf("tenant completed twice: %s", tenant)
						}
						seen[tenant] = true
					case <-ctx.Done():
						t.Fatal("worker pool did not drain all tenants")
					}
				}
				for i, key := range keys {
					if _, err := objects.Get(ctx, key); err == nil {
						t.Fatalf("orphan remains: %s", key)
					}
					g, _, err := store.Load(ctx, tenants[i])
					if err != nil || g.Entities.Len() != 1 {
						t.Fatalf("current graph damaged: %s %v", tenants[i], err)
					}
				}
				cancel()
			}
			shutdown, stop := context.WithTimeout(context.Background(), 2*time.Second)
			defer stop()
			if err := store.ShutdownTasks(shutdown); err != nil {
				t.Fatal(err)
			}
			objects.mu.Lock()
			defer objects.mu.Unlock()
			if objects.active != 0 || objects.maximum != tt.want || objects.duplicate {
				t.Fatalf("active=%d maximum=%d duplicate=%t", objects.active, objects.maximum, objects.duplicate)
			}
		})
	}
}

func TestGCDispatchReservationCoversConfigurationAndCompletion(t *testing.T) {
	runner := &Runner{}
	runner.maintenance.gcStarted = true
	config := storage.DefaultTenantConfig().Maintenance
	report, tenantReport := MaintenanceReport{}, TenantMaintenanceReport{}
	runner.scheduleGC(context.Background(), "a", time.Now(), config, &report, &tenantReport)
	if tenant, _, _ := runner.nextGC(time.Now()); tenant != "a" {
		t.Fatalf("dispatch=%q", tenant)
	}
	// The first worker has not reached claimGC yet (e.g. config I/O is slow).
	runner.scheduleGC(context.Background(), "a", time.Now(), config, &report, &tenantReport)
	if tenant, _, _ := runner.nextGC(time.Now()); tenant != "" {
		t.Fatalf("duplicate config dispatch=%q", tenant)
	}
	if _, claimed := runner.claimGC("a", time.Now(), time.Hour, gcPolicy(config)); !claimed {
		t.Fatal("reserved work not admitted")
	}
	runner.markGC("a", time.Now(), storage.GCCheckpoint{Paused: true, NextCursor: "next"})
	// A second worker must not start while the first is still releasing its
	// execution slots/auditing; otherwise every continuation backs off as busy.
	if tenant, _, _ := runner.nextGC(time.Now()); tenant != "" {
		t.Fatalf("dispatch before completion=%q", tenant)
	}
	runner.finishGCDispatch("a")
	if tenant, _, _ := runner.nextGC(time.Now()); tenant != "a" {
		t.Fatalf("continuation lost=%q", tenant)
	}
	runner.forgetGC("a")
	runner.finishGCDispatch("a")
	if len(runner.maintenance.gcQueue) != 0 || runner.maintenance.gcWork["a"] != nil {
		t.Fatal("disabled dispatch retained work")
	}
}

func TestGCQueueWakeNotifiesAllIdleWorkers(t *testing.T) {
	runner := &Runner{}
	_, _, wake := runner.nextGC(time.Now())
	var ready, finished sync.WaitGroup
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	for range 4 {
		ready.Add(1)
		finished.Add(1)
		go func() {
			defer finished.Done()
			ready.Done()
			select {
			case <-wake:
			case <-ctx.Done():
				t.Error("idle worker missed queue notification")
			}
		}()
	}
	ready.Wait()
	runner.markGC("a", time.Now(), storage.GCCheckpoint{Paused: true, NextCursor: "next"})
	finished.Wait()
}
