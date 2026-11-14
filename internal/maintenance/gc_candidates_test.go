package maintenance

import (
	"context"
	"errors"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
	"gitlab.jiagouyun.com/guance/graphdb/internal/storage"
)

func TestIndexCandidateGCScheduleFairnessAndBackoff(t *testing.T) {
	var schedule indexCandidateGCSchedule
	now := time.Now()
	pending := []string{"c", "a", "b"}
	for _, want := range []string{"a", "b", "c", "a"} {
		got, _ := schedule.next(pending, now)
		if got != want {
			t.Fatalf("dispatch = %q, want %q", got, want)
		}
	}
	pinned := storage.IndexCandidateGCReport{Pending: 10, GCReport: storage.GCReport{Checkpoint: storage.GCCheckpoint{DeferredFiles: 10}}}
	schedule.finish("a", now, pinned, nil, "")
	if delay := schedule.retry["a"].at.Sub(now); delay != maintenanceGCDeferredRetry {
		t.Fatalf("pinned retry delay = %s", delay)
	}
	for _, want := range []string{"b", "c", "b"} {
		got, _ := schedule.next(pending, now)
		if got != want {
			t.Fatalf("one pinned tenant stopped fair progress: got %q, want %q", got, want)
		}
	}
	schedule.finish("b", now, storage.IndexCandidateGCReport{}, storage.ErrMaintenanceBusy, "")
	if delay := schedule.retry["b"].at.Sub(now); delay != maintenanceGCBusyRetry {
		t.Fatalf("busy retry delay = %s", delay)
	}
	for _, want := range []time.Duration{5 * time.Second, 10 * time.Second, 20 * time.Second, 40 * time.Second, time.Minute, time.Minute} {
		schedule.finish("c", now, storage.IndexCandidateGCReport{}, errors.New("read failed"), "")
		if schedule.retry["c"].delay != want {
			t.Fatalf("error retry delay = %s, want %s", schedule.retry["c"].delay, want)
		}
	}
	if tenant, wait := schedule.next(pending, now); tenant != "" || wait != maintenanceGCBusyRetry {
		t.Fatalf("backoff ignored: tenant=%q wait=%s", tenant, wait)
	}
	schedule.next([]string{"a"}, now)
	if len(schedule.retry) != 1 {
		t.Fatalf("finished tenants retained retry state: %+v", schedule.retry)
	}
	schedule.finish("a", now, storage.IndexCandidateGCReport{}, nil, "disabled")
	if tenant, _ := schedule.next([]string{"a"}, now); tenant != "" {
		t.Fatal("disabled tenant immediately redispatched")
	}
	schedule.finish("a", now, storage.IndexCandidateGCReport{}, nil, "")
	if len(schedule.retry) != 0 {
		t.Fatal("empty queue retained retry state")
	}
}

func TestIndexCandidateGCSchedulePreservesRunningErrorBackoff(t *testing.T) {
	now := time.Now()
	schedule := indexCandidateGCSchedule{running: make(map[string]bool)}
	schedule.finish("a", now, storage.IndexCandidateGCReport{}, errors.New("first read failure"), "")
	if schedule.retry["a"].delay != 5*time.Second {
		t.Fatalf("initial error backoff = %s", schedule.retry["a"].delay)
	}
	// Tenant a has reached its retry deadline and is executing while the
	// dispatcher considers the complete pending snapshot for another worker.
	now = now.Add(5 * time.Second)
	schedule.running["a"] = true
	if tenant, _ := schedule.next([]string{"a", "b"}, now); tenant != "b" {
		t.Fatalf("running tenant was dispatched again: %q", tenant)
	}
	if schedule.retry["a"].delay != 5*time.Second {
		t.Fatal("dispatching another tenant discarded the running tenant's error history")
	}
	schedule.finish("a", now, storage.IndexCandidateGCReport{}, errors.New("second read failure"), "")
	if schedule.running["a"] || schedule.retry["a"].delay != 10*time.Second {
		t.Fatalf("completion lost claim or backoff: running=%t retry=%+v", schedule.running["a"], schedule.retry["a"])
	}
	if tenant, wait := schedule.next([]string{"a"}, now); tenant != "" || wait != 10*time.Second {
		t.Fatalf("second error did not delay retry: tenant=%q wait=%s", tenant, wait)
	}
}

type indexCandidateListProbe struct {
	*storage.FileStore
	indexLists atomic.Int64
	deletes    *indexCandidateConcurrencyProbe
	configs    *indexCandidateConcurrencyProbe
}

func (s *indexCandidateListProbe) UnwrapObjectStore() storage.ObjectStore { return s.FileStore }

func (s *indexCandidateListProbe) List(ctx context.Context, prefix string) ([]storage.ObjectInfo, error) {
	if strings.Contains(prefix, "/indexes/") {
		s.indexLists.Add(1)
	}
	return s.FileStore.List(ctx, prefix)
}

func (s *indexCandidateListProbe) ListPage(ctx context.Context, prefix, after string, limit int) ([]storage.ObjectInfo, string, error) {
	if strings.Contains(prefix, "/indexes/") {
		s.indexLists.Add(1)
	}
	return s.FileStore.ListPage(ctx, prefix, after, limit)
}

func (s *indexCandidateListProbe) GetWithMeta(ctx context.Context, key string) ([]byte, storage.ObjectMeta, error) {
	if s.configs != nil && strings.HasSuffix(key, "/config/tenant-config.parquet") {
		finish, err := s.configs.wait(ctx, key)
		if err != nil {
			return nil, storage.ObjectMeta{}, err
		}
		defer finish()
	}
	return s.FileStore.GetWithMeta(ctx, key)
}

func (s *indexCandidateListProbe) Delete(ctx context.Context, key string) error {
	return s.DeleteConditional(ctx, key, storage.PutCondition{})
}

func (s *indexCandidateListProbe) DeleteConditional(ctx context.Context, key string, condition storage.PutCondition) error {
	if s.deletes != nil && strings.Contains(key, "/indexes/parquet/versions/") {
		finish, err := s.deletes.wait(ctx, key)
		if err != nil {
			return err
		}
		defer finish()
	}
	return s.FileStore.DeleteConditional(ctx, key, condition)
}

type indexCandidateConcurrencyProbe struct {
	entered         chan string
	release         chan struct{}
	mu              sync.Mutex
	active, maximum int
	byTenant        map[string]int
	duplicate       bool
}

func newIndexCandidateConcurrencyProbe() *indexCandidateConcurrencyProbe {
	return &indexCandidateConcurrencyProbe{
		entered: make(chan string, 32), release: make(chan struct{}), byTenant: make(map[string]int),
	}
}

func (p *indexCandidateConcurrencyProbe) wait(ctx context.Context, key string) (func(), error) {
	tenant := strings.Split(key, "/")[2]
	p.mu.Lock()
	p.active++
	p.maximum = max(p.maximum, p.active)
	p.byTenant[tenant]++
	p.duplicate = p.duplicate || p.byTenant[tenant] > 1
	p.mu.Unlock()
	finish := func() {
		p.mu.Lock()
		p.active--
		p.byTenant[tenant]--
		p.mu.Unlock()
	}
	select {
	case p.entered <- tenant:
	case <-ctx.Done():
		finish()
		return nil, ctx.Err()
	}
	select {
	case <-p.release:
		return finish, nil
	case <-ctx.Done():
		finish()
		return nil, ctx.Err()
	}
}

func indexCandidateFixture(t *testing.T, tenants ...string) (*storage.TenantStore, *indexCandidateListProbe) {
	t.Helper()
	files, err := storage.OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = files.Close() })
	objects := &indexCandidateListProbe{FileStore: files}
	store := storage.NewTenantStore(objects, "test")
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := store.ShutdownTasks(ctx); err != nil {
			t.Error(err)
		}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for _, tenant := range tenants {
		if _, err := store.Commit(ctx, tenant, graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host", Fields: graph.Fields{"last_report_at": int64(1)}}}}, storage.CommitOptions{}); err != nil {
			t.Fatal(err)
		}
		if _, err := store.RebuildIndexes(ctx, tenant); err != nil {
			t.Fatal(err)
		}
		manifest, err := store.Commit(ctx, tenant, graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host", Fields: graph.Fields{"last_report_at": int64(2)}}}}, storage.CommitOptions{})
		if err != nil {
			t.Fatal(err)
		}
		for {
			catalog, err := store.GetIndexCatalog(ctx, tenant)
			if err != nil {
				t.Fatal(err)
			}
			if catalog.Version == manifest.Version {
				break
			}
			select {
			case <-ctx.Done():
				t.Fatal("index publication never caught up", ctx.Err())
			case <-time.After(time.Millisecond):
			}
		}
	}
	pending := store.PendingIndexGCTenants()
	sort.Strings(pending)
	want := append([]string(nil), tenants...)
	sort.Strings(want)
	if strings.Join(pending, ",") != strings.Join(want, ",") {
		t.Fatalf("publication did not enqueue candidates: got %v, want %v", pending, want)
	}
	objects.indexLists.Store(0)
	return store, objects
}

func TestIndexCandidateGCHonorsPolicyAndMaintenanceAdmission(t *testing.T) {
	store, objects := indexCandidateFixture(t, "tenant-a")
	ctx := context.Background()
	runner := &Runner{Store: store}
	now := time.Now()
	runner.maintenance.gcCursor = map[string]string{"tenant-a": "historical-position"}
	runner.maintenance.lastGC = map[string]time.Time{"tenant-a": now}
	config := storage.DefaultTenantConfig()
	for _, disabled := range []string{"interval", "orphans"} {
		config = storage.DefaultTenantConfig()
		if disabled == "interval" {
			*config.Maintenance.GCIntervalSeconds = 0
		} else {
			*config.Maintenance.CleanupIndexOrphans = false
		}
		if _, err := store.PutTenantConfig(ctx, "tenant-a", config); err != nil {
			t.Fatal(err)
		}
		report, err, skipped := runner.runIndexCandidateGCTenant(ctx, "tenant-a")
		if err != nil || skipped != "disabled" || report.Checkpoint.Deleted != 0 || len(store.PendingIndexGCTenants()) != 1 {
			t.Fatalf("%s policy ignored: report=%+v err=%v skipped=%q", disabled, report, err, skipped)
		}
	}
	if _, err := store.PutTenantConfig(ctx, "tenant-a", storage.DefaultTenantConfig()); err != nil {
		t.Fatal(err)
	}
	_, release, err := store.TryAcquireMaintenanceContext(ctx, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	report, err, _ := runner.runIndexCandidateGCTenant(ctx, "tenant-a")
	release()
	if !errors.Is(err, storage.ErrMaintenanceBusy) || report.Checkpoint.Deleted != 0 {
		t.Fatalf("maintenance admission ignored: %+v %v", report, err)
	}
	report, err, skipped := runner.runIndexCandidateGCTenant(ctx, "tenant-a")
	if err != nil || skipped != "" || report.Checkpoint.Deleted == 0 || report.Pending != 0 {
		t.Fatalf("enabled candidate GC failed: report=%+v err=%v skipped=%q", report, err, skipped)
	}
	if runner.maintenance.gcCursor["tenant-a"] != "historical-position" || runner.maintenance.lastGC["tenant-a"] != now {
		t.Fatal("candidate GC modified the historical GC cursor or deadline")
	}
	if objects.indexLists.Load() != 0 {
		t.Fatal("candidate GC enumerated the index directory")
	}
}

func TestIndexCandidateGCWorkerStartsDrainsAndStops(t *testing.T) {
	store, objects := indexCandidateFixture(t, "tenant-a", "tenant-b")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	done := make(chan string, 4)
	runner := &Runner{Store: store, GCWorkers: 1, Audit: func(event, tenant string, err error, fields map[string]any) {
		if event == "maintenance_index_candidate_gc_completed" {
			for _, field := range []string{"visited_objects", "deleted_objects", "deferred_files", "pending", "dropped", "duration_ms"} {
				if _, ok := fields[field]; !ok {
					t.Errorf("missing candidate GC audit field %s", field)
				}
			}
			done <- tenant
		}
	}}
	// Postpone historical GC so the independent publication queue is the
	// only source of index deletion during this lifecycle test.
	runner.maintenance.lastGC = map[string]time.Time{"tenant-a": time.Now(), "tenant-b": time.Now()}
	runner.Start(ctx, time.Hour)
	runner.Start(ctx, time.Hour)
	seen := make(map[string]bool)
	for len(seen) < 2 {
		select {
		case tenant := <-done:
			seen[tenant] = true
		case <-ctx.Done():
			t.Fatal("background candidate GC did not drain both tenants", ctx.Err())
		}
	}
	if len(store.PendingIndexGCTenants()) != 0 || objects.indexLists.Load() != 0 {
		t.Fatalf("queue did not drain without enumeration: pending=%v lists=%d", store.PendingIndexGCTenants(), objects.indexLists.Load())
	}
	shutdown, stop := context.WithTimeout(context.Background(), 3*time.Second)
	defer stop()
	if err := store.ShutdownTasks(shutdown); err != nil {
		t.Fatal("candidate worker did not stop with store shutdown", err)
	}
	if store.StartBackground(ctx, runner.runIndexCandidateGC) {
		t.Fatal("candidate worker started after store shutdown")
	}
}

func TestIndexCandidateGCWorkersBoundConcurrentDeletionAndStop(t *testing.T) {
	for _, mode := range []string{"drain", "cancel", "shutdown"} {
		t.Run(mode, func(t *testing.T) {
			store, objects := indexCandidateFixture(t, "tenant-a", "tenant-b", "tenant-c", "tenant-d", "tenant-e")
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			probe := newIndexCandidateConcurrencyProbe()
			objects.deletes = probe
			unblock := sync.OnceFunc(func() { close(probe.release) })
			defer unblock()
			completed := make(chan string, 10)
			runner := &Runner{Store: store, Audit: func(event, tenant string, err error, fields map[string]any) {
				if event == "maintenance_index_candidate_gc_completed" && fields["pending"] == 0 {
					completed <- tenant
				}
			}}
			exited := make(chan struct{})
			if !store.StartBackground(ctx, func(ctx context.Context) {
				defer close(exited)
				runner.runIndexCandidateGC(ctx)
			}) {
				t.Fatal("candidate dispatcher did not start")
			}
			seen := make(map[string]bool)
			for range 3 {
				select {
				case tenant := <-probe.entered:
					if seen[tenant] {
						t.Fatalf("tenant %q dispatched concurrently", tenant)
					}
					seen[tenant] = true
				case <-ctx.Done():
					t.Fatal("three tenants did not reach deletion concurrently", ctx.Err())
				}
			}
			select {
			case tenant := <-probe.entered:
				t.Fatalf("more than three candidate workers reached deletion: %q", tenant)
			case <-time.After(50 * time.Millisecond):
			}
			if mode == "drain" {
				unblock()
				seen = make(map[string]bool)
				for len(seen) < 5 {
					select {
					case tenant := <-completed:
						seen[tenant] = true
					case <-ctx.Done():
						t.Fatal("workers did not rotate through all queued tenants", ctx.Err())
					}
				}
				if len(store.PendingIndexGCTenants()) != 0 || objects.indexLists.Load() != 0 {
					t.Fatalf("candidate pool did not drain without listing: pending=%v lists=%d", store.PendingIndexGCTenants(), objects.indexLists.Load())
				}
				cancel()
			} else if mode == "cancel" {
				cancel() // All blocked deletes must observe caller cancellation.
			}
			shutdown, stop := context.WithTimeout(context.Background(), 3*time.Second)
			defer stop()
			if err := store.ShutdownTasks(shutdown); err != nil {
				t.Fatal("store shutdown did not join the entire candidate worker pool", err)
			}
			select {
			case <-exited:
			default:
				t.Fatal("candidate dispatcher outlived store shutdown")
			}
			probe.mu.Lock()
			defer probe.mu.Unlock()
			if probe.active != 0 || probe.maximum != 3 || probe.duplicate {
				t.Fatalf("active=%d maximum=%d duplicate=%t", probe.active, probe.maximum, probe.duplicate)
			}
		})
	}
}

func TestIndexCandidateGCDoesNotRedispatchTenantBeforeAdmission(t *testing.T) {
	store, objects := indexCandidateFixture(t, "tenant-a")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	probe := newIndexCandidateConcurrencyProbe()
	objects.configs = probe
	unblock := sync.OnceFunc(func() { close(probe.release) })
	defer unblock()
	runner := &Runner{Store: store}
	if !store.StartBackground(ctx, runner.runIndexCandidateGC) {
		t.Fatal("candidate dispatcher did not start")
	}
	select {
	case <-probe.entered:
	case <-ctx.Done():
		t.Fatal("candidate worker did not start loading tenant configuration")
	}
	// Configuration I/O precedes maintenance admission. Idle workers must not
	// dispatch the same still-pending tenant while its first request is here.
	select {
	case tenant := <-probe.entered:
		t.Fatalf("tenant %q redispatched before maintenance admission", tenant)
	case <-time.After(50 * time.Millisecond):
	}
	cancel()
	shutdown, stop := context.WithTimeout(context.Background(), 3*time.Second)
	defer stop()
	if err := store.ShutdownTasks(shutdown); err != nil {
		t.Fatal("canceled configuration I/O retained a candidate worker", err)
	}
	probe.mu.Lock()
	defer probe.mu.Unlock()
	if probe.active != 0 || probe.maximum != 1 || probe.duplicate {
		t.Fatalf("active=%d maximum=%d duplicate=%t", probe.active, probe.maximum, probe.duplicate)
	}
}
