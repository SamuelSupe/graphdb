package maintenance

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/storage"
)

func TestIndexCandidateGCPurgeAfterDispatchSnapshotDoesNotPanicOrRetry(t *testing.T) {
	store, _ := indexCandidateFixture(t, "tenant-a", "tenant-b")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	// The dispatcher may already have selected tenant-a when purge starts.
	pending := store.PendingIndexGCTenants()
	if !reflect.DeepEqual(pending, []string{"tenant-a", "tenant-b"}) {
		t.Fatalf("missing publication hints: %v", pending)
	}
	selected := pending[0]
	if _, err := store.PurgeTenant(ctx, selected, true); err != nil {
		t.Fatal(err)
	}
	var failures int
	runner := &Runner{Store: store, Audit: func(event, tenant string, err error, fields map[string]any) {
		if event == "maintenance_index_candidate_gc_failed" {
			failures++
		}
	}}
	// A nil-context panic used to occur here after writer fence acquisition
	// rejected the permanently deleted tenant. Test the actual worker entry.
	report, err, skipped := runner.runIndexCandidateGCTenant(ctx, selected)
	if err != nil || failures != 0 || report.Pending != 0 {
		t.Fatalf("purged dispatch was not retired: report=%+v err=%v skipped=%q failures=%d", report, err, skipped, failures)
	}
	if got := store.PendingIndexGCTenants(); !reflect.DeepEqual(got, []string{"tenant-b"}) {
		t.Fatalf("purge retained stale hints or removed another tenant: %v", got)
	}
	schedule := indexCandidateGCSchedule{running: map[string]bool{selected: true}, retry: map[string]indexCandidateGCRetry{
		selected: {at: time.Now(), delay: maintenanceGCErrorRetry},
	}}
	schedule.finish(selected, time.Now(), report, err, skipped)
	if schedule.running[selected] {
		t.Fatal("purged dispatch retained its worker claim")
	}
	if _, exists := schedule.retry[selected]; exists {
		t.Fatal("purged tenant retained a retry deadline")
	}
	if tenant, _ := schedule.next(store.PendingIndexGCWork(time.Now()), time.Now()); tenant != "tenant-b" {
		t.Fatalf("another tenant did not receive a turn: %q", tenant)
	}
	// A worker that already copied its candidate batch before purge can
	// report terminal tenant_gone instead of the empty-queue fast path above.
	schedule.running[selected] = true
	schedule.retry[selected] = indexCandidateGCRetry{at: time.Now(), delay: maintenanceGCErrorRetry}
	schedule.finish(selected, time.Now(), storage.IndexCandidateGCReport{}, nil, "tenant_gone")
	if _, exists := schedule.retry[selected]; exists || schedule.running[selected] {
		t.Fatal("terminal tenant_gone retained a retry or running claim")
	}
	other, err, skipped := runner.runIndexCandidateGCTenant(ctx, "tenant-b")
	if err != nil || skipped != "" || other.Checkpoint.Deleted == 0 || other.Pending != 0 {
		t.Fatalf("purge blocked another tenant: report=%+v err=%v skipped=%q", other, err, skipped)
	}
	g, _, err := store.Load(ctx, "tenant-b")
	if err != nil || g.Entities.Len() != 1 {
		t.Fatalf("unrelated live graph changed: %v", err)
	}
}

func TestIndexCandidateGCWorkerContinuesAfterPurgedQueuedJob(t *testing.T) {
	store, _ := indexCandidateFixture(t, "tenant-a", "tenant-b")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	selected := store.PendingIndexGCTenants()[0]
	if _, err := store.PurgeTenant(ctx, selected, true); err != nil {
		t.Fatal(err)
	}
	jobs := make(chan string)
	results := make(chan indexCandidateGCResult, 1)
	exited := make(chan struct{})
	var failures atomic.Int64
	runner := &Runner{Store: store, Audit: func(event, tenant string, err error, fields map[string]any) {
		if event == "maintenance_index_candidate_gc_failed" {
			failures.Add(1)
		}
	}}
	if !store.StartBackground(ctx, func(ctx context.Context) {
		defer close(exited)
		runner.runIndexCandidateGCWorker(ctx, jobs, results)
	}) {
		t.Fatal("candidate worker did not start")
	}
	for _, tenant := range []string{selected, "tenant-b"} {
		select {
		case jobs <- tenant:
		case <-ctx.Done():
			t.Fatal("candidate worker stopped accepting jobs", ctx.Err())
		}
		select {
		case result := <-results:
			if result.tenant != tenant || result.err != nil || result.report.Pending != 0 {
				t.Fatalf("candidate job did not finish: %+v", result)
			}
			if tenant == "tenant-b" && result.report.Checkpoint.Deleted == 0 {
				t.Fatal("live tenant did not reclaim its replaced objects")
			}
		case <-ctx.Done():
			t.Fatal("candidate worker did not finish queued job", ctx.Err())
		}
	}
	if failures.Load() != 0 || len(store.PendingIndexGCTenants()) != 0 {
		t.Fatalf("purged job left failures or pending hints: failures=%d pending=%v", failures.Load(), store.PendingIndexGCTenants())
	}
	cancel()
	shutdown, stop := context.WithTimeout(context.Background(), 3*time.Second)
	defer stop()
	if err := store.ShutdownTasks(shutdown); err != nil {
		t.Fatal(err)
	}
	select {
	case <-exited:
	default:
		t.Fatal("worker survived service shutdown")
	}
}

type missingCandidateCatalogStore struct{ storage.ObjectStore }

func (s *missingCandidateCatalogStore) UnwrapObjectStore() storage.ObjectStore { return s.ObjectStore }

func (s *missingCandidateCatalogStore) GetWithMeta(ctx context.Context, key string) ([]byte, storage.ObjectMeta, error) {
	if strings.HasSuffix(key, "/indexes/catalog.parquet") {
		return nil, storage.ObjectMeta{}, storage.ErrNotFound
	}
	return s.ObjectStore.GetWithMeta(ctx, key)
}

func TestIndexCandidateGCMissingLiveCatalogStillRetries(t *testing.T) {
	store, _ := indexCandidateFixture(t, "tenant-a")
	ctx := context.Background()
	underlying := store.Objects
	store.Objects = &missingCandidateCatalogStore{ObjectStore: underlying}
	var failures int
	runner := &Runner{Store: store, Audit: func(event, tenant string, err error, fields map[string]any) {
		if event == "maintenance_index_candidate_gc_failed" {
			failures++
		}
	}}
	report, err, skipped := runner.runIndexCandidateGCTenant(ctx, "tenant-a")
	if !errors.Is(err, storage.ErrNotFound) || skipped != "" || report.Pending == 0 || failures != 1 {
		t.Fatalf("missing live catalog confused with purged tenant: report=%+v err=%v skipped=%q failures=%d", report, err, skipped, failures)
	}
	if got := store.PendingIndexGCTenants(); !reflect.DeepEqual(got, []string{"tenant-a"}) {
		t.Fatalf("transient failure discarded live hints: %v", got)
	}
	store.Objects = underlying
	retry, err, skipped := runner.runIndexCandidateGCTenant(ctx, "tenant-a")
	if err != nil || skipped != "" || retry.Checkpoint.Deleted == 0 || retry.Pending != 0 {
		t.Fatalf("live catalog recovery could not drain retained hints: report=%+v err=%v skipped=%q", retry, err, skipped)
	}
}
