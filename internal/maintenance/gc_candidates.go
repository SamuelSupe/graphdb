package maintenance

import (
	"context"
	"errors"
	"sort"
	"sync"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/storage"
)

const (
	maintenanceIndexCandidateGCWorkers    = 3
	maintenanceIndexCandidateGCMaxDeletes = 128
)

type indexCandidateGCRetry struct {
	at    time.Time
	delay time.Duration
}

// The dispatcher owns this state. Workers share retry deadlines and cannot
// dispatch the same tenant concurrently. Retry entries exist only for tenants
// still represented in the store's bounded hint queue.
type indexCandidateGCSchedule struct {
	after   string
	retry   map[string]indexCandidateGCRetry
	running map[string]bool
}

func (s *indexCandidateGCSchedule) next(pending []string, now time.Time) (string, time.Duration) {
	if s.retry == nil {
		s.retry = make(map[string]indexCandidateGCRetry)
	}
	sort.Strings(pending)
	for tenant := range s.retry {
		i := sort.SearchStrings(pending, tenant)
		if i == len(pending) || pending[i] != tenant {
			delete(s.retry, tenant)
		}
	}
	wait := time.Minute
	start := sort.Search(len(pending), func(i int) bool { return pending[i] > s.after })
	for i := range len(pending) {
		tenant := pending[(start+i)%len(pending)]
		if s.running[tenant] {
			continue
		}
		if delay := s.retry[tenant].at.Sub(now); delay > 0 {
			wait = min(wait, delay)
			continue
		}
		s.after = tenant
		return tenant, 0
	}
	return "", wait
}

func (s *indexCandidateGCSchedule) finish(tenant string, now time.Time, report storage.IndexCandidateGCReport, err error, skipped string) {
	delete(s.running, tenant)
	if s.retry == nil {
		s.retry = make(map[string]indexCandidateGCRetry)
	}
	work := s.retry[tenant]
	delay := maintenanceGCYield
	switch {
	case errors.Is(err, storage.ErrMaintenanceBusy):
		delay = maintenanceGCBusyRetry
	case err != nil:
		work.delay = min(maintenanceGCMaxErrorRetry, max(maintenanceGCErrorRetry, work.delay*2))
		delay = work.delay
	case skipped != "":
		work.delay = 0
		delay = maintenanceGCDeferredRetry
	case report.Pending == 0:
		delete(s.retry, tenant)
		return
	case report.Checkpoint.DeferredFiles > 0 && report.Checkpoint.Deleted == 0:
		work.delay = 0
		delay = maintenanceGCDeferredRetry
	default:
		work.delay = 0
	}
	work.at = now.Add(delay)
	s.retry[tenant] = work
}

type indexCandidateGCResult struct {
	tenant     string
	report     storage.IndexCandidateGCReport
	err        error
	skipped    string
	finishedAt time.Time
}

// This fast path never discovers candidates by listing the object store. The
// ordinary GC workers retain independent cursors and continue historical scans.
// A single dispatcher consumes publication wakeups and fans out to three workers,
// so a buffered wakeup cannot leave additional workers asleep during a backlog.
// StartBackground joins the dispatcher and all workers to service shutdown.
func (s *Runner) runIndexCandidateGC(ctx context.Context) {
	ctx, cancel := context.WithCancel(ctx)
	jobs := make(chan string)
	results := make(chan indexCandidateGCResult, maintenanceIndexCandidateGCWorkers)
	var workers sync.WaitGroup
	for range maintenanceIndexCandidateGCWorkers {
		workers.Add(1)
		go func() {
			defer workers.Done()
			s.runIndexCandidateGCWorker(ctx, jobs, results)
		}()
	}
	defer func() {
		cancel()
		workers.Wait()
	}()
	schedule := indexCandidateGCSchedule{running: make(map[string]bool)}
	for ctx.Err() == nil {
		// Take the wake channel before the snapshot, so publication between the
		// snapshot and waiting cannot lose its notification.
		wake := s.Store.IndexCandidateGCWake()
		tenant, wait := "", time.Minute
		var dispatch chan<- string
		if len(schedule.running) < maintenanceIndexCandidateGCWorkers {
			tenant, wait = schedule.next(s.Store.PendingIndexGCTenants(), time.Now())
			if tenant != "" {
				dispatch = jobs
			}
		}
		// When work is ready, wait for a worker or a completion instead of
		// spinning on a zero-duration timer while workers are yielding.
		var timer *time.Timer
		var deadline <-chan time.Time
		if dispatch == nil {
			timer = time.NewTimer(wait)
			deadline = timer.C
		}
		select {
		case <-ctx.Done():
		case dispatch <- tenant:
			schedule.running[tenant] = true
		case result := <-results:
			schedule.finish(result.tenant, result.finishedAt, result.report, result.err, result.skipped)
		case <-wake:
		case <-deadline:
		}
		if timer != nil {
			timer.Stop()
		}
	}
}

func (s *Runner) runIndexCandidateGCWorker(ctx context.Context, jobs <-chan string, results chan<- indexCandidateGCResult) {
	for {
		var tenant string
		select {
		case <-ctx.Done():
			return
		case tenant = <-jobs:
		}
		report, err, skipped := s.runIndexCandidateGCTenant(ctx, tenant)
		result := indexCandidateGCResult{tenant: tenant, report: report, err: err, skipped: skipped, finishedAt: time.Now()}
		// Bound each worker's I/O pressure even when publications arrive
		// continuously. Keep the tenant claimed until this yield completes.
		timer := time.NewTimer(maintenanceGCYield)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		select {
		case <-ctx.Done():
			return
		case results <- result:
		}
	}
}

func (s *Runner) runIndexCandidateGCTenant(ctx context.Context, tenant string) (storage.IndexCandidateGCReport, error, string) {
	started := time.Now()
	config, _, err := s.Store.GetTenantConfig(ctx, tenant)
	if err != nil {
		if ctx.Err() == nil {
			s.auditError("maintenance_index_candidate_gc_failed", tenant, err, map[string]any{"phase": "tenant_config"})
		}
		return storage.IndexCandidateGCReport{}, err, ""
	}
	policy := storage.TenantConfigWithDefaults(config).Maintenance
	if policy.GCIntervalSeconds == nil || *policy.GCIntervalSeconds <= 0 || !boolPtrValue(policy.CleanupIndexOrphans, true) {
		return storage.IndexCandidateGCReport{}, nil, "disabled"
	}
	ctx, release, err := s.Store.TryAcquireMaintenanceContext(ctx, tenant)
	if err != nil {
		if ctx.Err() == nil && !errors.Is(err, storage.ErrMaintenanceBusy) {
			s.auditError("maintenance_index_candidate_gc_failed", tenant, err, map[string]any{"phase": "admission"})
		}
		return storage.IndexCandidateGCReport{}, err, ""
	}
	defer release()
	report, err := s.Store.RunIndexCandidateGC(ctx, tenant, storage.GCOptions{
		CleanupIndexOrphans: true,
		MaxDeletes:          maintenanceIndexCandidateGCMaxDeletes,
		MaxDuration:         maintenanceGCRunBudget,
	})
	if ctx.Err() == nil && (err != nil || report.Checkpoint.VisitedObjects > 0 || report.Checkpoint.Deleted > 0) {
		fields := map[string]any{
			"gc_trace_id": report.TraceID, "visited_objects": report.Checkpoint.VisitedObjects,
			"deleted_objects": report.Checkpoint.Deleted, "deferred_files": report.Checkpoint.DeferredFiles,
			"deferred_read_views": report.Checkpoint.DeferredReadViews, "deferred_root_changes": report.Checkpoint.DeferredRootChanges,
			"pending": report.Pending, "dropped": report.Dropped, "objects_by_kind": report.Checkpoint.ObjectsByKind,
			"deleted_files": report.FileChanges.DeletedFiles, "deleted_directories": report.FileChanges.DeletedDirectories,
			"active_read_views": report.ReadViews.Active, "oldest_read_view_age_seconds": report.ReadViews.OldestAgeSeconds,
			"skip_reason": report.IndexCleanupSkippedReason, "duration_ms": float64(time.Since(started)) / float64(time.Millisecond),
		}
		if err != nil {
			s.auditError("maintenance_index_candidate_gc_failed", tenant, err, fields)
		} else {
			s.auditInfo("maintenance_index_candidate_gc_completed", tenant, fields)
		}
	}
	return report, err, ""
}
