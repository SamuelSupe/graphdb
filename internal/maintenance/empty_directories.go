package maintenance

import (
	"context"
	"errors"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/storage"
)

// Each worker owns disjoint tenants, independent of slow object listing and the GC task pool.
// Store shutdown cancels it; batches never enqueue a global exclusive waiter.
func (s *Runner) runEmptyDirectoryGC(ctx context.Context, worker, workers int) {
	timer := time.NewTimer(s.EmptyDirectoryGCInterval)
	defer timer.Stop()
	logged := time.Now()
	var entries, directories, deleted, busy int
	var deferred int
	busyReasons := make(map[string]int)
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		report, err := s.Store.RunEmptyDirectoryGCWorker(ctx, worker, workers)
		if ctx.Err() != nil || errors.Is(err, storage.ErrFileStoreClosed) || report.Result == "disabled" {
			return
		}
		entries += report.ScannedEntries
		directories += report.VisitedDirectories
		deleted += report.DeletedDirectories
		deferred += report.DeferredDirectories
		if len(report.BusyReasons) != 0 {
			busy++
		}
		for reason, count := range report.BusyReasons {
			busyReasons[reason] += count
		}
		if err != nil || report.Result == "completed" || (report.Result != "idle" && time.Since(logged) >= 30*time.Second) {
			fields := map[string]any{"result": report.Result, "worker": worker, "workers": workers, "scanned_entries": entries,
				"visited_directories": directories, "deleted_directories": deleted, "busy_batches": busy,
				"depth": report.Depth, "passes": report.Passes, "cursor": report.Cursor,
				"busy_reason": report.BusyReason, "busy_cursor": report.BusyCursor,
				"busy_reasons": busyReasons, "deferred_directories": deferred,
				"batch_duration_ms": report.DurationMS, "gc_trace_id": report.TraceID}
			event := "maintenance_empty_directory_gc_progress"
			if report.Result == "completed" {
				event = "maintenance_empty_directory_gc_completed"
			} else if err != nil {
				event = "maintenance_empty_directory_gc_failed"
			}
			s.auditError(event, "", err, fields)
			logged = time.Now()
			entries, directories, deleted, busy = 0, 0, 0, 0
			deferred, busyReasons = 0, make(map[string]int)
		}
		delay := s.EmptyDirectoryGCInterval
		if err != nil {
			delay = max(delay, 5*time.Second)
		}
		timer.Reset(delay)
	}
}
