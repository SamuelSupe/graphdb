package maintenance

import (
	"context"
	"errors"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/storage"
)

// One low-duty worker, independent of slow object listing and the GC task pool.
// Store shutdown cancels it; batches never enqueue a global exclusive waiter.
func (s *Runner) runEmptyDirectoryGC(ctx context.Context) {
	timer := time.NewTimer(s.EmptyDirectoryGCInterval)
	defer timer.Stop()
	logged := time.Now()
	var entries, directories, deleted, busy int
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		report, err := s.Store.RunEmptyDirectoryGC(ctx)
		if ctx.Err() != nil || errors.Is(err, storage.ErrFileStoreClosed) || report.Result == "disabled" {
			return
		}
		entries += report.ScannedEntries
		directories += report.VisitedDirectories
		deleted += report.DeletedDirectories
		if report.Result == "busy" {
			busy++
		}
		if err != nil || report.Result == "completed" || (report.Result != "idle" && time.Since(logged) >= 30*time.Second) {
			fields := map[string]any{"result": report.Result, "scanned_entries": entries,
				"visited_directories": directories, "deleted_directories": deleted, "busy_batches": busy,
				"depth": report.Depth, "passes": report.Passes, "cursor": report.Cursor,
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
		}
		delay := s.EmptyDirectoryGCInterval
		if err != nil {
			delay = max(delay, 5*time.Second)
		}
		timer.Reset(delay)
	}
}
