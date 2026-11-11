package storage

import (
	"fmt"
	"io"
	"sync/atomic"
)

var emptyDirectoryResults = [...]string{"paused", "busy", "completed", "idle", "canceled", "error", "disabled"}
var emptyDirectoryBusyReasons = [...]string{"scanner_running", "io_gate", "directory_change", "active_mutation", "pending_batch_sync", "pending_mkdir_sync", "directory_prune", "filesystem_busy"}

type emptyDirectoryMetrics struct {
	runs      [len(emptyDirectoryResults)]atomic.Uint64
	busy      [len(emptyDirectoryBusyReasons)]atomic.Uint64
	deferred  atomic.Uint64
	entries   atomic.Uint64
	visited   atomic.Uint64
	deleted   atomic.Uint64
	protected atomic.Uint64
	resumed   atomic.Uint64
	depth     atomic.Int64
	passes    atomic.Uint64
}

func (s *FileStore) recordEmptyDirectorySweep(report EmptyDirectoryGCReport) {
	m := &s.inodes.emptyDirectories
	for i, result := range emptyDirectoryResults {
		if report.Result == result {
			m.runs[i].Add(1)
		}
	}
	for i, reason := range emptyDirectoryBusyReasons {
		m.busy[i].Add(uint64(report.BusyReasons[reason]))
	}
	m.deferred.Add(uint64(report.DeferredDirectories))
	m.entries.Add(uint64(report.ScannedEntries))
	m.visited.Add(uint64(report.VisitedDirectories))
	m.deleted.Add(uint64(report.DeletedDirectories))
	m.protected.Add(uint64(report.Protected))
	if report.Resumed {
		m.resumed.Add(1)
	}
	// A concurrent TryLock miss must not overwrite the running scanner's state.
	if report.Steps != 0 || report.Result == "idle" || report.Result == "completed" {
		m.depth.Store(int64(report.Depth))
		m.passes.Store(report.Passes)
	}
}

func (m *emptyDirectoryMetrics) write(w io.Writer) {
	fmt.Fprint(w, "# HELP graphdb_empty_directory_gc_busy_total Cleanup conflicts by reason, including directories deferred within a batch.\n# TYPE graphdb_empty_directory_gc_busy_total counter\n")
	for i, reason := range emptyDirectoryBusyReasons {
		fmt.Fprintf(w, "graphdb_empty_directory_gc_busy_total{reason=%q} %d\n", reason, m.busy[i].Load())
	}
	fmt.Fprint(w, "# HELP graphdb_empty_directory_gc_batches_total Bounded historical directory scan batches by outcome.\n# TYPE graphdb_empty_directory_gc_batches_total counter\n")
	for i, result := range emptyDirectoryResults {
		fmt.Fprintf(w, "graphdb_empty_directory_gc_batches_total{outcome=%q} %d\n", result, m.runs[i].Load())
	}
	for _, v := range []struct {
		name, help, typ string
		value           uint64
	}{
		{"scanned_entries_total", "Directory entries examined, including files; repeated visits count again.", "counter", m.entries.Load()},
		{"visited_directories_total", "Directories opened for historical cleanup; not unique directory inventory.", "counter", m.visited.Load()},
		{"deleted_directories_total", "Successful historical empty-directory rmdir calls.", "counter", m.deleted.Load()},
		{"protected_entries_total", "Entries skipped by namespace, symlink, filesystem or depth protection.", "counter", m.protected.Load()},
		{"resumes_total", "Checkpoints loaded with unfinished directory traversal.", "counter", m.resumed.Load()},
		{"deferred_directories_total", "Busy directories retained for a later pass; not unique directory inventory.", "counter", m.deferred.Load()},
		{"depth", "Current bounded traversal stack depth.", "gauge", uint64(m.depth.Load())},
		{"passes", "Completed directory passes, including passes restored from checkpoint.", "gauge", m.passes.Load()},
	} {
		fmt.Fprintf(w, "# HELP graphdb_empty_directory_gc_%s %s\n# TYPE graphdb_empty_directory_gc_%s %s\ngraphdb_empty_directory_gc_%s %d\n", v.name, v.help, v.name, v.typ, v.name, v.value)
	}
}
