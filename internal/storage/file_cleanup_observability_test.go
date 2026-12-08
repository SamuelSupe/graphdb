package storage

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

type startupCleanupLogRecord struct {
	event  string
	level  string
	fields map[string]any
}

type startupCleanupTestLogger struct {
	mu      sync.Mutex
	records []startupCleanupLogRecord
}

func (l *startupCleanupTestLogger) Info(event string, fields map[string]any) {
	l.record("info", event, fields)
}

func (l *startupCleanupTestLogger) Error(event string, fields map[string]any) {
	l.record("error", event, fields)
}

func (l *startupCleanupTestLogger) record(level, event string, fields map[string]any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.records = append(l.records, startupCleanupLogRecord{event: event, level: level, fields: fields})
}

func (l *startupCleanupTestLogger) snapshot() []startupCleanupLogRecord {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]startupCleanupLogRecord(nil), l.records...)
}

func TestStartupCleanupLogsCountsAndPreservesData(t *testing.T) {
	root := t.TempDir()
	for _, dir := range []string{"old/nested", "keep", ".graphdb-raft/protected"} {
		if err := os.MkdirAll(filepath.Join(root, dir), 0755); err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range []string{"old/nested/.tmp-part-123", "keep/data.parquet", "keep/.tmp-business.parquet", ".graphdb-raft/protected/.tmp-part-123"} {
		if err := os.WriteFile(filepath.Join(root, name), []byte("retained payload"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	logger := &startupCleanupTestLogger{}
	files, err := OpenFileStore(root)
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	if err := cleanAbandonedObjectFiles(context.Background(), root, logger); err != nil {
		t.Fatal(err)
	}
	records := logger.snapshot()
	if len(records) < 2 || records[0].event != "startup_cleanup_started" || records[len(records)-1].event != "startup_cleanup_completed" {
		t.Fatalf("cleanup lifecycle: %+v", records)
	}
	if records[0].fields["scanned_entries"] != int64(0) {
		t.Fatal("start event was emitted after scanning")
	}
	last := records[len(records)-1]
	// Root entries are counted, but recovery namespaces are never traversed.
	for key, want := range map[string]int64{"scanned_entries": 8, "scanned_directories": 4, "deleted_files": 1, "deleted_directories": 2} {
		if got := last.fields[key]; got != want {
			t.Errorf("%s = %v, want %d", key, got, want)
		}
	}
	if last.level != "info" || last.fields["data_dir"] != root || last.fields["duration_ms"].(float64) < 0 {
		t.Fatalf("invalid summary: %+v", last)
	}
	if _, err := os.Stat(filepath.Join(root, "old")); !os.IsNotExist(err) {
		t.Fatalf("obsolete directory retained: %v", err)
	}
	for _, name := range []string{"keep/data.parquet", "keep/.tmp-business.parquet", ".graphdb-raft/protected/.tmp-part-123"} {
		data, err := os.ReadFile(filepath.Join(root, name))
		if err != nil || string(data) != "retained payload" {
			t.Fatalf("changed protected file %s: %q %v", name, data, err)
		}
	}
}

func TestStartupCleanupLogsFailure(t *testing.T) {
	root := filepath.Join(t.TempDir(), "missing")
	logger := &startupCleanupTestLogger{}
	err := cleanAbandonedObjectFiles(context.Background(), root, logger)
	if !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("changed cleanup failure: %v", err)
	}
	records := logger.snapshot()
	if len(records) != 2 || records[0].event != "startup_cleanup_started" || records[1].event != "startup_cleanup_failed" || records[1].level != "error" {
		t.Fatalf("failure logs: %+v", records)
	}
	last := records[1].fields
	if last["error"] != err.Error() || last["current_dir"] != root || last["operation"] != "open_dir" || last["deleted_files"] != int64(0) {
		t.Fatalf("missing failure context: %+v", last)
	}
}

func TestStartupCleanupHeartbeatAndShutdown(t *testing.T) {
	for _, failed := range []bool{false, true} {
		name := "completed"
		if failed {
			name = "failed"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				logger := &startupCleanupTestLogger{}
				progress := startStartupCleanupProgress("/data", logger)
				progress.setOperation("/data/tenant", "read_dir")
				progress.count(256, 2, 1, 0)
				// No walker progress while a filesystem call is blocked. Logs
				// must continue at a bounded rate with unchanged counters.
				time.Sleep(12 * time.Second)
				synctest.Wait()
				records := logger.snapshot()
				if len(records) != 3 {
					t.Fatalf("expected start and two heartbeats: %+v", records)
				}
				for i, record := range records[1:] {
					if record.event != "startup_cleanup_progress" || record.fields["current_dir"] != "/data/tenant" || record.fields["operation"] != "read_dir" || record.fields["scanned_entries"] != int64(256) || record.fields["duration_ms"] != float64((i+1)*5000) {
						t.Fatalf("invalid heartbeat: %+v", record)
					}
				}
				var err error
				if failed {
					err = errors.New("injected disk failure")
				}
				progress.finish(err)
				time.Sleep(10 * time.Second)
				synctest.Wait()
				records = logger.snapshot()
				if len(records) != 4 || records[3].event != "startup_cleanup_"+name {
					t.Fatalf("reporter did not stop after outcome: %+v", records)
				}
			})
		})
	}
}
