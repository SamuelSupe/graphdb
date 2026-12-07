package storage

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestFileStoreOpenDefersHistoricalCleanup(t *testing.T) {
	root := t.TempDir()
	garbage := filepath.Join(root, "graphdb/tenants/tenant-a/indexes/parquet/versions/v1/empty")
	if err := os.MkdirAll(garbage, 0755); err != nil {
		t.Fatal(err)
	}
	temp := filepath.Join(garbage, ".tmp-part-123")
	if err := os.WriteFile(temp, []byte("abandoned"), 0600); err != nil {
		t.Fatal(err)
	}
	logger := &startupCleanupTestLogger{}
	files, err := OpenFileStoreWithStartupLogger(root, logger)
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	if _, err := os.Stat(temp); err != nil {
		t.Fatalf("ordinary startup cleaned historical files: %v", err)
	}
	if records := logger.snapshot(); len(records) != 1 || records[0].event != "startup_cleanup_skipped" || records[0].fields["reason"] != "offline_maintenance" {
		t.Fatalf("startup did not report deferred cleanup: %+v", records)
	}
	if err := CleanupFileStore(context.Background(), root, nil); !errors.Is(err, ErrDataDirectoryLocked) {
		t.Fatalf("cleanup accepted a live data directory: %v", err)
	}
	if err := files.Put(context.Background(), "graphdb/retained.parquet", []byte("data")); err != nil {
		t.Fatal(err)
	}
	objects, _, err := files.ListPage(context.Background(), "graphdb/", "", 100)
	if err != nil || len(objects) != 1 || objects[0].Key != "graphdb/retained.parquet" {
		t.Fatalf("deferred temporary files leaked into object listings: %+v %v", objects, err)
	}
	if err := files.Close(); err != nil {
		t.Fatal(err)
	}
	logger = &startupCleanupTestLogger{}
	if err := CleanupFileStore(context.Background(), root, logger); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(garbage); !os.IsNotExist(err) {
		t.Fatalf("explicit maintenance retained garbage: %v", err)
	}
	if data, err := os.ReadFile(filepath.Join(root, "graphdb/retained.parquet")); err != nil || string(data) != "data" {
		t.Fatalf("maintenance changed retained data: %q %v", data, err)
	}
	records := logger.snapshot()
	last := records[len(records)-1]
	if last.event != "startup_cleanup_completed" || last.fields["deleted_files"] != int64(1) || last.fields["deleted_directories"].(int64) == 0 {
		t.Fatalf("missing maintenance outcome: %+v", records)
	}
	reopened, err := OpenFileStore(root)
	if err != nil {
		t.Fatalf("maintenance retained ownership lock: %v", err)
	}
	reopened.Close()
}

func TestFileStoreOpenDoesNotWalkObjectTree(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "graphdb", "unreadable-history")
	if err := os.MkdirAll(dir, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dir, 0); err != nil {
		t.Fatal(err)
	}
	defer os.Chmod(dir, 0755)
	if _, err := os.ReadDir(dir); !os.IsPermission(err) {
		t.Skip("test requires directory permission enforcement")
	}
	files, err := OpenFileStore(root)
	if err != nil {
		t.Fatalf("startup traversed unrelated historical directories: %v", err)
	}
	files.Close()
	// The explicit maintenance path must still visit the tree and report I/O
	// errors, proving the fixture really would have blocked the old startup.
	if err := CleanupFileStore(context.Background(), root, nil); !errors.Is(err, os.ErrPermission) {
		t.Fatalf("maintenance skipped the historical tree: %v", err)
	}
}

func TestFileStoreOpenStillRejectsIncompleteRecovery(t *testing.T) {
	for _, tc := range []struct{ name, path, want string }{
		{"runtime", ".graphdb-runtime-restore.json", "runtime restore is incomplete"},
		{"tenant", fileRestoreDirectory + "/restore-bad/journal.json", "recover local restore"},
		{"replication", replicationDirectory + "/pending.db", "recover replicated application"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			journal := filepath.Join(root, tc.path)
			if err := os.MkdirAll(filepath.Dir(journal), 0755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(journal, []byte("corrupt recovery state"), 0600); err != nil {
				t.Fatal(err)
			}
			temp := filepath.Join(root, ".tmp-part-123")
			if err := os.WriteFile(temp, []byte("abandoned"), 0600); err != nil {
				t.Fatal(err)
			}
			files, err := OpenFileStore(root)
			if files != nil {
				files.Close()
			}
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("startup bypassed required recovery: %v", err)
			}
			if err := CleanupFileStore(context.Background(), root, nil); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("cleanup bypassed required recovery: %v", err)
			}
			if data, err := os.ReadFile(journal); err != nil || string(data) != "corrupt recovery state" {
				t.Fatalf("failed recovery discarded evidence: %q %v", data, err)
			}
			if _, err := os.Stat(temp); err != nil {
				t.Fatalf("cleanup ran before recovery succeeded: %v", err)
			}
			// A failure must release the lock so the explicit recovery tool can
			// continue. Only this dedicated opener may bypass runtime restore.
			recovery, err := OpenFileStoreForRecovery(root)
			if err != nil {
				t.Fatal(err)
			}
			recovery.Close()
		})
	}
}

type cancelCleanupLogger struct {
	startupCleanupTestLogger
	onStart func()
}

func (l *cancelCleanupLogger) Info(event string, fields map[string]any) {
	l.startupCleanupTestLogger.Info(event, fields)
	if event == "startup_cleanup_started" {
		l.onStart()
	}
}

func TestFileStoreCleanupCancellationReleasesOwnership(t *testing.T) {
	root := t.TempDir()
	temp := filepath.Join(root, ".tmp-part-123")
	if err := os.WriteFile(temp, []byte("abandoned"), 0600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	logger := &cancelCleanupLogger{onStart: func() {
		files, err := OpenFileStore(root)
		if files != nil {
			files.Close()
		}
		if !errors.Is(err, ErrDataDirectoryLocked) {
			t.Errorf("maintenance did not hold exclusive ownership: %v", err)
		}
		cancel()
	}}
	if err := CleanupFileStore(ctx, root, logger); !errors.Is(err, context.Canceled) {
		t.Fatalf("cleanup ignored cancellation: %v", err)
	}
	records := logger.snapshot()
	if last := records[len(records)-1]; last.event != "startup_cleanup_failed" || last.fields["error"] != context.Canceled.Error() {
		t.Fatalf("missing canceled outcome: %+v", last)
	}
	if _, err := os.Stat(temp); err != nil {
		t.Fatalf("canceled scan continued deleting: %v", err)
	}
	files, err := OpenFileStore(root)
	if err != nil {
		t.Fatal(err)
	}
	files.Close()
}

func TestFileStoreCleanupRejectsRaftDirectory(t *testing.T) {
	root := t.TempDir()
	if err := os.Mkdir(filepath.Join(root, ".graphdb-raft"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := CleanupFileStore(context.Background(), root, nil); !errors.Is(err, ErrRaftDataDirectory) {
		t.Fatalf("offline standalone cleanup accepted Raft storage: %v", err)
	}
}
