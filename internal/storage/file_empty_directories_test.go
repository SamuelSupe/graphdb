package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
)

const emptyDirectoryTestScope = "test/tenants"

func openEmptyDirectoryTestStore(t *testing.T, root string) *FileStore {
	t.Helper()
	files, err := OpenFileStore(root)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := files.Close(); err != nil {
			t.Error(err)
		}
	})
	return files
}

func historicalDirectory(t *testing.T, files *FileStore, key string) string {
	t.Helper()
	name := filepath.Join(files.root, filepath.FromSlash(key))
	if err := os.MkdirAll(name, 0o755); err != nil {
		t.Fatal(err)
	}
	return name
}

func finishEmptyDirectoryPass(t *testing.T, files *FileStore, budget emptyDirectoryBudget) (deleted, batches int) {
	t.Helper()
	for ; batches < 10000; batches++ {
		report, err := files.sweepEmptyDirectories(context.Background(), emptyDirectoryTestScope, budget)
		if err != nil {
			t.Fatal(err)
		}
		if report.Steps > budget.steps || report.DeletedDirectories > budget.deletes || report.ScannedEntries > budget.steps || report.Depth > emptyDirectoryMaxDepth {
			t.Fatalf("unbounded scan: %+v", report)
		}
		deleted += report.DeletedDirectories
		if report.Result == "completed" || report.Result == "idle" {
			return deleted, batches + 1
		}
	}
	t.Fatal("historical directory scan did not make progress")
	return 0, batches
}

func TestEmptyDirectoryGCBoundedAndPreservesObjects(t *testing.T) {
	ctx := context.Background()
	files := openEmptyDirectoryTestStore(t, t.TempDir())
	const base = emptyDirectoryTestScope + "/tenant-a/"
	const count = 300
	for i := range count {
		historicalDirectory(t, files, fmt.Sprintf("%sindexes/parquet/versions/v%d/fields/host/status/shards", base, i))
	}
	// Historical garbage exists without a Delete in this process, no pending
	// prune entries and no tenant metadata/manifest to drive ordinary GC.
	protected := []string{base + "wal/empty", base + "ingest/empty", base + "tasks/empty", base + "backups/empty",
		base + "control/empty", base + "indexes/.recovery/empty", ".graphdb-restore/empty", "wal/ingest/empty"}
	for _, key := range protected {
		historicalDirectory(t, files, key)
	}
	live := map[string]string{
		base + "manifest.parquet":                                          "manifest",
		base + "indexes/parquet/versions/current/catalog.parquet":          "referenced catalog",
		base + "indexes/parquet/versions/current/entities/pages/1.parquet": "live page",
		base + "snapshots/sharded/v1/entities/pages/1.parquet":             "live snapshot",
		base + "commits/1.parquet":                                         "live commit",
		base + "indexes/parquet/versions/current/.tmp-live":                "in-progress temporary file",
	}
	for key, content := range live {
		if err := files.Put(ctx, key, []byte(content)); err != nil {
			t.Fatal(err)
		}
	}
	outside := t.TempDir()
	if err := os.Mkdir(filepath.Join(outside, "empty"), 0o755); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(files.root, base+"indexes/external")
	if err := os.Symlink(outside, link); err != nil {
		t.Fatal(err)
	}
	budget := emptyDirectoryBudget{31, 3, time.Second}
	deleted, batches := finishEmptyDirectoryPass(t, files, budget)
	if deleted != count*5 || batches < count {
		t.Fatalf("deleted=%d batches=%d, want %d directories across many bounded batches", deleted, batches, count*5)
	}
	for key, content := range live {
		if data, err := files.Get(ctx, key); err != nil || string(data) != content {
			t.Fatalf("object changed: %s %q %v", key, data, err)
		}
	}
	for _, dir := range append(protected, base, base+"indexes", base+"snapshots", base+"commits") {
		if _, err := os.Stat(filepath.Join(files.root, dir)); err != nil {
			t.Fatalf("protected directory removed: %s %v", dir, err)
		}
	}
	if _, err := os.Lstat(link); err != nil {
		t.Fatalf("symlink removed: %v", err)
	}
	if _, err := os.Stat(filepath.Join(outside, "empty")); err != nil {
		t.Fatalf("followed symlink outside store: %v", err)
	}
	store := NewTenantStore(files, "test")
	metrics := inodeMetricsText(store)
	requireInodeMetric(t, metrics, fmt.Sprintf("graphdb_empty_directory_gc_deleted_directories_total %d", deleted))
	requireInodeMetric(t, metrics, "graphdb_empty_directory_gc_passes 1")
	objects, err := files.List(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	for _, object := range objects {
		if strings.Contains(object.Key, emptyDirectoryCheckpoint) {
			t.Fatal("checkpoint leaked into object listing")
		}
	}
	if err := files.Put(ctx, emptyDirectoryCheckpoint, []byte("overwrite")); err == nil {
		t.Fatal("object write accepted reserved checkpoint key")
	}
}

func TestEmptyDirectoryGCResumesAfterRestart(t *testing.T) {
	root := t.TempDir()
	files := openEmptyDirectoryTestStore(t, root)
	const base = emptyDirectoryTestScope + "/tenant-a/indexes/old"
	for i := range 180 {
		historicalDirectory(t, files, fmt.Sprintf("%s/part-%03d", base, i))
	}
	budget := emptyDirectoryBudget{25, 2, time.Second}
	var deleted int
	for deleted < 7 {
		report, err := files.sweepEmptyDirectories(context.Background(), emptyDirectoryTestScope, budget)
		if err != nil {
			t.Fatal(err)
		}
		deleted += report.DeletedDirectories
	}
	if err := files.Close(); err != nil {
		t.Fatal(err)
	}
	var state emptyDirectoryState
	data, err := os.ReadFile(filepath.Join(root, emptyDirectoryCheckpoint))
	if err != nil || json.Unmarshal(data, &state) != nil || len(state.Stack) < 3 {
		t.Fatalf("unfinished traversal not saved: %s %v", data, err)
	}
	var pending int
	for _, frame := range state.Stack {
		pending += len(frame.Pending)
	}
	if pending == 0 {
		t.Fatal("test did not checkpoint buffered directory entries")
	}
	files = openEmptyDirectoryTestStore(t, root)
	report, err := files.sweepEmptyDirectories(context.Background(), emptyDirectoryTestScope, budget)
	if err != nil || !report.Resumed || report.Steps > budget.steps {
		t.Fatalf("did not resume bounded traversal: %+v %v", report, err)
	}
	deleted += report.DeletedDirectories
	more, _ := finishEmptyDirectoryPass(t, files, budget)
	deleted += more
	// Portable replay counts names rather than Linux directory cookies. Removal
	// of earlier siblings may shift offsets; the next pass must revisit them.
	if runtime.GOOS != "linux" {
		files.emptyDirectoryGC.state.NextPass = time.Time{}
		more, _ = finishEmptyDirectoryPass(t, files, budget)
		deleted += more
	}
	if deleted != 181 {
		t.Fatalf("restart lost directory candidates: deleted=%d want=181", deleted)
	}
	if _, err := os.Stat(filepath.Join(root, base)); !os.IsNotExist(err) {
		t.Fatalf("historical subtree remains after resumed pass: %v", err)
	}
	requireInodeMetric(t, inodeMetricsText(NewTenantStore(files, "test")), "graphdb_empty_directory_gc_resumes_total 1")
}

func TestEmptyDirectoryGCCrashReplaysStaleCheckpoint(t *testing.T) {
	root := t.TempDir()
	files := openEmptyDirectoryTestStore(t, root)
	const base = emptyDirectoryTestScope + "/tenant-a/indexes/old"
	for i := range 60 {
		historicalDirectory(t, files, fmt.Sprintf("%s/%d", base, i))
	}
	budget := emptyDirectoryBudget{48, 2, time.Second}
	if _, err := files.sweepEmptyDirectories(context.Background(), emptyDirectoryTestScope, budget); err != nil {
		t.Fatal(err)
	}
	checkpoint := filepath.Join(root, emptyDirectoryCheckpoint)
	stale, err := os.ReadFile(checkpoint)
	if err != nil {
		t.Fatal(err)
	}
	finishEmptyDirectoryPass(t, files, budget)
	if err := files.Close(); err != nil {
		t.Fatal(err)
	}
	// Emulate a crash after rmdir but before the next checkpoint publication.
	if err := os.WriteFile(checkpoint, stale, 0o644); err != nil {
		t.Fatal(err)
	}
	files = openEmptyDirectoryTestStore(t, root)
	const live = base + "/new/page.parquet"
	if err := files.Put(context.Background(), live, []byte("new publication")); err != nil {
		t.Fatal(err)
	}
	finishEmptyDirectoryPass(t, files, budget)
	if data, err := files.Get(context.Background(), live); err != nil || string(data) != "new publication" {
		t.Fatalf("stale traversal changed new data: %q %v", data, err)
	}
}

func TestEmptyDirectoryGCBoundsDepthAndYieldsExpiredBudget(t *testing.T) {
	files := openEmptyDirectoryTestStore(t, t.TempDir())
	deep := historicalDirectory(t, files, emptyDirectoryTestScope+"/tenant-a/indexes/"+strings.Repeat("nested/", emptyDirectoryMaxDepth+5))
	report, err := files.sweepEmptyDirectories(context.Background(), emptyDirectoryTestScope, emptyDirectoryBudget{256, 16, time.Nanosecond})
	if err != nil || report.Steps != 0 || report.DeletedDirectories != 0 || report.Result != "paused" {
		t.Fatalf("did work beyond expired batch budget: %+v %v", report, err)
	}
	deleted, _ := finishEmptyDirectoryPass(t, files, emptyDirectoryBudget{16, 4, time.Second})
	if deleted != 0 || files.inodes.emptyDirectories.protected.Load() == 0 {
		t.Fatalf("deep traversal was not bounded: deleted=%d", deleted)
	}
	if _, err := os.Stat(deep); err != nil {
		t.Fatal(err)
	}
}

func TestEmptyDirectoryGCDoesNotBlockForegroundOrDeleteUnpublishedParent(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	files := openEmptyDirectoryTestStore(t, t.TempDir())
	key := emptyDirectoryTestScope + "/tenant-a/indexes/new/part.parquet"
	// Exercise the mkdir -> publication gap under the writer's mutation pin.
	release, err := files.beginFileMutation(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	release = sync.OnceFunc(release)
	defer release()
	filename := filepath.Join(files.root, key)
	if err := files.ensureSafeParent(filename, nil); err != nil {
		t.Fatal(err)
	}
	report, err := files.sweepEmptyDirectories(ctx, emptyDirectoryTestScope, emptyDirectoryBudget{256, 16, time.Second})
	if err != nil || report.BusyReasons["active_mutation"] != 1 || report.DeletedDirectories != 0 || report.DeferredDirectories != 1 {
		t.Fatalf("scanner waited for or deleted an unpublished parent: %+v %v", report, err)
	}
	// A queued ALL-permit waiter would prevent both these independent calls.
	if err := files.Put(ctx, "foreground/value", []byte("acknowledged")); err != nil {
		t.Fatalf("foreground write blocked by optional cleanup: %v", err)
	}
	if data, err := files.Get(ctx, "foreground/value"); err != nil || string(data) != "acknowledged" {
		t.Fatalf("foreground read blocked by optional cleanup: %q %v", data, err)
	}
	if err := writeFileAtomic(filename, []byte("published")); err != nil {
		t.Fatalf("writer parent disappeared: %v", err)
	}
	release()
	finishEmptyDirectoryPass(t, files, emptyDirectoryBudget{64, 8, time.Second})
	if data, err := files.Get(ctx, key); err != nil || string(data) != "published" {
		t.Fatalf("published object changed: %q %v", data, err)
	}
}

func TestEmptyDirectoryGCDefersPendingPublicationAndRestore(t *testing.T) {
	for _, kind := range []string{"pending_batch_sync", "pending_mkdir_sync", "directory_change"} {
		t.Run(kind, func(t *testing.T) {
			files := openEmptyDirectoryTestStore(t, t.TempDir())
			key := emptyDirectoryTestScope + "/tenant-a/indexes/old"
			filename := historicalDirectory(t, files, key)
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			var release func()
			switch kind {
			case "pending_batch_sync":
				files.runtime.pendingDirectories.mark(filename)
				release = func() { clearTestPendingDir(&files.runtime.pendingDirectories, filename) }
			case "pending_mkdir_sync":
				files.pendingDirectorySync.Store(&filename)
				release = func() { files.pendingDirectorySync.Store(nil) }
			case "directory_change":
				// Start a partial traversal first, then freeze its subtree. The
				// scanner must not retain a scan pin between batches.
				if _, err := files.sweepEmptyDirectories(ctx, emptyDirectoryTestScope, emptyDirectoryBudget{2, 1, time.Second}); err != nil {
					t.Fatal(err)
				}
				var err error
				release, err = files.beginDirectoryChange(ctx, emptyDirectoryTestScope+"/tenant-a")
				if err != nil {
					t.Fatalf("scanner pinned directory replacement: %v", err)
				}
			}
			release = sync.OnceFunc(release)
			defer release()
			report, err := files.sweepEmptyDirectories(ctx, emptyDirectoryTestScope, emptyDirectoryBudget{256, 16, time.Second})
			if err != nil || report.BusyReasons[kind] != 1 || report.DeferredDirectories != 1 || report.DeletedDirectories != 0 {
				t.Fatalf("did not yield to %s: %+v %v", kind, report, err)
			}
			if _, err := os.Stat(filename); err != nil {
				t.Fatal("removed protected pending directory", err)
			}
			release()
			// Local conflicts advance the cursor; retry them on the next pass.
			files.emptyDirectoryGC.state.NextPass = time.Time{}
			deleted, _ := finishEmptyDirectoryPass(t, files, emptyDirectoryBudget{64, 8, time.Second})
			if deleted != 1 {
				t.Fatalf("did not retry %s after release: deleted=%d", kind, deleted)
			}
		})
	}
}

func TestEmptyDirectoryGCRechecksReplacementAndSymlinks(t *testing.T) {
	for _, replacement := range []string{"directory", "symlink", "file"} {
		t.Run(replacement, func(t *testing.T) {
			files := openEmptyDirectoryTestStore(t, t.TempDir())
			const key = emptyDirectoryTestScope + "/tenant-a/indexes/old"
			name := historicalDirectory(t, files, key)
			ctx := context.Background()
			// A one-step budget pauses after opening the target, before rmdir.
			for {
				report, err := files.sweepEmptyDirectories(ctx, emptyDirectoryTestScope, emptyDirectoryBudget{1, 1, time.Second})
				if err != nil || report.DeletedDirectories != 0 || report.Result == "completed" {
					t.Fatalf("failed to pause before rmdir: %+v %v", report, err)
				}
				frames := files.emptyDirectoryGC.state.Stack
				if frame := frames[len(frames)-1]; frame.Key == key && frame.file != nil {
					break
				}
			}
			// Keep the old inode alive, as directory publication does, so the
			// replacement cannot accidentally reuse the same inode in this test.
			if err := os.Rename(name, filepath.Join(files.root, "retired")); err != nil {
				t.Fatal(err)
			}
			switch replacement {
			case "directory":
				if err := os.Mkdir(name, 0o755); err != nil {
					t.Fatal(err)
				}
			case "symlink":
				if err := os.Symlink(t.TempDir(), name); err != nil {
					t.Fatal(err)
				}
			case "file":
				if err := os.WriteFile(name, []byte("valid object"), 0o644); err != nil {
					t.Fatal(err)
				}
			}
			finishEmptyDirectoryPass(t, files, emptyDirectoryBudget{64, 8, time.Second})
			if _, err := os.Lstat(name); err != nil {
				t.Fatalf("removed replacement %s using stale checkpoint: %v", replacement, err)
			}
		})
	}
}

func TestEmptyDirectoryGCRunsUnderInodeBackpressure(t *testing.T) {
	recorder := installStorageSpanRecorder(t)
	files := openEmptyDirectoryTestStore(t, t.TempDir())
	historicalDirectory(t, files, emptyDirectoryTestScope+"/tenant-a/indexes/old/empty")
	if err := files.ConfigureDiskSpace(DiskSpacePolicy{MinFreeInodes: 128}); err != nil {
		t.Fatal(err)
	}
	files.diskProbe = func(string) (DiskSpaceStatus, error) {
		return DiskSpaceStatus{AvailableBytes: 1 << 30, TotalInodes: 10000, AvailableInodes: 100, InodesKnown: true}, nil
	}
	store := NewTenantStore(files, "test")
	assertBackpressureReason(t, store.CheckWriteDiskSpace(context.Background(), 0), "disk_inodes_low")
	deleted, _ := finishEmptyDirectoryPass(t, files, emptyDirectoryBudget{64, 8, time.Second})
	if deleted != 2 {
		t.Fatalf("backpressure blocked inode reclamation: deleted=%d", deleted)
	}
	span := requireStorageSpan(t, recorder.Ended(), "graphdb.storage.gc.empty_directories")
	assertStorageSpanAttribute(t, span, "graphdb.empty_directory_gc.result", "completed")
	assertStorageSpanAttribute(t, span, "graphdb.empty_directory_gc.deleted_directories", int64(2))
}

func TestEmptyDirectoryGCRejectsUnsafeCheckpoint(t *testing.T) {
	for _, kind := range []string{"outside_scope", "parent_name", "nil_frame", "oversized", "symlink"} {
		t.Run(kind, func(t *testing.T) {
			root := t.TempDir()
			files := openEmptyDirectoryTestStore(t, root)
			const key = emptyDirectoryTestScope + "/tenant-a/indexes/old"
			name := historicalDirectory(t, files, key)
			checkpoint := filepath.Join(root, emptyDirectoryCheckpoint)
			state := emptyDirectoryState{Version: 1, Platform: runtime.GOOS, Scope: emptyDirectoryTestScope,
				Stack: []*emptyDirectoryFrame{{Key: emptyDirectoryTestScope}}}
			switch kind {
			case "outside_scope":
				state.Stack[0].Key = "../outside"
			case "parent_name":
				state.Stack[0].Pending = []string{"../outside"}
			case "nil_frame":
				state.Stack[0] = nil
			}
			data, _ := json.Marshal(state)
			if kind == "oversized" {
				data = make([]byte, emptyDirectoryStateBytes+1)
			}
			if kind == "symlink" {
				if err := os.Symlink(name, checkpoint); err != nil {
					t.Fatal(err)
				}
			} else if err := os.WriteFile(checkpoint, data, 0o644); err != nil {
				t.Fatal(err)
			}
			if report, err := NewTenantStore(files, "test").RunEmptyDirectoryGC(context.Background()); err == nil || report.DeletedDirectories != 0 {
				t.Fatalf("unsafe checkpoint accepted: %+v %v", report, err)
			}
			if _, err := os.Stat(name); err != nil {
				t.Fatalf("invalid checkpoint altered data: %v", err)
			}
			if err := files.Put(context.Background(), "foreground/value", []byte("live")); err != nil {
				t.Fatalf("advisory checkpoint blocked ordinary writes: %v", err)
			}
		})
	}
}

func TestEmptyDirectoryGCCanceledDisabledAndClosed(t *testing.T) {
	files := openEmptyDirectoryTestStore(t, t.TempDir())
	store := NewTenantStore(files, "test")
	name := historicalDirectory(t, files, emptyDirectoryTestScope+"/tenant-a/indexes/old")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := store.RunEmptyDirectoryGC(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	store.ReplicationMode = true
	if report, err := store.RunEmptyDirectoryGC(context.Background()); err != nil || report.Result != "disabled" {
		t.Fatalf("replicated cleanup: %+v %v", report, err)
	}
	store.ReplicationMode = false
	if report, err := NewTenantStore(NewMemoryStore(), "test").RunEmptyDirectoryGC(context.Background()); err != nil || report.Result != "disabled" {
		t.Fatalf("nonlocal cleanup: %+v %v", report, err)
	}
	if _, err := os.Stat(name); err != nil {
		t.Fatal(err)
	}
	if err := files.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := store.RunEmptyDirectoryGC(context.Background()); !errors.Is(err, ErrFileStoreClosed) {
		t.Fatal(err)
	}
}

func TestEmptyDirectoryGCProtectsRaftData(t *testing.T) {
	files := openEmptyDirectoryTestStore(t, t.TempDir())
	name := historicalDirectory(t, files, emptyDirectoryTestScope+"/tenant-a/indexes/old")
	historicalDirectory(t, files, ".graphdb-raft")
	report, err := NewTenantStore(files, "test").RunEmptyDirectoryGC(context.Background())
	if !errors.Is(err, ErrRaftDataDirectory) || report.DeletedDirectories != 0 {
		t.Fatalf("unsafe standalone cleanup: %+v %v", report, err)
	}
	if _, err := os.Stat(name); err != nil {
		t.Fatal(err)
	}
}

func TestEmptyDirectoryGCConcurrentCommitsAndLoads(t *testing.T) {
	files := openEmptyDirectoryTestStore(t, t.TempDir())
	store := NewTenantStore(files, "test")
	t.Cleanup(func() { _ = store.ShutdownTasks(context.Background()) })
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if _, err := store.InitTenant(ctx, "tenant-a"); err != nil {
		t.Fatal(err)
	}
	for i := range 40 {
		historicalDirectory(t, files, fmt.Sprintf("%s/tenant-a/indexes/old/part%d", emptyDirectoryTestScope, i))
	}
	done := make(chan error, 1)
	go func() {
		for ctx.Err() == nil {
			report, err := store.RunEmptyDirectoryGC(ctx)
			if err != nil {
				done <- err
				return
			}
			if report.Result == "completed" {
				done <- nil
				return
			}
			time.Sleep(time.Millisecond)
		}
		done <- ctx.Err()
	}()
	for i := range 8 {
		_, err := store.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: fmt.Sprintf("host:%d", i), Kind: "host"}}}, CommitOptions{})
		if err != nil {
			t.Fatal(err)
		}
		g, manifest, err := store.Load(ctx, "tenant-a")
		if err != nil || g.Entities.Len() != i+1 || manifest.Version != int64(i+1) {
			t.Fatalf("online commit/load changed: version=%d err=%v", manifest.Version, err)
		}
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func clearTestPendingDir(barrier *directorySyncBarrier, dir string) {
	barrier.mu.Lock()
	defer barrier.mu.Unlock()
	delete(barrier.dirs, dir)
}
