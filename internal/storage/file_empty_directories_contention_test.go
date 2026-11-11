package storage

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestEmptyDirectoryGCIgnoresUnrelatedGlobalActivity(t *testing.T) {
	for _, kind := range []string{"reader", "publication", "mkdir"} {
		t.Run(kind, func(t *testing.T) {
			files := openEmptyDirectoryTestStore(t, t.TempDir())
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			if err := files.Put(ctx, "foreground/value", []byte("live")); err != nil {
				t.Fatal(err)
			}
			old := historicalDirectory(t, files, emptyDirectoryTestScope+"/tenant-a/indexes/old/empty")
			var release func()
			switch kind {
			case "reader":
				var err error
				release, err = files.beginOperation(ctx, "foreground/value")
				if err != nil {
					t.Fatal(err)
				}
			case "publication":
				files.runtime.publicationMu.Lock()
				release = files.runtime.publicationMu.Unlock
			case "mkdir":
				files.directoryMu.Lock()
				release = files.directoryMu.Unlock
			}
			defer release()
			report, err := files.sweepEmptyDirectories(ctx, emptyDirectoryTestScope, emptyDirectoryBudget{256, 16, time.Second})
			if err != nil || report.Result != "completed" || report.DeletedDirectories != 2 || len(report.BusyReasons) != 0 {
				t.Fatalf("unrelated %s blocked historical cleanup: %+v %v", kind, report, err)
			}
			if _, err := os.Stat(old); !os.IsNotExist(err) {
				t.Fatalf("historical garbage remains: %v", err)
			}
			if data, err := files.Get(ctx, "foreground/value"); err != nil || string(data) != "live" {
				t.Fatalf("cleanup affected foreground data: %q %v", data, err)
			}
		})
	}
}

type emptyDirectoryBlockingReader struct {
	entered chan struct{}
	resume  chan struct{}
	reader  io.Reader
	once    sync.Once
}

func (r *emptyDirectoryBlockingReader) Read(p []byte) (int, error) {
	r.once.Do(func() { close(r.entered); <-r.resume })
	return r.reader.Read(p)
}

func TestEmptyDirectoryGCHotWriterDoesNotStarveOtherDirectories(t *testing.T) {
	files := openEmptyDirectoryTestStore(t, t.TempDir())
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	key := emptyDirectoryTestScope + "/tenant-a/indexes/active/part.parquet"
	r := &emptyDirectoryBlockingReader{entered: make(chan struct{}), resume: make(chan struct{}), reader: strings.NewReader("new publication")}
	resume := sync.OnceFunc(func() { close(r.resume) })
	defer resume()
	written := make(chan error, 1)
	go func() { written <- files.putReader(ctx, key, r) }()
	select {
	case <-r.entered:
	case <-ctx.Done():
		t.Fatal("writer did not reach its temporary file")
	}
	// Both another version in this tenant and another tenant must progress.
	for _, dir := range []string{"tenant-a/indexes/old", "tenant-b/indexes/old"} {
		historicalDirectory(t, files, emptyDirectoryTestScope+"/"+dir)
	}
	report, err := files.sweepEmptyDirectories(ctx, emptyDirectoryTestScope, emptyDirectoryBudget{256, 16, time.Second})
	if err != nil || report.Result != "completed" || report.DeletedDirectories != 2 || report.BusyReasons["active_mutation"] != 1 || report.DeferredDirectories != 1 {
		t.Fatalf("hot writer pinned the sweep: %+v %v", report, err)
	}
	if err := files.Put(ctx, "foreground/value", []byte("acknowledged")); err != nil {
		t.Fatalf("cleanup queued ahead of an unrelated write: %v", err)
	}
	resume()
	select {
	case err := <-written:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("writer did not resume")
	}
	files.emptyDirectoryGC.state.NextPass = time.Time{}
	finishEmptyDirectoryPass(t, files, emptyDirectoryBudget{32, 4, time.Second})
	if data, err := files.Get(ctx, key); err != nil || string(data) != "new publication" {
		t.Fatalf("cleanup damaged the in-flight publication: %q %v", data, err)
	}
	assertNoDirectoryMutationPins(t, files)
}

func TestEmptyDirectoryGCPreservesRealBatchDeleteBarrier(t *testing.T) {
	recorder := installStorageSpanRecorder(t)
	files := openEmptyDirectoryTestStore(t, t.TempDir())
	ctx := context.Background()
	key := emptyDirectoryTestScope + "/tenant-a/indexes/pending/part.parquet"
	if err := files.Put(ctx, key, []byte("obsolete")); err != nil {
		t.Fatal(err)
	}
	batch := context.WithValue(ctx, fileBatchKey{}, files)
	if err := files.Delete(batch, key); err != nil {
		t.Fatal(err)
	}
	parent := filepath.Dir(filepath.Join(files.root, key))
	historicalDirectory(t, files, emptyDirectoryTestScope+"/tenant-a/indexes/unrelated")
	// A slow barrier no longer holds the scanner's global exclusion, but its
	// exact pending directory must remain available for the mandatory fsync.
	files.runtime.publicationMu.Lock()
	release := sync.OnceFunc(files.runtime.publicationMu.Unlock)
	defer release()
	report, err := files.sweepEmptyDirectories(ctx, emptyDirectoryTestScope, emptyDirectoryBudget{256, 16, time.Second})
	if err != nil || report.DeletedDirectories != 1 || report.BusyReasons["pending_batch_sync"] != 1 || report.DeferredDirectories != 1 {
		t.Fatalf("incorrect batch barrier scope: %+v %v", report, err)
	}
	if _, err := os.Stat(parent); err != nil {
		t.Fatalf("deleted pending fsync directory: %v", err)
	}
	requireInodeMetric(t, inodeMetricsText(NewTenantStore(files, "test")), `graphdb_empty_directory_gc_busy_total{reason="pending_batch_sync"} 1`)
	span := requireStorageSpan(t, recorder.Ended(), "graphdb.storage.gc.empty_directories")
	assertStorageSpanAttribute(t, span, "graphdb.empty_directory_gc.busy_reason", "pending_batch_sync")
	assertStorageSpanAttribute(t, span, "graphdb.empty_directory_gc.busy.pending_batch_sync", int64(1))
	release()
	if err := files.syncPendingDirectories(); err != nil {
		t.Fatal("cleanup broke mandatory durability barrier", err)
	}
	files.emptyDirectoryGC.state.NextPass = time.Time{}
	deleted, _ := finishEmptyDirectoryPass(t, files, emptyDirectoryBudget{32, 4, time.Second})
	if deleted != 1 {
		t.Fatalf("did not revisit deferred directory: deleted=%d", deleted)
	}
}

func TestEmptyDirectoryGCPruneOnlyWaitsOverlappingMutations(t *testing.T) {
	files := openEmptyDirectoryTestStore(t, t.TempDir())
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	const dir = emptyDirectoryTestScope + "/tenant-a/indexes/old"
	historicalDirectory(t, files, dir)
	unlock, err := files.lockDirectoryIO(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer unlock()
	prune, reason := files.tryBeginDirectoryPrune(dir)
	if reason != "" {
		t.Fatal(reason)
	}
	prune = sync.OnceFunc(prune)
	defer prune()
	// The common prefix "old" must not lock the sibling "older".
	sibling := emptyDirectoryTestScope + "/tenant-a/indexes/older/value"
	if err := files.Put(ctx, sibling, []byte("live")); err != nil {
		t.Fatal("scoped prune blocked sibling write", err)
	}
	if data, err := files.Get(ctx, sibling); err != nil || string(data) != "live" {
		t.Fatalf("scoped prune blocked read: %q %v", data, err)
	}
	for _, kind := range []string{"put", "delete", "stream"} {
		t.Run(kind, func(t *testing.T) {
			bounded, stop := context.WithTimeout(ctx, 20*time.Millisecond)
			defer stop()
			var err error
			key := dir + "/nested/object"
			switch kind {
			case "put":
				err = files.Put(bounded, key, []byte("value"))
			case "delete":
				err = files.Delete(bounded, key)
			case "stream":
				err = files.putReader(bounded, key, strings.NewReader("value"))
			}
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("mutation bypassed prune guard or ignored cancellation: %v", err)
			}
			assertNoDirectoryMutationPins(t, files)
		})
	}
	prune()
	if err := files.Put(ctx, dir+"/nested/object", []byte("after prune")); err != nil {
		t.Fatal("mutation remained blocked after prune", err)
	}
	assertNoDirectoryMutationPins(t, files)
}

func TestEmptyDirectoryGCFrozenTenantDoesNotFreezeSiblings(t *testing.T) {
	files := openEmptyDirectoryTestStore(t, t.TempDir())
	ctx := context.Background()
	for _, tenant := range []string{"tenant-a", "tenant-b"} {
		historicalDirectory(t, files, emptyDirectoryTestScope+"/"+tenant+"/indexes/old")
	}
	release, err := files.beginDirectoryChange(ctx, emptyDirectoryTestScope+"/tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	release = sync.OnceFunc(release)
	defer release()
	report, err := files.sweepEmptyDirectories(ctx, emptyDirectoryTestScope, emptyDirectoryBudget{256, 16, time.Second})
	if err != nil || report.Result != "completed" || report.DeletedDirectories != 1 || report.BusyReasons["directory_change"] != 1 {
		t.Fatalf("directory change froze unrelated tenants: %+v %v", report, err)
	}
	if err := files.Put(ctx, emptyDirectoryTestScope+"/tenant-b/indexes/live/part", []byte("live")); err != nil {
		t.Fatal(err)
	}
	release()
	files.emptyDirectoryGC.state.NextPass = time.Time{}
	deleted, _ := finishEmptyDirectoryPass(t, files, emptyDirectoryBudget{32, 4, time.Second})
	if deleted != 1 {
		t.Fatalf("previously frozen subtree not revisited: %d", deleted)
	}
}

func TestEmptyDirectoryGCDistinguishesGlobalBusyReasons(t *testing.T) {
	for _, reason := range []string{"scanner_running", "io_gate"} {
		t.Run(reason, func(t *testing.T) {
			files := openEmptyDirectoryTestStore(t, t.TempDir())
			historicalDirectory(t, files, emptyDirectoryTestScope+"/tenant-a/indexes/old")
			var release func()
			if reason == "scanner_running" {
				files.emptyDirectoryGC.mu.Lock()
				release = files.emptyDirectoryGC.mu.Unlock
			} else {
				var err error
				release, err = files.lockDirectoryIOWeight(context.Background(), directoryIOCapacity)
				if err != nil {
					t.Fatal(err)
				}
			}
			release = sync.OnceFunc(release)
			defer release()
			report, err := files.sweepEmptyDirectories(context.Background(), emptyDirectoryTestScope, emptyDirectoryBudget{256, 16, time.Second})
			if err != nil || report.Result != "busy" || report.BusyReason != reason || report.BusyReasons[reason] != 1 || report.DeferredDirectories != 0 {
				t.Fatalf("incorrect global busy classification: %+v %v", report, err)
			}
			release()
			deleted, _ := finishEmptyDirectoryPass(t, files, emptyDirectoryBudget{32, 4, time.Second})
			if deleted != 1 {
				t.Fatalf("global busy lost cursor: %d", deleted)
			}
		})
	}
}

func assertNoDirectoryMutationPins(t *testing.T, files *FileStore) {
	t.Helper()
	files.runtime.mu.Lock()
	defer files.runtime.mu.Unlock()
	if len(files.runtime.directoryMutations) != 0 {
		t.Fatalf("leaked directory mutation pins: %v", files.runtime.directoryMutations)
	}
}

func TestFileMutationReleasesPinsOnInvalidAndFailedWrites(t *testing.T) {
	files := openEmptyDirectoryTestStore(t, t.TempDir())
	ctx := context.Background()
	for _, key := range []string{"", "../escape", "absolute//file"} {
		if err := files.Put(ctx, key, nil); err == nil {
			t.Fatalf("invalid key accepted: %q", key)
		}
		assertNoDirectoryMutationPins(t, files)
	}
	const key = "foreground/value"
	if err := files.Put(ctx, key, []byte("original")); err != nil {
		t.Fatal(err)
	}
	if _, err := files.PutConditional(ctx, key, []byte("conflict"), PutCondition{IfNoneMatch: true}); err == nil {
		t.Fatal("expected conditional conflict")
	}
	assertNoDirectoryMutationPins(t, files)
	if data, err := files.Get(ctx, key); err != nil || string(data) != "original" {
		t.Fatalf("failed mutation changed valid data: %q %v", data, err)
	}
}
