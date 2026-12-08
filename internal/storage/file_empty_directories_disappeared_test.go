package storage

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestEmptyDirectoryGCSkipsRemovedOpenDirectoryAndResumes(t *testing.T) {
	for _, workers := range []int{1, 4} {
		for _, replace := range []bool{false, true} {
			t.Run(fmt.Sprintf("workers=%d/replaced=%v", workers, replace), func(t *testing.T) {
				ctx := context.Background()
				root := t.TempDir()
				files := openEmptyDirectoryTestStore(t, root)
				tenant := emptyDirectoryWorkerTenants(workers)[0]
				base := emptyDirectoryTestScope + "/" + tenant + "/indexes/"
				for _, name := range []string{"a", "b"} {
					historicalDirectory(t, files, base+name)
				}
				live := base + "live/data.parquet"
				if err := files.Put(ctx, live, []byte("live index")); err != nil {
					t.Fatal(err)
				}
				budget := emptyDirectoryBudget{1, 1, time.Second}
				var removed *emptyDirectoryFrame
				for range 100 {
					report, err := files.sweepEmptyDirectoriesWorker(ctx, emptyDirectoryTestScope, budget, 0, workers)
					if err != nil || report.DeletedDirectories != 0 || report.Result == "completed" {
						t.Fatalf("failed to pause before reading leaf: %+v %v", report, err)
					}
					g := files.emptyDirectoryGCPool.sweeps[0]
					frame := g.state.Stack[len(g.state.Stack)-1]
					if (frame.Key == base+"a" || frame.Key == base+"b") && frame.file != nil {
						removed = frame
						break
					}
				}
				if removed == nil {
					t.Fatal("did not reach an open leaf directory")
				}
				// Linux getdents returns ENOENT for the still-open, unlinked
				// directory. No timing race or injected filesystem error is needed.
				name := filepath.Join(root, filepath.FromSlash(removed.Key))
				if err := os.Remove(name); err != nil {
					t.Fatal(err)
				}
				if replace {
					historicalDirectory(t, files, removed.Key)
				}
				report, err := files.sweepEmptyDirectoriesWorker(ctx, emptyDirectoryTestScope, budget, 0, workers)
				if err != nil || report.Result == "error" || report.Cursor == removed.Key || report.DeletedDirectories != 0 {
					t.Fatalf("removed directory pinned the cursor or was counted as deleted: %+v %v", report, err)
				}
				if _, err := removed.file.Stat(); !errors.Is(err, os.ErrClosed) {
					t.Fatalf("removed directory handle remains open: %v", err)
				}
				// Closing persists the advanced cursor, not the disappeared frame.
				if err := files.Close(); err != nil {
					t.Fatal(err)
				}
				files = openEmptyDirectoryTestStore(t, root)
				g, err := files.emptyDirectorySweepFor(emptyDirectoryTestScope, 0, workers)
				if err != nil {
					t.Fatal(err)
				}
				for _, frame := range g.state.Stack {
					if frame.Key == removed.Key {
						t.Fatal("checkpoint retained the removed directory")
					}
				}
				deleted, err := finishEmptyDirectoryWorker(ctx, files, 0, workers, budget)
				if err != nil || deleted != 1 {
					t.Fatalf("sibling was not reclaimed after restart: deleted=%d err=%v", deleted, err)
				}
				if data, err := files.Get(ctx, live); err != nil || string(data) != "live index" {
					t.Fatalf("live object changed: %q %v", data, err)
				}
				if replace {
					if _, err := os.Stat(name); err != nil {
						t.Fatalf("replacement was removed using the old frame: %v", err)
					}
				}
			})
		}
	}
}

func TestEmptyDirectoryGCCompletesRemovedOpenScope(t *testing.T) {
	ctx := context.Background()
	files := openEmptyDirectoryTestStore(t, t.TempDir())
	name := historicalDirectory(t, files, emptyDirectoryTestScope)
	budget := emptyDirectoryBudget{1, 1, time.Second}
	if _, err := files.sweepEmptyDirectories(ctx, emptyDirectoryTestScope, budget); err != nil {
		t.Fatal(err)
	}
	frame := files.emptyDirectoryGC.state.Stack[0]
	if frame.file == nil {
		t.Fatal("scope was not opened")
	}
	if err := os.Remove(name); err != nil {
		t.Fatal(err)
	}
	report, err := files.sweepEmptyDirectories(ctx, emptyDirectoryTestScope, budget)
	if err != nil || report.Result != "completed" || report.Passes != 1 || report.Depth != 0 || report.DeletedDirectories != 0 {
		t.Fatalf("removed scope did not finish its pass: %+v %v", report, err)
	}
	if _, err := frame.file.Stat(); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("removed scope handle remains open: %v", err)
	}
	report, err = files.sweepEmptyDirectories(ctx, emptyDirectoryTestScope, budget)
	if err != nil || report.Result != "idle" {
		t.Fatalf("completed scope was retried immediately: %+v %v", report, err)
	}
}

func TestEmptyDirectoryGCDoesNotSkipOtherReadErrors(t *testing.T) {
	ctx := context.Background()
	files := openEmptyDirectoryTestStore(t, t.TempDir())
	historicalDirectory(t, files, emptyDirectoryTestScope)
	budget := emptyDirectoryBudget{1, 1, time.Second}
	if _, err := files.sweepEmptyDirectories(ctx, emptyDirectoryTestScope, budget); err != nil {
		t.Fatal(err)
	}
	frame := files.emptyDirectoryGC.state.Stack[0]
	if frame.file == nil {
		t.Fatal("scope was not opened")
	}
	if err := frame.file.Close(); err != nil {
		t.Fatal(err)
	}
	report, err := files.sweepEmptyDirectories(ctx, emptyDirectoryTestScope, budget)
	// Let shutdown/retry reopen the deliberately closed descriptor.
	frame.file = nil
	if err == nil || errors.Is(err, os.ErrNotExist) || report.Result != "error" || report.Cursor != frame.Key || report.Passes != 0 {
		t.Fatalf("non-ENOENT read failure was swallowed: %+v %v", report, err)
	}
	finishEmptyDirectoryPass(t, files, budget)
}
