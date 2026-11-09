package maintenance

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/storage"
)

type gcListCountingStore struct {
	*storage.FileStore
	lists atomic.Int64
}

func (s *gcListCountingStore) UnwrapObjectStore() storage.ObjectStore { return s.FileStore }

func (s *gcListCountingStore) ListPage(ctx context.Context, prefix, after string, limit int) ([]storage.ObjectInfo, string, error) {
	s.lists.Add(1)
	return s.FileStore.ListPage(ctx, prefix, after, limit)
}

func TestGCContinuationWaitsForOldReadersWithoutRescanning(t *testing.T) {
	ctx := context.Background()
	files, err := storage.OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { files.Close() })
	objects := &gcListCountingStore{FileStore: files}
	store, prefix := gcBacklogFixture(t, objects, 4)
	release, err := store.PinReadView(ctx, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	gc, err := store.RunGC(ctx, "tenant-a", storage.GCOptions{KeepSnapshots: 1, CleanupIndexOrphans: true})
	if err != nil || !gc.Checkpoint.Completed || gc.Checkpoint.DeferredReadViews < 4 || !gc.Checkpoint.ReadViewBarrier.Pending() {
		t.Fatalf("fixture did not encounter pinned files: %+v %v", gc, err)
	}
	runner := &Runner{Store: store}
	now := time.Now()
	policy := gcPolicy(storage.DefaultTenantConfig().Maintenance)
	if _, ok := runner.claimGC("tenant-a", now, time.Hour, policy); !ok {
		t.Fatal("initial GC not admitted")
	}
	// A barrier found in an earlier batch must survive later batches. It must
	// not prevent the remaining cursor from making progress in this pass.
	cp := gc.Checkpoint
	cp.Paused, cp.Completed, cp.NextCursor = true, false, "next"
	runner.markGC("tenant-a", now, cp)
	if cursor, ok := runner.claimGC("tenant-a", now, time.Hour, policy); !ok || cursor != "next" {
		t.Fatal("read-view barrier blocked partial cursor progress")
	}
	runner.markGC("tenant-a", now, storage.GCCheckpoint{Completed: true})
	work := runner.maintenance.gcWork["tenant-a"]
	listed := objects.lists.Load()
	for range 3 {
		work.retryAt = time.Time{}
		runner.resumeGC(ctx, "tenant-a")
		if work.running || !work.queued || !work.retryAt.After(time.Now()) {
			t.Fatalf("pinned retry did not yield: %+v", work)
		}
	}
	if objects.lists.Load() != listed {
		t.Fatal("unchanged read-view protection triggered another directory scan")
	}
	if _, ok := runner.claimGC("tenant-b", now, time.Hour, policy); !ok {
		t.Fatal("one pinned tenant blocked another tenant")
	}
	newRelease, err := store.PinReadView(ctx, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	defer newRelease()
	release()
	work.retryAt = time.Time{}
	runner.resumeGC(ctx, "tenant-a")
	if objects.lists.Load() == listed {
		t.Fatal("GC did not resume after its old reader finished")
	}
	remaining, err := objects.List(ctx, prefix)
	if err != nil || len(remaining) != 0 {
		t.Fatalf("retired files were not reclaimed with a newer reader active: %d %v", len(remaining), err)
	}
}

func TestGCReadViewWaitHasRescanDeadlineAndHonorsPolicyChanges(t *testing.T) {
	for _, name := range []string{"deadline", "retention_change"} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			files, err := storage.OpenFileStore(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { files.Close() })
			store, _ := gcBacklogFixture(t, files, 1)
			release, err := store.PinReadView(ctx, "tenant-a")
			if err != nil {
				t.Fatal(err)
			}
			defer release()
			gc, err := store.RunGC(ctx, "tenant-a", storage.GCOptions{KeepSnapshots: 1, CleanupIndexOrphans: true})
			if err != nil || !gc.Checkpoint.ReadViewBarrier.Pending() {
				t.Fatalf("missing pin: %+v %v", gc, err)
			}
			runner := &Runner{Store: store}
			now := time.Now()
			policy := gcPolicy(storage.DefaultTenantConfig().Maintenance)
			if _, ok := runner.claimGC("tenant-a", now, time.Hour, policy); !ok {
				t.Fatal("initial GC not admitted")
			}
			runner.markGC("tenant-a", now, gc.Checkpoint)
			work := runner.maintenance.gcWork["tenant-a"]
			work.retryAt = time.Time{}
			if name == "deadline" {
				now = now.Add(maintenanceGCDeferredRescan)
			} else {
				policy.keepSnapshots++
			}
			if cursor, ok := runner.claimGC("tenant-a", now, time.Hour, policy); !ok || cursor != "" {
				t.Fatal("old read view suppressed the required fresh scan")
			}
			if work.readViewBarrier != nil {
				t.Fatal("fresh scan retained the previous pass's barrier")
			}
		})
	}
}
