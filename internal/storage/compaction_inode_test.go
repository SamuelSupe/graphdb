package storage

import (
	"context"
	"errors"
	"io/fs"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
)

func TestCompactionUnderInodePressureAllowsGC(t *testing.T) {
	for _, mode := range []string{"direct", "task"} {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			files, err := OpenFileStore(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			defer files.Close()
			objects := &compactionNoListStore{FileStore: files}
			store := NewTenantStore(objects, "test")
			defer store.ShutdownTasks(ctx)
			if _, err := store.Commit(ctx, "tenant-a", sampleMutations(), CommitOptions{}); err != nil {
				t.Fatal(err)
			}
			var before Manifest
			for i := range 16 {
				before, err = store.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{
					ID: "person:alice", Kind: "person", Fields: graph.Fields{"sequence": i},
				}}}, CommitOptions{})
				if err != nil {
					t.Fatal(err)
				}
			}
			beforeFiles := compactionTestFileCount(t, files.root)
			// Inode-only policy must work too. New writes stop at 500 free,
			// but 128 is enough for this graph's recovery snapshot and floor.
			if err := files.ConfigureDiskSpace(DiskSpacePolicy{MinFreeInodes: 128, MinFreeInodesPercent: 5}); err != nil {
				t.Fatal(err)
			}
			files.diskProbe = func(string) (DiskSpaceStatus, error) {
				return DiskSpaceStatus{TotalBytes: 2 << 30, AvailableBytes: 1 << 30, TotalInodes: 10000, AvailableInodes: 128, InodesKnown: true}, nil
			}
			_, err = store.Commit(ctx, "tenant-a", sampleMutations(), CommitOptions{})
			assertBackpressureReason(t, err, "disk_inodes_low")
			assertBackpressureReason(t, store.CheckTaskDiskSpace(ctx, Task{TenantID: "tenant-a", Type: TaskTypeIndexRebuild}), "disk_inodes_low")
			objects.rejectLists.Store(true)
			if err := runCompactionForTest(ctx, store, mode); err != nil {
				t.Fatalf("recovery compact: %v", err)
			}
			objects.rejectLists.Store(false)
			after, err := store.CurrentManifest(ctx, "tenant-a")
			if err != nil || !manifestCompacted(after, before.Version) || after.DataHash != before.DataHash {
				t.Fatalf("compact manifest=%+v, err=%v", after, err)
			}
			assertCompactionInodesReleased(t, files)
			if _, err := store.RunGC(ctx, "tenant-a", GCOptions{KeepSnapshots: 1}); err != nil {
				t.Fatalf("gc: %v", err)
			}
			for _, key := range before.CommitKeys {
				if _, err := files.Get(ctx, key); !errors.Is(err, ErrNotFound) {
					t.Fatalf("compacted commit retained: %s, %v", key, err)
				}
			}
			if count := compactionTestFileCount(t, files.root); count >= beforeFiles {
				t.Fatalf("no net file reduction after compaction and GC: before=%d after=%d", beforeFiles, count)
			}
			// Reopen through a cold store to prove publication and GC retained
			// a complete readable graph, not merely an in-memory cache entry.
			reader := NewTenantStore(files, "test")
			defer reader.ShutdownTasks(ctx)
			g, _, err := reader.Load(ctx, "tenant-a")
			if err != nil {
				t.Fatal(err)
			}
			hash, err := g.ContentHash()
			if err != nil || hash != before.DataHash {
				t.Fatalf("graph changed after GC: hash=%s err=%v", hash, err)
			}
			assertBackpressureReason(t, store.CheckWriteBackpressure(ctx, "tenant-a"), "disk_inodes_low")
		})
	}
}

func compactionTestFileCount(t *testing.T, root string) int {
	t.Helper()
	count := 0
	if err := filepath.WalkDir(root, func(_ string, entry fs.DirEntry, err error) error {
		if err == nil && entry.Type().IsRegular() {
			count++
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return count
}

func assertCompactionInodesReleased(t *testing.T, files *FileStore) {
	t.Helper()
	files.compactionDiskMu.Lock()
	defer files.compactionDiskMu.Unlock()
	if files.compactionInodes != 0 {
		t.Fatalf("leaked compaction inode reservation: %d", files.compactionInodes)
	}
}

func TestCompactionInodeRecoveryStillRejectsInsufficientSpace(t *testing.T) {
	for _, mode := range []string{"direct", "task"} {
		for _, tc := range []struct {
			name   string
			inodes int64
			bytes  int64
			reason string
		}{
			{"exhausted", 0, 1 << 30, "disk_inodes_low"},
			{"terminal_reserve", 64, 1 << 30, "disk_inodes_low"},
			// Pass the minimal task check; fail the graph-aware build check.
			{"snapshot_budget", 64 + compactionFixedInodes, 1 << 30, "disk_inodes_low"},
			{"byte_reserve", 128, 128 << 20, "disk_space_low"},
		} {
			t.Run(mode+"/"+tc.name, func(t *testing.T) {
				ctx := context.Background()
				files, err := OpenFileStore(t.TempDir())
				if err != nil {
					t.Fatal(err)
				}
				defer files.Close()
				objects := &compactionNoListStore{FileStore: files}
				store := NewTenantStore(objects, "test")
				defer store.ShutdownTasks(ctx)
				before, err := store.Commit(ctx, "tenant-a", sampleMutations(), CommitOptions{})
				if err != nil {
					t.Fatal(err)
				}
				policy := DiskSpacePolicy{MinFreeInodes: 1024}
				if tc.reason == "disk_space_low" {
					policy.MinFreeBytes = 256 << 20
				}
				if err := files.ConfigureDiskSpace(policy); err != nil {
					t.Fatal(err)
				}
				files.diskProbe = func(string) (DiskSpaceStatus, error) {
					return DiskSpaceStatus{TotalBytes: 2 << 30, AvailableBytes: tc.bytes, TotalInodes: 10000, AvailableInodes: tc.inodes, InodesKnown: true}, nil
				}
				assertBackpressureReason(t, runCompactionForTest(ctx, store, mode), tc.reason)
				if writes := objects.snapshotWrites.Load(); writes != 0 {
					t.Fatalf("wrote %d snapshot objects before rejection", writes)
				}
				after, err := store.CurrentManifest(ctx, "tenant-a")
				if err != nil || after.Version != before.Version || after.SnapshotKey != before.SnapshotKey {
					t.Fatalf("manifest changed: %+v, %v", after, err)
				}
				assertCompactionInodesReleased(t, files)
			})
		}
	}
}

func TestCompactionInodeReservationSharedAndReleased(t *testing.T) {
	for _, mode := range []string{"direct", "task"} {
		for _, outcome := range []string{"success", "canceled", "write_error"} {
			t.Run(mode+"/"+outcome, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
				defer cancel()
				files, err := OpenFileStore(t.TempDir())
				if err != nil {
					t.Fatal(err)
				}
				defer files.Close()
				faults := &compactionNoListStore{FileStore: files}
				blocked := &blockOncePutStore{ObjectStore: faults, substring: "/snapshots/", paused: make(chan struct{}), resume: make(chan struct{})}
				resume := sync.OnceFunc(func() { close(blocked.resume) })
				defer resume()
				// Two TenantStores share the physical store and its inode budget.
				first, second := NewTenantStore(blocked, "first"), NewTenantStore(files, "second")
				defer first.ShutdownTasks(context.Background())
				defer second.ShutdownTasks(context.Background())
				for _, store := range []*TenantStore{first, second} {
					if _, err := store.Commit(ctx, "tenant-a", sampleMutations(), CommitOptions{}); err != nil {
						t.Fatal(err)
					}
				}
				if err := files.ConfigureDiskSpace(DiskSpacePolicy{MinFreeInodes: 1024}); err != nil {
					t.Fatal(err)
				}
				// Enough for one snapshot build, not for two overlapping builds.
				files.diskProbe = func(string) (DiskSpaceStatus, error) {
					return DiskSpaceStatus{AvailableBytes: 1 << 30, TotalInodes: 10000, AvailableInodes: 128, InodesKnown: true}, nil
				}
				firstCtx, stop := context.WithCancel(ctx)
				defer stop()
				done := make(chan error, 1)
				go func() { done <- runCompactionForTest(firstCtx, first, mode) }()
				select {
				case <-blocked.paused:
				case <-ctx.Done():
					t.Fatal("compaction did not reach snapshot writing")
				}
				assertBackpressureReason(t, runCompactionForTest(ctx, second, mode), "disk_inodes_low")
				if outcome == "canceled" {
					stop()
				} else {
					faults.failSnapshots.Store(outcome == "write_error")
					resume()
				}
				select {
				case err = <-done:
				case <-ctx.Done():
					t.Fatal("compaction did not finish")
				}
				if outcome == "success" && err != nil || outcome == "canceled" && !errors.Is(err, context.Canceled) || outcome == "write_error" && (err == nil || !strings.Contains(err.Error(), "injected snapshot write failure")) {
					t.Fatalf("outcome %s: %v", outcome, err)
				}
				assertCompactionInodesReleased(t, files)
				if err := runCompactionForTest(ctx, second, mode); err != nil {
					t.Fatalf("reservation was not reusable: %v", err)
				}
				assertCompactionInodesReleased(t, files)
			})
		}
	}
}

type compactionQueueObserver struct {
	maintenancePhaseRecorder
	ready chan struct{}
	once  sync.Once
}

func (o *compactionQueueObserver) RecordMaintenancePhase(phase string, _ time.Duration) {
	if phase == "memory_budget_wait" {
		o.once.Do(func() { close(o.ready) })
	}
}

func TestCompactionRechecksInodesAfterBuildQueue(t *testing.T) {
	for _, mode := range []string{"direct", "task"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			files, err := OpenFileStore(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			defer files.Close()
			objects := &compactionNoListStore{FileStore: files}
			store := NewTenantStoreWithOptions(objects, "test", TenantStoreOptions{MaxMaintenanceBuildConcurrent: 1})
			defer store.ShutdownTasks(context.Background())
			if _, err := store.Commit(ctx, "tenant-a", sampleMutations(), CommitOptions{}); err != nil {
				t.Fatal(err)
			}
			if err := files.ConfigureDiskSpace(DiskSpacePolicy{MinFreeInodes: 1024}); err != nil {
				t.Fatal(err)
			}
			var available atomic.Int64
			available.Store(2048)
			files.diskProbe = func(string) (DiskSpaceStatus, error) {
				return DiskSpaceStatus{AvailableBytes: 1 << 30, TotalInodes: 10000, AvailableInodes: available.Load(), InodesKnown: true}, nil
			}
			observer := &compactionQueueObserver{ready: make(chan struct{})}
			store.SetObservers(observer, nil)
			store.maintenance.builds <- struct{}{}
			release := sync.OnceFunc(func() { releaseTaskSlot(store.maintenance.builds) })
			defer release()
			done := make(chan error, 1)
			go func() { done <- runCompactionForTest(ctx, store, mode) }()
			select {
			case <-observer.ready:
			case <-ctx.Done():
				t.Fatal("compaction did not queue for build slot")
			}
			available.Store(0)
			release()
			select {
			case err := <-done:
				assertBackpressureReason(t, err, "disk_inodes_low")
			case <-ctx.Done():
				t.Fatal("queued compaction did not finish")
			}
			if objects.snapshotWrites.Load() != 0 {
				t.Fatal("stale admission allowed snapshot writes after inode exhaustion")
			}
			assertCompactionInodesReleased(t, files)
		})
	}
}

func TestCompactionDiskAdmissionCompatibility(t *testing.T) {
	ctx := context.Background()
	files, err := OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	store := NewTenantStore(files, "test")
	defer store.ShutdownTasks(ctx)
	// Disabled policy and replicated application must not probe local capacity.
	files.diskProbe = func(string) (DiskSpaceStatus, error) {
		t.Fatal("unexpected disk probe")
		return DiskSpaceStatus{}, nil
	}
	g := graph.New()
	if release, err := store.reserveCompactionDiskSpace(ctx, "tenant-a", g); err != nil {
		t.Fatal(err)
	} else {
		release()
	}
	if err := files.ConfigureDiskSpace(DiskSpacePolicy{MinFreeInodes: 1024}); err != nil {
		t.Fatal(err)
	}
	replicated := ReplicatedContext(ctx, "replicated", time.Now())
	if err := store.CheckTaskDiskSpace(replicated, Task{TenantID: "tenant-a", Type: TaskTypeCompact}); err != nil {
		t.Fatal(err)
	}
	if release, err := store.reserveCompactionDiskSpace(replicated, "tenant-a", g); err != nil {
		t.Fatal(err)
	} else {
		release()
	}
	files.diskProbe = func(string) (DiskSpaceStatus, error) { return DiskSpaceStatus{AvailableBytes: 1 << 30}, nil }
	if release, err := store.reserveCompactionDiskSpace(ctx, "tenant-a", g); err != nil {
		t.Fatalf("unknown inode capacity: %v", err)
	} else {
		release()
		release()
	}
	files.diskProbe = func(string) (DiskSpaceStatus, error) { return DiskSpaceStatus{}, errors.New("statfs failed") }
	_, err = store.reserveCompactionDiskSpace(ctx, "tenant-a", g)
	assertBackpressureReason(t, err, "object_store_unavailable")
	assertCompactionInodesReleased(t, files)
}
