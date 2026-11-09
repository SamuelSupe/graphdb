package storage

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
)

type compactionNoListStore struct {
	*FileStore
	rejectLists    atomic.Bool
	listCalls      atomic.Int64
	snapshotWrites atomic.Int64
	failSnapshots  atomic.Bool
}

func (s *compactionNoListStore) UnwrapObjectStore() ObjectStore { return s.FileStore }

func (s *compactionNoListStore) List(ctx context.Context, prefix string) ([]ObjectInfo, error) {
	if s.rejectLists.Load() && strings.TrimSuffix(prefix, "/") == "test/tenants/tenant-a" {
		s.listCalls.Add(1)
		return nil, errors.New("compaction must not list historical objects")
	}
	return s.FileStore.List(ctx, prefix)
}

func (s *compactionNoListStore) ListPage(ctx context.Context, prefix, after string, limit int) ([]ObjectInfo, string, error) {
	if s.rejectLists.Load() && strings.TrimSuffix(prefix, "/") == "test/tenants/tenant-a" {
		s.listCalls.Add(1)
		return nil, "", errors.New("compaction must not page historical objects")
	}
	return s.FileStore.ListPage(ctx, prefix, after, limit)
}

func (s *compactionNoListStore) PutConditional(ctx context.Context, key string, data []byte, condition PutCondition) (ObjectMeta, error) {
	if strings.Contains(key, "/snapshots/") {
		s.snapshotWrites.Add(1)
		if s.failSnapshots.Load() {
			return ObjectMeta{}, errors.New("injected snapshot write failure")
		}
	}
	return s.FileStore.PutConditional(ctx, key, data, condition)
}

func runCompactionForTest(ctx context.Context, store *TenantStore, mode string) error {
	if mode == "direct" {
		_, err := store.Compact(ctx, "tenant-a")
		return err
	}
	task := Task{ID: "compact-test", TenantID: "tenant-a", Type: TaskTypeCompact, Status: TaskStatusRunning, OwnerID: store.InstanceID}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	store.registerTaskCancel(task.TenantID, task.ID, cancel)
	defer store.unregisterTaskCancel(task.TenantID, task.ID)
	if err := store.saveTask(ctx, task); err != nil {
		return err
	}
	_, _, err := store.runTaskOperation(ctx, task)
	return err
}

func TestCompactionDoesNotScanHistoricalObjects(t *testing.T) {
	for _, mode := range []string{"direct", "task"} {
		for _, cold := range []bool{false, true} {
			t.Run(mode+map[bool]string{false: "/warm", true: "/cold"}[cold], func(t *testing.T) {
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
				if cold {
					store.deleteWriteCache("tenant-a")
					// An expired usage cache must not force a fresh directory scan.
					pressure := NewWritePressure(BackpressureConfig{})
					now := time.Now()
					pressure.clock = func() time.Time { return now }
					pressure.RecordTenantUsage("tenant-a", 1000000, 1<<40)
					now = now.Add(2 * time.Second)
					store.Backpressure = pressure
				}
				if err := files.ConfigureDiskSpace(DiskSpacePolicy{MinFreeBytes: 1 << 20}); err != nil {
					t.Fatal(err)
				}
				files.diskProbe = func(string) (DiskSpaceStatus, error) {
					return DiskSpaceStatus{TotalBytes: 1 << 30, AvailableBytes: 1 << 29}, nil
				}
				objects.rejectLists.Store(true)
				if err := runCompactionForTest(ctx, store, mode); err != nil {
					t.Fatal(err)
				}
				manifest, err := store.CurrentManifest(ctx, "tenant-a")
				if err != nil || manifest.SnapshotVersion != manifest.Version || manifest.SnapshotKey == "" || ManifestCommitTailLength(manifest) != 0 {
					t.Fatalf("compact manifest = %+v, err=%v", manifest, err)
				}
				if calls := objects.listCalls.Load(); calls != 0 {
					t.Fatalf("historical list calls=%d", calls)
				}
			})
		}
	}
}

func TestCompactionChecksBuildSpaceBeforeSnapshotWrites(t *testing.T) {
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
			before, err := store.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host", Fields: graph.Fields{"payload": strings.Repeat("x", 1<<20)}}}}, CommitOptions{})
			if err != nil {
				t.Fatal(err)
			}
			if err := files.ConfigureDiskSpace(DiskSpacePolicy{MinFreeBytes: 1 << 20}); err != nil {
				t.Fatal(err)
			}
			// Enough for the minimum admission check, not for this graph's build.
			files.diskProbe = func(string) (DiskSpaceStatus, error) {
				return DiskSpaceStatus{TotalBytes: 1 << 30, AvailableBytes: 10 << 20}, nil
			}
			objects.rejectLists.Store(true)
			recorder := installStorageSpanRecorder(t)
			assertBackpressureReason(t, runCompactionForTest(ctx, store, mode), "disk_space_low")
			if writes := objects.snapshotWrites.Load(); writes != 0 {
				t.Fatalf("wrote %d snapshot objects before rejection", writes)
			}
			after, err := store.CurrentManifest(ctx, "tenant-a")
			if err != nil || after.Version != before.Version || after.SnapshotKey != before.SnapshotKey {
				t.Fatalf("manifest changed: %+v, %v", after, err)
			}
			span := requireStorageSpan(t, recorder.Ended(), "graphdb.storage.compact.disk_space_check")
			if estimate := storageSpanInt64(t, span, "graphdb.compact.estimated_disk_bytes"); estimate <= 10<<20 {
				t.Fatalf("build estimate=%d", estimate)
			}
		})
	}
}
