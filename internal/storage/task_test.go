package storage

import (
	"context"
	"errors"
	"fmt"
	"io"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
)

func TestPreparedMaintenanceRejectsSupersededGraphAndPublishesCurrent(t *testing.T) {
	for _, tc := range []struct {
		kind string
		flat bool
	}{{TaskTypeCompact, false}, {TaskTypeIndexRebuild, false}, {TaskTypeCompact, true}, {TaskTypeIndexRebuild, true}} {
		t.Run(fmt.Sprintf("%s/flat=%v", tc.kind, tc.flat), func(t *testing.T) {
			kind := tc.kind
			ctx := ReplicatedContext(context.Background(), "maintenance", time.Now().UTC())
			files, err := OpenFileStore(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			defer files.Close()
			store := NewTenantStore(files, "test")
			store.WriteIndexFlatLayout = tc.flat
			defer store.ShutdownTasks(context.Background())
			if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host", Fields: graph.Fields{"revision": "first"}}}}, CommitOptions{}); err != nil {
				t.Fatal(err)
			}
			task, err := store.StartTask(ctx, "tenant-a", kind, nil)
			if err != nil {
				t.Fatal(err)
			}
			source, err := store.CaptureReplicatedMaintenance(ctx, task)
			if err != nil {
				t.Fatal(err)
			}
			defer source.Close()
			replicaFiles, err := OpenFileStore(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			defer replicaFiles.Close()
			replica := NewTenantStoreWithOptions(replicaFiles, store.Prefix, TenantStoreOptions{InstanceID: store.InstanceID})
			defer replica.ShutdownTasks(context.Background())
			objects, err := files.List(ctx, store.tenantObjectPrefix("tenant-a"))
			if err != nil {
				t.Fatal(err)
			}
			for _, object := range objects {
				data, err := files.Get(ctx, object.Key)
				if err != nil {
					t.Fatal(err)
				}
				if err := replicaFiles.Put(ctx, object.Key, data); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host", Fields: graph.Fields{"revision": "second"}}, {ID: "host:b", Kind: "host"}}}, CommitOptions{}); err != nil {
				t.Fatal(err)
			}
			input, err := source.Build(ctx, 32<<20)
			if err != nil {
				source.Close()
				t.Fatal(err)
			}
			defer input.Close()
			if _, err := replica.PublishReplicatedMaintenance(ctx, "tenant-a", task.ID, input, 32<<20); err != nil {
				t.Fatal(err)
			}
			if kind == TaskTypeIndexRebuild {
				catalog, err := replica.GetIndexCatalog(ctx, "tenant-a")
				if err != nil || len(catalog.EntityPages) == 0 {
					t.Fatalf("prepared maintenance catalog: %+v %v", catalog, err)
				}
				for _, page := range catalog.EntityPages {
					for _, object := range page.Objects {
						if flat := logicalParquetObjectKey(object.Key) != object.Key; flat != tc.flat {
							t.Fatalf("prepared maintenance lost flat layout: %s", object.Key)
						}
					}
				}
			}
			captured, manifest, err := replica.Load(ctx, "tenant-a")
			if err != nil || manifest.Version != 1 || captured.Entities.Len() != 1 {
				t.Fatalf("captured graph changed with live writes: %+v, %v", manifest, err)
			}
			if entity, ok := captured.GetEntity("host:a"); !ok || entity.Fields["revision"] != "first" {
				t.Fatal("live field update reached captured maintenance graph")
			}
			if _, err := input.Seek(0, io.SeekStart); err != nil {
				t.Fatal(err)
			}
			_, err = store.PublishReplicatedMaintenance(ctx, "tenant-a", task.ID, input, 32<<20)
			if !errors.Is(err, ErrConflict) {
				t.Fatalf("superseded preparation: %v", err)
			}
			input.Close()
			source.Close()
			source, err = store.CaptureReplicatedMaintenance(ctx, task)
			if err != nil {
				t.Fatal(err)
			}
			defer source.Close()
			input, err = source.Build(ctx, 32<<20)
			if err != nil {
				t.Fatal(err)
			}
			defer input.Close()
			if _, err := input.Seek(0, io.SeekStart); err != nil {
				t.Fatal(err)
			}
			cache := NewReaderCache(store, time.Hour)
			var before *graph.Graph
			if err := cache.WithReadOnlyGraphAtLeast(ctx, "tenant-a", 2, func(g *graph.Graph, _ Manifest) error {
				before = g
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			published, err := store.PublishReplicatedMaintenance(ctx, "tenant-a", task.ID, input, 32<<20)
			if err != nil || published.Status != TaskStatusSucceeded {
				t.Fatalf("publication: %+v, %v", published, err)
			}
			if err := cache.WithReadOnlyGraphAtLeast(ctx, "tenant-a", 2, func(g *graph.Graph, manifest Manifest) error {
				if g != before || manifest.Version != 2 {
					t.Fatal("layout maintenance reloaded the unchanged graph")
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			g, manifest, err := store.Load(ctx, "tenant-a")
			if err != nil || len(g.Snapshot().Entities) != 2 || manifest.Version != 2 {
				t.Fatalf("graph after publication: %+v, %v", manifest, err)
			}
			if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:c", Kind: "host"}}}, CommitOptions{}); err != nil {
				t.Fatalf("write after maintenance: %v", err)
			}
		})
	}
}

func TestUnifiedTaskRunsCompactAndExportSnapshot(t *testing.T) {
	ctx := context.Background()
	store := NewTenantStore(NewMemoryStore(), "test")
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("first commit: %v", err)
	}
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:b", Kind: "host"}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("second commit: %v", err)
	}
	compact, err := store.StartTask(ctx, "tenant-a", TaskTypeCompact, nil)
	if err != nil {
		t.Fatalf("start compact task: %v", err)
	}
	compact = waitForTask(t, ctx, store, "tenant-a", compact.ID)
	if compact.Status != "succeeded" || compact.Result["version"] == nil {
		t.Fatalf("compact task = %#v", compact)
	}
	compactData, err := store.Objects.Get(ctx, store.taskKey("tenant-a", compact.ID))
	if err != nil {
		t.Fatalf("compact task object: %v", err)
	}
	if !isParquetBytes(compactData) {
		t.Fatalf("compact task object is not parquet")
	}
	manifest, err := store.CurrentManifest(ctx, "tenant-a")
	if err != nil {
		t.Fatalf("manifest: %v", err)
	}
	if len(manifest.CommitKeys) != 0 || manifest.SnapshotKey == "" {
		t.Fatalf("manifest after compact = %#v", manifest)
	}
	assertTaskActionCompleted(t, compact, "load_current")
	assertTaskActionCompleted(t, compact, "write_snapshot_catalog")
	assertTaskActionCompleted(t, compact, "write_snapshot_record")
	assertTaskActionCompleted(t, compact, "publish_manifest")

	for _, write := range []bool{false, true} {
		if write {
			if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{
				UpsertEntities: []graph.Entity{{ID: "host:c", Kind: "host"}},
			}, CommitOptions{}); err != nil {
				t.Fatalf("commit after compact: %v", err)
			}
		}
		repeated, err := store.StartTask(ctx, "tenant-a", TaskTypeCompact, nil)
		if err != nil {
			t.Fatalf("repeat compact task: %v", err)
		}
		repeated = waitForTask(t, ctx, store, "tenant-a", repeated.ID)
		if repeated.Status != TaskStatusSucceeded || repeated.ProgressCompleted != repeated.ProgressTotal {
			t.Fatalf("repeat compact task = %#v", repeated)
		}
		reloaded, current, err := store.Load(ctx, "tenant-a")
		if err != nil {
			t.Fatalf("load after repeat compact: %v", err)
		}
		wantVersion, wantEntities := manifest.Version, 2
		if write {
			wantVersion++
			wantEntities++
		}
		if current.Version != wantVersion || current.SnapshotVersion != wantVersion || reloaded.Entities.Len() != wantEntities {
			t.Fatalf("repeat compact lost current data: manifest=%+v, entities=%d", current, reloaded.Entities.Len())
		}
		if !write && current.SnapshotKey != manifest.SnapshotKey {
			t.Fatal("repeat compact replaced an unchanged snapshot")
		}
	}

	exportTask, err := store.StartTask(ctx, "tenant-a", TaskTypeExportSnapshot, nil)
	if err != nil {
		t.Fatalf("start export task: %v", err)
	}
	exportTask = waitForTask(t, ctx, store, "tenant-a", exportTask.ID)
	if exportTask.Status != "succeeded" || exportTask.ResultKey == "" {
		t.Fatalf("export task = %#v", exportTask)
	}
	if exportTask.ProgressCompleted != exportTask.ProgressTotal || exportTask.Checkpoint["completed"] != true || exportTask.Checkpoint["result_key"] != exportTask.ResultKey {
		t.Fatalf("export progress/checkpoint = %#v", exportTask)
	}
	assertTaskActionCompleted(t, exportTask, "load_snapshot")
	assertTaskActionCompleted(t, exportTask, "write_result")
	if _, err := store.Objects.Get(ctx, exportTask.ResultKey); err != nil {
		t.Fatalf("export result object: %v", err)
	}
	resultData, err := store.Objects.Get(ctx, exportTask.ResultKey)
	if err != nil {
		t.Fatalf("export result object: %v", err)
	}
	if !isParquetBytes(resultData) {
		t.Fatalf("export result object is not parquet")
	}
	result, err := decodeParquetTaskResult(ctx, resultData, "tenant-a", exportTask.ID)
	if err != nil {
		t.Fatalf("decode export result: %v", err)
	}
	if result["tenant_id"] != "tenant-a" {
		t.Fatalf("export result = %#v", result)
	}
}

func TestUnifiedIndexRebuildTaskAppliesWriteBackpressure(t *testing.T) {
	ctx := context.Background()
	base := NewMemoryStore()
	store := NewTenantStore(base, "test")
	store.Backpressure = NewWritePressure(BackpressureConfig{})
	if _, err := store.Commit(ctx, "tenant-a", indexMutations(), CommitOptions{}); err != nil {
		t.Fatalf("seed commit: %v", err)
	}

	blocking := &blockOncePutStore{
		ObjectStore: base,
		substring:   "/indexes/parquet/versions/",
		paused:      make(chan struct{}),
		resume:      make(chan struct{}),
	}
	store.Objects = blocking
	task, err := store.StartTask(ctx, "tenant-a", TaskTypeIndexRebuild, nil)
	if err != nil {
		t.Fatalf("start index rebuild task: %v", err)
	}
	select {
	case <-blocking.paused:
	case <-time.After(time.Second):
		t.Fatal("index rebuild did not reach blocked index write")
	}

	_, err = store.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:blocked", Kind: "host"}},
	}, CommitOptions{})
	assertBackpressureReason(t, err, "index_rebuild_running")
	close(blocking.resume)
	task = waitForTask(t, ctx, store, "tenant-a", task.ID)
	if task.Status != TaskStatusSucceeded {
		t.Fatalf("index rebuild task = %#v", task)
	}
}

func TestUnifiedTaskListIncludesLegacyIndexTasks(t *testing.T) {
	ctx := context.Background()
	store := NewTenantStore(NewMemoryStore(), "test")
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("commit: %v", err)
	}
	now := time.Now().UTC()
	indexTask := IndexTask{ID: "old-rebuild", TenantID: "tenant-a", Type: "rebuild", Status: TaskStatusSucceeded, StartedAt: now, FinishedAt: now, CatalogVersion: 1}
	if err := store.saveIndexTask(ctx, indexTask); err != nil {
		t.Fatal(err)
	}
	tasks, err := store.ListTasks(ctx, "tenant-a", TaskListOptions{Type: TaskTypeIndexRebuild})
	if err != nil {
		t.Fatalf("list tasks: %v", err)
	}
	if len(tasks) != 1 || tasks[0].ID != indexTask.ID || tasks[0].Type != TaskTypeIndexRebuild {
		t.Fatalf("tasks = %#v", tasks)
	}
	if _, ok := tasks[0].Result["legacy_index_task"]; !ok {
		t.Fatalf("legacy index task marker missing: %#v", tasks[0])
	}
}

func TestTaskCancelAndRetry(t *testing.T) {
	ctx := context.Background()
	store := NewTenantStore(NewMemoryStore(), "test")
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("commit: %v", err)
	}
	now := time.Now().UTC()
	task := Task{
		ID:            "task-cancel",
		TenantID:      "tenant-a",
		Type:          TaskTypeExportSnapshot,
		Status:        TaskStatusQueued,
		Phase:         TaskStatusQueued,
		ProgressTotal: 1,
		OwnerID:       store.InstanceID,
		StartedAt:     now,
		UpdatedAt:     now,
	}
	if err := store.saveTask(ctx, task); err != nil {
		t.Fatalf("save task: %v", err)
	}
	canceled, err := store.CancelTask(ctx, "tenant-a", task.ID)
	if err != nil {
		t.Fatalf("cancel task: %v", err)
	}
	if canceled.Status != TaskStatusCanceled || canceled.FinishedAt.IsZero() {
		t.Fatalf("canceled task = %#v", canceled)
	}
	retry, err := store.RetryTask(ctx, "tenant-a", task.ID)
	if err != nil {
		t.Fatalf("retry task: %v", err)
	}
	if retry.ID == task.ID || retry.Type != task.Type || retry.Params["retry_of"] != task.ID {
		t.Fatalf("retry task = %#v", retry)
	}
	retry = waitForTask(t, ctx, store, "tenant-a", retry.ID)
	if retry.Status != TaskStatusSucceeded || retry.ResultKey == "" {
		t.Fatalf("completed retry = %#v", retry)
	}
}

func TestRetryExportTaskReusesCheckpointResult(t *testing.T) {
	ctx := context.Background()
	store := NewTenantStore(NewMemoryStore(), "test")
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("commit: %v", err)
	}
	exportTask, err := store.StartTask(ctx, "tenant-a", TaskTypeExportSnapshot, nil)
	if err != nil {
		t.Fatalf("start export: %v", err)
	}
	exportTask = waitForTask(t, ctx, store, "tenant-a", exportTask.ID)
	if exportTask.Status != TaskStatusSucceeded || exportTask.ResultKey == "" {
		t.Fatalf("export task = %#v", exportTask)
	}
	now := time.Now().UTC()
	failed := Task{
		ID:         "task-export-failed",
		TenantID:   "tenant-a",
		Type:       TaskTypeExportSnapshot,
		Status:     TaskStatusFailed,
		Phase:      TaskStatusFailed,
		Checkpoint: map[string]any{"result_key": exportTask.ResultKey},
		StartedAt:  now,
		UpdatedAt:  now,
		FinishedAt: now,
	}
	if err := store.saveTask(ctx, failed); err != nil {
		t.Fatalf("save failed task: %v", err)
	}
	retry, err := store.RetryTask(ctx, "tenant-a", failed.ID)
	if err != nil {
		t.Fatalf("retry export: %v", err)
	}
	retry = waitForTask(t, ctx, store, "tenant-a", retry.ID)
	if retry.Status != TaskStatusSucceeded || retry.ResultKey != exportTask.ResultKey || retry.Result["resumed"] != true {
		t.Fatalf("retry export task = %#v", retry)
	}
}

func TestRetryRunningTaskRejected(t *testing.T) {
	ctx := context.Background()
	store := NewTenantStore(NewMemoryStore(), "test")
	now := time.Now().UTC()
	task := Task{
		ID:        "task-running",
		TenantID:  "tenant-a",
		Type:      TaskTypeCompact,
		Status:    TaskStatusRunning,
		Phase:     TaskStatusRunning,
		StartedAt: now,
		UpdatedAt: now,
	}
	if err := store.saveTask(ctx, task); err != nil {
		t.Fatalf("save task: %v", err)
	}
	if _, err := store.RetryTask(ctx, "tenant-a", task.ID); err == nil {
		t.Fatal("retry running task succeeded")
	}
}

func TestRetryGCTaskUsesCheckpointCursor(t *testing.T) {
	ctx := context.Background()
	store := NewTenantStore(NewMemoryStore(), "test")
	now := time.Now().UTC()
	task := Task{
		ID:         "task-gc",
		TenantID:   "tenant-a",
		Type:       TaskTypeGC,
		Status:     TaskStatusFailed,
		Phase:      TaskStatusFailed,
		Params:     map[string]any{"max_deletes": float64(10)},
		Result:     map[string]any{"checkpoint": map[string]any{"next_cursor": "key-10"}},
		StartedAt:  now,
		UpdatedAt:  now,
		FinishedAt: now,
	}
	if err := store.saveTask(ctx, task); err != nil {
		t.Fatalf("save task: %v", err)
	}
	retry, err := store.RetryTask(ctx, "tenant-a", task.ID)
	if err != nil {
		t.Fatalf("retry task: %v", err)
	}
	if retry.Params["cursor"] != "key-10" || retry.Params["retry_of"] != task.ID {
		t.Fatalf("retry params = %#v", retry.Params)
	}
}

func TestRetryReplayTaskUsesCheckpointCursor(t *testing.T) {
	ctx := context.Background()
	store := NewTenantStore(NewMemoryStore(), "test")
	now := time.Now().UTC()
	task := Task{
		ID:         "task-replay",
		TenantID:   "tenant-a",
		Type:       TaskTypeReplayDeadLetter,
		Status:     TaskStatusFailed,
		Phase:      TaskStatusFailed,
		Params:     map[string]any{"source": "agent"},
		Checkpoint: map[string]any{"next_cursor": "deadletter-key-10"},
		StartedAt:  now,
		UpdatedAt:  now,
		FinishedAt: now,
	}
	if err := store.saveTask(ctx, task); err != nil {
		t.Fatalf("save task: %v", err)
	}
	retry, err := store.RetryTask(ctx, "tenant-a", task.ID)
	if err != nil {
		t.Fatalf("retry task: %v", err)
	}
	if retry.Params["cursor"] != "deadletter-key-10" || retry.Params["retry_of"] != task.ID {
		t.Fatalf("retry params = %#v", retry.Params)
	}
}

func TestTaskCheckpointRoundTrip(t *testing.T) {
	ctx := context.Background()
	store := NewTenantStore(NewMemoryStore(), "test")
	now := time.Now().UTC()
	task := Task{
		ID:         "task-checkpoint",
		TenantID:   "tenant-a",
		Type:       TaskTypeGC,
		Status:     TaskStatusRunning,
		Phase:      "gc",
		Checkpoint: map[string]any{"next_cursor": "key-1", "scanned": 2},
		StartedAt:  now,
		UpdatedAt:  now,
	}
	if err := store.saveTask(ctx, task); err != nil {
		t.Fatalf("save task: %v", err)
	}
	loaded, err := store.GetTask(ctx, "tenant-a", task.ID)
	if err != nil {
		t.Fatalf("get task: %v", err)
	}
	if loaded.Checkpoint["next_cursor"] != "key-1" || loaded.Checkpoint["scanned"] != float64(2) {
		t.Fatalf("checkpoint = %#v", loaded.Checkpoint)
	}
}

func TestTaskRunnerDoesNotOverwritePersistedCancel(t *testing.T) {
	ctx := context.Background()
	store := NewTenantStore(NewMemoryStore(), "test")
	now := time.Now().UTC()
	task := Task{
		ID:            "task-canceled-before-run",
		TenantID:      "tenant-a",
		Type:          TaskTypeExportSnapshot,
		Status:        TaskStatusQueued,
		Phase:         TaskStatusQueued,
		ProgressTotal: 1,
		OwnerID:       store.InstanceID,
		StartedAt:     now,
		UpdatedAt:     now,
	}
	if err := store.saveTask(ctx, task); err != nil {
		t.Fatalf("save task: %v", err)
	}
	if _, err := store.CancelTask(ctx, "tenant-a", task.ID); err != nil {
		t.Fatalf("cancel task: %v", err)
	}
	runCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	store.runTask(runCtx, cancel, task)
	loaded, err := store.GetTask(ctx, "tenant-a", task.ID)
	if err != nil {
		t.Fatalf("get task: %v", err)
	}
	if loaded.Status != TaskStatusCanceled || loaded.Phase != TaskStatusCanceled {
		t.Fatalf("loaded task = %#v", loaded)
	}
}

func TestUpdateTaskProgressSeesPersistedCancel(t *testing.T) {
	ctx := context.Background()
	store := NewTenantStore(NewMemoryStore(), "test")
	now := time.Now().UTC()
	task := Task{
		ID:        "task-progress-canceled",
		TenantID:  "tenant-a",
		Type:      TaskTypeCompact,
		Status:    TaskStatusCanceled,
		Phase:     TaskStatusCanceled,
		StartedAt: now,
		UpdatedAt: now,
	}
	if err := store.saveTask(ctx, task); err != nil {
		t.Fatalf("save task: %v", err)
	}
	if err := store.updateTaskProgress(ctx, task, "compact", 1, 2, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("progress err = %v, want context.Canceled", err)
	}
}

func waitForTask(t *testing.T, ctx context.Context, store *TenantStore, tenantID string, taskID string) Task {
	t.Helper()
	task := waitForTerminalTask(t, ctx, store, tenantID, taskID)
	if task.Status == TaskStatusFailed {
		t.Fatalf("task failed: %#v", task)
	}
	return task
}

func waitForTerminalTask(t *testing.T, ctx context.Context, store *TenantStore, tenantID string, taskID string) Task {
	t.Helper()
	// Parquet restore and audit can outlast two seconds under race or CPU
	// contention. This helper checks terminal state, not a latency SLA.
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var last Task
	for {
		task, err := store.GetTask(ctx, tenantID, taskID)
		if err != nil {
			t.Fatalf("get task after status=%s phase=%s: %v", last.Status, last.Phase, err)
		}
		last = task
		if task.Status != "queued" && task.Status != "running" {
			return task
		}
		select {
		case <-ctx.Done():
			t.Fatalf("task %s did not finish: status=%s phase=%s: %v", taskID, last.Status, last.Phase, ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func assertTaskActionCompleted(t *testing.T, task Task, actionID string) {
	t.Helper()
	if !taskActionCompleted(task, actionID) {
		t.Fatalf("task %s action %q not completed: checkpoint=%#v", task.ID, actionID, task.Checkpoint)
	}
}

func waitForIndexTaskStatus(t *testing.T, ctx context.Context, store *TenantStore, tenantID string, taskID string) IndexTask {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		task, err := store.GetIndexTask(ctx, tenantID, taskID)
		if err != nil {
			t.Fatalf("get index task: %v", err)
		}
		if task.Status != "running" {
			if task.Status != "succeeded" {
				t.Fatalf("index task = %#v", task)
			}
			return task
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("index task %s did not finish", taskID)
	return IndexTask{}
}
