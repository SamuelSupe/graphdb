package storage

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"
)

func seedOrphanIndexTask(t *testing.T, store *TenantStore) IndexTask {
	t.Helper()
	ctx := context.Background()
	store.InstanceID = "graphdb-0"
	store.Backpressure = NewWritePressure(BackpressureConfig{})
	if _, err := store.InitTenant(ctx, "tenant-a"); err != nil {
		t.Fatal(err)
	}
	if err := store.acquireWriterLease(ctx, "tenant-a"); err != nil {
		t.Fatal(err)
	}
	old := time.Now().UTC().Add(-time.Hour)
	task := IndexTask{
		ID: "orphan-index-task", TenantID: "tenant-a", Type: "rebuild",
		Status: "running", Phase: "cleanup", OwnerID: store.InstanceID,
		StartedAt: old, UpdatedAt: old, FinishedAt: old, CatalogVersion: 1141,
	}
	if err := store.saveIndexTask(ctx, task); err != nil {
		t.Fatal(err)
	}
	return task
}

func assertIndexTaskDoesNotBlockIngest(t *testing.T, store *TenantStore, task IndexTask, wantStatus string) {
	t.Helper()
	ctx := context.Background()
	// Exercise the WAL flush path directly: it renews the writer lease before
	// checking backpressure, which must not revive the orphaned index task.
	results, err := store.IngestDurableBatch(ctx, task.TenantID, []IngestBatchEntry{
		{Request: ingestEntityRequest("batch-after-orphan", "host:1")},
	})
	if err != nil {
		t.Fatalf("ingest after task worker exited: %v", err)
	}
	if len(results) != 1 || results[0].Version != 1 || results[0].Applied != 1 {
		t.Fatalf("ingest results = %#v", results)
	}
	loaded, err := store.GetIndexTask(ctx, task.TenantID, task.ID)
	if err != nil {
		t.Fatal(err)
	}
	if loaded.Status != wantStatus || loaded.FinishedAt.IsZero() {
		t.Fatalf("task = %#v, want %s with finish time", loaded, wantStatus)
	}
	if wantStatus == "failed" && loaded.Error != inactiveTaskError {
		t.Fatalf("task error = %q, want inactive task error", loaded.Error)
	}
	if _, err := store.getIndexRebuildRunningMarker(ctx, task.TenantID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("running marker error = %v, want ErrNotFound", err)
	}
}

func TestIndexTaskOrphanWithSameOwnerDoesNotBlockIngest(t *testing.T) {
	for _, restarted := range []bool{false, true} {
		name := "same_process"
		if restarted {
			name = "restarted_same_instance_id"
		}
		t.Run(name, func(t *testing.T) {
			objects := NewMemoryStore()
			store := NewTenantStore(objects, "test")
			task := seedOrphanIndexTask(t, store)
			if restarted {
				store = NewTenantStore(objects, "test")
				store.InstanceID = task.OwnerID
				store.Backpressure = NewWritePressure(BackpressureConfig{})
			}
			logger := &indexTaskTestLogger{}
			store.TaskLogger = logger
			assertIndexTaskDoesNotBlockIngest(t, store, task, "failed")
			if got := logger.count("index_rebuild_task_recovered", task.ID); got != 1 {
				t.Fatalf("recovery logs = %d, want 1", got)
			}
		})
	}
}

func TestIndexTaskFinalizationFailureDoesNotLeavePermanentBackpressure(t *testing.T) {
	for _, failure := range []string{"none", "marker", "task", "both"} {
		t.Run(failure, func(t *testing.T) {
			ctx := context.Background()
			objects := &indexTaskFaultStore{ObjectStore: NewMemoryStore()}
			store := NewTenantStore(objects, "test")
			store.MaxRetries = 2
			task := seedOrphanIndexTask(t, store)
			logger := &indexTaskTestLogger{}
			store.TaskLogger = logger
			store.indexTasks = map[string]IndexTask{task.TenantID: task}
			_, cancel := context.WithCancel(ctx)
			defer cancel()
			store.registerTaskCancel(task.TenantID, task.ID, cancel)
			markerKey := store.indexRebuildRunningTaskKey(task.TenantID)
			taskKey := store.indexTaskKey(task.TenantID, task.ID)
			objects.failedKeys = map[string]bool{
				markerKey: failure == "marker" || failure == "both",
				taskKey:   failure == "task" || failure == "both",
			}
			task.Status, task.Phase = "succeeded", "done"
			finalizeStarted := time.Now().UTC()
			err := store.finishIndexRebuildTask(ctx, task)
			if failure == "none" && err != nil {
				t.Fatal(err)
			}
			if failure != "none" && !errors.Is(err, ErrObjectStoreUnavailable) {
				t.Fatalf("finalize error = %v, want object-store failure", err)
			}
			if failure != "none" && logger.count("index_rebuild_task_finalize_failed", task.ID) != 1 {
				t.Fatal("missing finalization failure log")
			}
			if _, exists := store.indexTasks[task.TenantID]; exists {
				t.Fatal("finished worker retained process-local task entry")
			}
			store.unregisterTaskCancel(task.TenantID, task.ID)
			objects.failedKeys = nil // Object storage becomes available again.
			wantStatus := "succeeded"
			if failure == "task" || failure == "both" {
				wantStatus = "failed" // Never infer success without a durable task result.
			}
			assertIndexTaskDoesNotBlockIngest(t, store, task, wantStatus)
			loaded, err := store.GetIndexTask(ctx, task.TenantID, task.ID)
			if err != nil || loaded.FinishedAt.Before(finalizeStarted) {
				t.Fatalf("finished_at was not refreshed at finalization: %#v, %v", loaded, err)
			}
		})
	}
}

func TestIndexTaskFinalizationPreservesNewerTask(t *testing.T) {
	ctx := context.Background()
	store := NewTenantStore(NewMemoryStore(), "test")
	old := seedOrphanIndexTask(t, store)
	newer := old
	newer.ID = "newer-task"
	if err := store.saveIndexTask(ctx, newer); err != nil {
		t.Fatal(err)
	}
	store.indexTasks = map[string]IndexTask{newer.TenantID: newer}
	old.Status, old.Phase = "succeeded", "done"
	if err := store.finishIndexRebuildTask(ctx, old); err != nil {
		t.Fatal(err)
	}
	marker, err := store.getIndexRebuildRunningMarker(ctx, newer.TenantID)
	if err != nil || marker.ID != newer.ID || marker.Status != "running" {
		t.Fatalf("newer running marker changed: %#v, %v", marker, err)
	}
	if current := store.indexTasks[newer.TenantID]; current.ID != newer.ID {
		t.Fatalf("newer process-local task changed: %#v", current)
	}
}

func TestIndexTaskFinalizationUsesBoundedDetachedContext(t *testing.T) {
	for _, blocked := range []bool{false, true} {
		name := "canceled_worker_context"
		if blocked {
			name = "finalization_timeout"
		}
		t.Run(name, func(t *testing.T) {
			store := NewTenantStore(NewMemoryStore(), "test")
			task := seedOrphanIndexTask(t, store)
			store.indexTasks = map[string]IndexTask{task.TenantID: task}
			logger := &indexTaskTestLogger{}
			store.TaskLogger = logger
			if blocked {
				store.TaskPersistenceTimeout = 20 * time.Millisecond
				slot := store.indexTaskStartSlot(task.TenantID)
				if !acquireTaskSlot(context.Background(), slot) {
					t.Fatal("acquire start slot")
				}
				defer releaseTaskSlot(slot)
			}
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			task.Status, task.Phase = "succeeded", "done"
			err := store.finishIndexRebuildTask(ctx, task)
			wantStatus := "succeeded"
			if blocked {
				wantStatus = "failed"
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("finalize error = %v, want deadline exceeded", err)
				}
				if logger.count("index_rebuild_task_finalize_failed", task.ID) != 1 {
					t.Fatal("missing finalization timeout log")
				}
			} else if err != nil {
				t.Fatalf("worker cancellation prevented finalization: %v", err)
			}
			if _, exists := store.indexTasks[task.TenantID]; exists {
				t.Fatal("finished task retained process-local entry")
			}
			assertIndexTaskDoesNotBlockIngest(t, store, task, wantStatus)
		})
	}
}

func TestIndexTaskRecoveryPersistenceFailureIsLoggedAndRetried(t *testing.T) {
	objects := &indexTaskFaultStore{ObjectStore: NewMemoryStore()}
	store := NewTenantStore(objects, "test")
	task := seedOrphanIndexTask(t, store)
	logger := &indexTaskTestLogger{}
	store.TaskLogger = logger
	objects.failedKeys = map[string]bool{store.indexTaskKey(task.TenantID, task.ID): true}
	loaded, err := store.GetIndexTask(context.Background(), task.TenantID, task.ID)
	if err != nil || loaded.Status != "running" {
		t.Fatalf("must not report recovery before persistence: %#v, %v", loaded, err)
	}
	if logger.count("index_rebuild_task_recovery_failed", task.ID) != 1 {
		t.Fatal("missing recovery persistence failure log")
	}
	objects.failedKeys = nil
	assertIndexTaskDoesNotBlockIngest(t, store, task, "failed")
	if logger.count("index_rebuild_task_recovered", task.ID) != 1 {
		t.Fatal("recovery was not retried after storage became available")
	}
}

func TestIndexTaskRegistersRuntimeBeforePublishing(t *testing.T) {
	ctx := context.Background()
	objects := &indexTaskPutHookStore{ObjectStore: NewMemoryStore()}
	store := NewTenantStore(objects, "test")
	if _, err := store.InitTenant(ctx, "tenant-a"); err != nil {
		t.Fatal(err)
	}
	for range defaultTaskExecutionLimit {
		store.taskExecutionSlots <- struct{}{}
	}
	defer func() {
		for range defaultTaskExecutionLimit {
			<-store.taskExecutionSlots
		}
		shutdownIndexTasks(t, store)
	}()
	var observed IndexTask
	objects.afterPut = func(ctx context.Context, key string, data []byte) {
		if !strings.HasPrefix(key, store.indexTaskPrefix("tenant-a")) {
			return
		}
		task, err := decodeParquetIndexTask(ctx, data)
		if err != nil || task.Phase != "queued" {
			return
		}
		// Simulate a concurrent observer immediately after the object is visible,
		// before publication returns and before the worker is launched.
		observed, err = store.GetIndexTask(ctx, task.TenantID, task.ID)
		if err != nil {
			t.Error(err)
		}
	}
	task, err := store.StartIndexRebuild(ctx, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	if observed.ID != task.ID || observed.Status != "running" || observed.Phase != "queued" {
		t.Fatalf("newly published task was treated as orphan: %#v", observed)
	}
}

func TestIndexTaskPublicationFailureUnregistersRuntime(t *testing.T) {
	ctx := context.Background()
	objects := &indexTaskFaultStore{ObjectStore: NewMemoryStore()}
	store := NewTenantStore(objects, "test")
	if _, err := store.InitTenant(ctx, "tenant-a"); err != nil {
		t.Fatal(err)
	}
	objects.failedKeys = map[string]bool{store.indexRebuildRunningTaskKey("tenant-a"): true}
	if _, err := store.StartIndexRebuild(ctx, "tenant-a"); !errors.Is(err, ErrObjectStoreUnavailable) {
		t.Fatalf("publication error = %v, want storage failure", err)
	}
	store.taskMu.Lock()
	runtimes := len(store.taskCancels)
	store.taskMu.Unlock()
	if runtimes != 0 {
		t.Fatalf("failed publication leaked %d runtime registrations", runtimes)
	}
	shutdownIndexTasks(t, store)
}

func TestIndexTaskCleanupRemainsActiveWithoutFinishedAt(t *testing.T) {
	ctx := context.Background()
	objects := &indexTaskPutHookStore{ObjectStore: NewMemoryStore()}
	store := NewTenantStore(objects, "test")
	store.Backpressure = NewWritePressure(BackpressureConfig{})
	if _, err := store.Commit(ctx, "tenant-a", indexMutations(), CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	cleanup := make(chan IndexTask, 1)
	resume := make(chan struct{})
	var once sync.Once
	defer func() {
		once.Do(func() { close(resume) })
		shutdownIndexTasks(t, store)
	}()
	objects.afterPut = func(ctx context.Context, key string, data []byte) {
		if !strings.HasPrefix(key, store.indexTaskPrefix("tenant-a")) {
			return
		}
		task, err := decodeParquetIndexTask(ctx, data)
		if err == nil && task.Phase == "cleanup" {
			cleanup <- task
			<-resume
		}
	}
	task, err := store.StartIndexRebuild(ctx, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	select {
	case persisted := <-cleanup:
		if !persisted.FinishedAt.IsZero() {
			t.Fatalf("cleanup prematurely has finished_at: %#v", persisted)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("task did not enter cleanup")
	}
	loaded, err := store.GetIndexTask(ctx, task.TenantID, task.ID)
	if err != nil || loaded.Status != "running" || loaded.Phase != "cleanup" {
		t.Fatalf("live cleanup task was recovered: %#v, %v", loaded, err)
	}
	assertBackpressureReason(t, store.CheckWriteBackpressure(ctx, task.TenantID), "index_rebuild_running")
	cleanupReleased := time.Now().UTC()
	once.Do(func() { close(resume) })
	finished := waitIndexTask(t, store, task.ID)
	if finished.Status != "succeeded" || finished.FinishedAt.Before(cleanupReleased) {
		t.Fatalf("final task = %#v", finished)
	}
}

func shutdownIndexTasks(t *testing.T, store *TenantStore) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := store.ShutdownTasks(ctx); err != nil {
		t.Errorf("shutdown tasks: %v", err)
	}
}

type indexTaskFaultStore struct {
	ObjectStore
	failedKeys map[string]bool
}

func (s *indexTaskFaultStore) PutConditional(ctx context.Context, key string, data []byte, condition PutCondition) (ObjectMeta, error) {
	if s.failedKeys[key] {
		return ObjectMeta{}, ErrObjectStoreUnavailable
	}
	return s.ObjectStore.PutConditional(ctx, key, data, condition)
}

type indexTaskPutHookStore struct {
	ObjectStore
	afterPut func(context.Context, string, []byte)
}

func (s *indexTaskPutHookStore) PutConditional(ctx context.Context, key string, data []byte, condition PutCondition) (ObjectMeta, error) {
	meta, err := s.ObjectStore.PutConditional(ctx, key, data, condition)
	if err == nil && s.afterPut != nil {
		s.afterPut(ctx, key, data)
	}
	return meta, err
}

type indexTaskTestLogger struct {
	mu     sync.Mutex
	events []struct{ event, taskID string }
}

func (l *indexTaskTestLogger) InfoContext(_ context.Context, event string, fields map[string]any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	taskID, _ := fields["task_id"].(string)
	l.events = append(l.events, struct{ event, taskID string }{event, taskID})
}

func (l *indexTaskTestLogger) ErrorContext(ctx context.Context, event string, fields map[string]any) {
	l.InfoContext(ctx, event, fields)
}

func (l *indexTaskTestLogger) count(event, taskID string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	count := 0
	for _, entry := range l.events {
		if entry.event == event && entry.taskID == taskID {
			count++
		}
	}
	return count
}
