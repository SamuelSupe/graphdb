package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"github.com/SamuelSupe/graphdb/v3/internal/storage"
)

type taskLookupErrorStore struct {
	storage.ObjectStore
	err error
}

func (s taskLookupErrorStore) GetWithMeta(context.Context, string) ([]byte, storage.ObjectMeta, error) {
	return nil, storage.ObjectMeta{}, s.err
}

func TestHTTPTaskLookupPreservesStorageErrors(t *testing.T) {
	for _, test := range []struct {
		name   string
		err    error
		status int
		code   ErrorCode
	}{
		{"missing", storage.ErrNotFound, http.StatusNotFound, ErrorCodeNotFound},
		{"canceled", context.Canceled, statusClientClosedRequest, ErrorCodeRequestCanceled},
		{"deadline", context.DeadlineExceeded, http.StatusGatewayTimeout, ErrorCodeRequestTimeout},
		{"unavailable", storage.ErrObjectStoreUnavailable, http.StatusServiceUnavailable, ErrorCodeObjectStoreUnavailable},
		{"private IO failure", errors.New("read /private/tenant/tasks: device error"), http.StatusInternalServerError, ErrorCodeInternal},
	} {
		t.Run(test.name, func(t *testing.T) {
			store := storage.NewTenantStore(taskLookupErrorStore{ObjectStore: storage.NewMemoryStore(), err: test.err}, "test")
			request := httptest.NewRequest(http.MethodGet, "/v1/tasks/task-a", nil)
			request.Header.Set("X-Tenant-ID", "tenant-a")
			response := httptest.NewRecorder()
			(&Server{Store: store, Mode: "all"}).task(response, request)
			var body ErrorResponse
			decodeResponse(t, response, &body)
			if response.Code != test.status || body.Code != test.code || strings.Contains(body.Message, "/private/") {
				t.Fatalf("task lookup: status=%d body=%+v", response.Code, body)
			}
		})
	}
}

func TestHTTPTaskStartGetAndList(t *testing.T) {
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	if _, err := store.CommitWithReport(context.Background(), "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}},
	}, storage.CommitOptions{}); err != nil {
		t.Fatalf("commit: %v", err)
	}
	handler := (&Server{Store: store, Mode: "all"}).Handler()
	start := serveJSON(handler, http.MethodPost, "/v1/tasks", "tenant-a", TaskStartRequest{Type: storage.TaskTypeExportSnapshot})
	if start.Code != http.StatusAccepted {
		t.Fatalf("start status = %d body=%s", start.Code, start.Body.String())
	}
	var task storage.Task
	if err := json.Unmarshal(start.Body.Bytes(), &task); err != nil {
		t.Fatalf("decode task: %v", err)
	}
	task = waitForHTTPTask(t, store, "tenant-a", task.ID)
	get := serveJSON(handler, http.MethodGet, "/v1/tasks/"+task.ID, "tenant-a", nil)
	if get.Code != http.StatusOK || !strings.Contains(get.Body.String(), `"status":"succeeded"`) {
		t.Fatalf("get status = %d body=%s", get.Code, get.Body.String())
	}
	list := serveJSON(handler, http.MethodGet, "/v1/tasks?type=export_snapshot&status=succeeded", "tenant-a", nil)
	if list.Code != http.StatusOK || !strings.Contains(list.Body.String(), task.ID) {
		t.Fatalf("list status = %d body=%s", list.Code, list.Body.String())
	}
}

func TestHTTPTaskStartRejectedInReaderMode(t *testing.T) {
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	handler := (&Server{Store: store, Mode: "reader"}).Handler()
	rr := serveJSON(handler, http.MethodPost, "/v1/tasks", "tenant-a", TaskStartRequest{Type: storage.TaskTypeCompact})
	if rr.Code != http.StatusMethodNotAllowed {
		t.Fatalf("start status = %d body=%s", rr.Code, rr.Body.String())
	}
	list := serveJSON(handler, http.MethodGet, "/v1/tasks", "tenant-a", nil)
	if list.Code != http.StatusOK {
		t.Fatalf("list status = %d body=%s", list.Code, list.Body.String())
	}
	cancel := serveJSON(handler, http.MethodPost, "/v1/tasks/task-a/cancel", "tenant-a", nil)
	if cancel.Code != http.StatusMethodNotAllowed {
		t.Fatalf("cancel status = %d body=%s", cancel.Code, cancel.Body.String())
	}
}

func TestHTTPTenantRestoreDrillStartsTask(t *testing.T) {
	ctx := context.Background()
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	if _, err := store.CommitWithReport(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}},
	}, storage.CommitOptions{}); err != nil {
		t.Fatalf("commit: %v", err)
	}
	handler := (&Server{Store: store, Mode: "all"}).Handler()
	start := serveJSON(handler, http.MethodPost, "/v1/tenants/tenant-a/restore-drill", "tenant-a", tenantRestoreDrillRequest{DryRun: true})
	if start.Code != http.StatusAccepted {
		t.Fatalf("start status = %d body=%s", start.Code, start.Body.String())
	}
	var task storage.Task
	if err := json.Unmarshal(start.Body.Bytes(), &task); err != nil {
		t.Fatalf("decode task: %v", err)
	}
	if task.Type != storage.TaskTypeTenantRestoreDrill {
		t.Fatalf("task type = %q", task.Type)
	}
	task = waitForHTTPTask(t, store, "tenant-a", task.ID)
	if task.Result["status"] != "dry_run" {
		t.Fatalf("restore drill result = %#v", task.Result)
	}
}

func waitForHTTPTask(t *testing.T, store *storage.TenantStore, tenantID string, taskID string) storage.Task {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		task, err := store.GetTask(context.Background(), tenantID, taskID)
		if err != nil {
			t.Fatalf("get task: %v", err)
		}
		if task.Status != "queued" && task.Status != "running" {
			if task.Status == "failed" {
				t.Fatalf("task failed: %#v", task)
			}
			return task
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("task %s did not finish", taskID)
	return storage.Task{}
}

func TestScopedRestoreTaskCannotOverrideSource(t *testing.T) {
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	defer store.ShutdownTasks(context.Background())
	handler := (&Server{Store: store, Mode: "all"}).Handler()
	response := serveJSON(handler, http.MethodPost, "/v1/tasks", "tenant-a", TaskStartRequest{
		Type: " tenant_restore ", Params: map[string]any{"backup_key": "foreign/backup.parquet", "required_source_tenant": "tenant-b", "dry_run": true},
	})
	if response.Code != http.StatusAccepted {
		t.Fatalf("start = %d: %s", response.Code, response.Body.String())
	}
	var task storage.Task
	if err := json.Unmarshal(response.Body.Bytes(), &task); err != nil {
		t.Fatal(err)
	}
	if task.Params["required_source_tenant"] != "tenant-a" {
		t.Fatalf("source scope was overridden: %+v", task.Params)
	}
	for _, param := range []string{"target_tenant_id", "target_prefix"} {
		response = serveJSON(handler, http.MethodPost, "/v1/tasks", "tenant-a", TaskStartRequest{
			Type: " tenant_restore_drill ", Params: map[string]any{param: "tenant-b"},
		})
		if response.Code != http.StatusForbidden {
			t.Fatalf("explicit target %s = %d: %s", param, response.Code, response.Body.String())
		}
	}
}

type pausedRestoreStore struct {
	storage.ObjectStore
	purged  atomic.Bool
	reached chan struct{}
	resume  chan struct{}
}

func (s *pausedRestoreStore) Delete(ctx context.Context, key string) error {
	if key == "test/tenants/tenant-a/manifest.parquet" {
		s.purged.Store(true)
		s.pause(ctx)
	}
	return s.ObjectStore.Delete(ctx, key)
}

func (s *pausedRestoreStore) PutConditional(ctx context.Context, key string, data []byte, cond storage.PutCondition) (storage.ObjectMeta, error) {
	if key == "test/tenants/tenant-a/manifest.parquet" && s.purged.Swap(false) {
		s.pause(ctx)
	}
	return s.ObjectStore.PutConditional(ctx, key, data, cond)
}

func (s *pausedRestoreStore) pause(ctx context.Context) {
	select {
	case s.reached <- struct{}{}:
		<-s.resume
	case <-ctx.Done():
	}
}

func TestHTTPRestoreTaskPollingDuringOverwrite(t *testing.T) {
	ctx := context.Background()
	objects := &pausedRestoreStore{ObjectStore: storage.NewMemoryStore(), reached: make(chan struct{}), resume: make(chan struct{})}
	store := storage.NewTenantStore(objects, "test")
	defer store.ShutdownTasks(ctx)
	defer close(objects.resume)
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}},
	}, storage.CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	backup, err := store.StartTask(ctx, "tenant-a", storage.TaskTypeTenantBackup, nil)
	if err != nil {
		t.Fatal(err)
	}
	backup = waitForHTTPTask(t, store, "tenant-a", backup.ID)
	handler := (&Server{Store: store, Mode: "all"}).Handler()
	start := serveJSON(handler, http.MethodPost, "/v1/tenants/tenant-a/restore", "tenant-a",
		map[string]any{"backup_key": backup.ResultKey, "overwrite": true})
	if start.Code != http.StatusAccepted {
		t.Fatalf("start = %d: %s", start.Code, start.Body)
	}
	var restore storage.Task
	decodeResponse(t, start, &restore)
	// The restore holds the exclusive graph read view during this entire phase.
	pollCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	poll := func(path string) *httptest.ResponseRecorder {
		req := httptest.NewRequestWithContext(pollCtx, http.MethodGet, path, nil)
		req.Header.Set("X-Tenant-ID", "tenant-a")
		out := httptest.NewRecorder()
		handler.ServeHTTP(out, req)
		return out
	}
	reader := storage.NewTenantStore(objects, "test")
	defer reader.StopBackground()
	reader.LifecycleCacheTTL = time.Minute
	for _, blocked := range []int{http.StatusGone, http.StatusConflict} {
		select {
		case <-objects.reached:
		case <-pollCtx.Done():
			t.Fatal("restore did not reach the expected phase")
		}
		got := poll("/v1/tasks/" + restore.ID)
		var task storage.Task
		decodeResponse(t, got, &task)
		if got.Code != http.StatusOK || task.ID != restore.ID || task.Status != storage.TaskStatusRunning {
			t.Fatalf("restore task = %d: %s", got.Code, got.Body)
		}
		for _, path := range []string{"/v1/entities/host:a", "/v1/tasks/" + backup.ID} {
			if rr := poll(path); rr.Code != blocked {
				t.Fatalf("%s = %d: %s", path, rr.Code, rr.Body)
			}
		}
		if blocked == http.StatusConflict {
			if status, err := reader.TenantStatus(ctx, "tenant-a"); err != nil || status != storage.TenantStatusInitializing {
				t.Fatalf("reader lifecycle state = %q, %v", status, err)
			}
		}
		objects.resume <- struct{}{}
	}
	waitForHTTPTask(t, store, "tenant-a", restore.ID)
	handler = (&Server{Store: reader, Mode: "reader"}).Handler()
	if got := poll("/v1/tasks/" + restore.ID); got.Code != http.StatusOK {
		t.Fatalf("reader with cached initializing state after activation = %d: %s", got.Code, got.Body)
	}
}
