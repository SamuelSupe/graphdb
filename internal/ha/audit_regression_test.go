package ha

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v2/internal/config"
	"github.com/SamuelSupe/graphdb/v2/internal/httpapi"
	"github.com/SamuelSupe/graphdb/v2/internal/partition"
	"github.com/SamuelSupe/graphdb/v2/internal/replication"
	"github.com/SamuelSupe/graphdb/v2/internal/sharding"
	"github.com/SamuelSupe/graphdb/v2/internal/storage"
)

func TestEnsurePendingFallbackOnCorruptHintCount(t *testing.T) {
	ctx := context.Background()
	files, err := storage.OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { files.Close() })
	app := &Application{Files: files, ShardID: "home", Store: storage.NewTenantStore(files, "graphdb")}
	key := app.ingestKey("tenant-a", "src", "col", "b1", 1)
	rec := acceptedRequest{
		Partitioned: true,
		Tenant:      "tenant-a",
		Generation:  1,
		Index:       1,
		State:       "accepted",
		Request:     storage.IngestRequest{Source: "src", CollectorID: "col", BatchID: "b1"},
	}
	data, err := json.Marshal(rec)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := files.ApplyReplicated(ctx, 1, "seed", time.Unix(1, 0).UTC(), func(tx context.Context) ([]byte, error) {
		if err := files.Put(tx, key, data); err != nil {
			return nil, err
		}
		// Persist a corrupt spilled hint whose Count disagrees with canonical receipts.
		return nil, files.SetReplicationIngestQueue(tx, &storage.ReplicationIngestQueue{
			Count:   99,
			Spilled: true,
		})
	}); err != nil {
		t.Fatal(err)
	}

	pending, err := app.pendingSnapshot(ctx)
	if err != nil {
		t.Fatalf("ensurePending fallback failed on corrupt hint count: %v", err)
	}
	if len(pending) != 1 {
		t.Fatalf("expected 1 recovered pending receipt, got %d", len(pending))
	}
	if _, ok := pending[key]; !ok {
		t.Fatalf("expected recovered key %q in pending map", key)
	}
}

func TestShardingMutatesReceiptsClassification(t *testing.T) {
	for _, op := range []string{"install", "retire", "discard"} {
		body, _ := json.Marshal(map[string]string{"operation": op})
		if !shardingMutatesReceipts(body) {
			t.Errorf("expected operation %q to mutate receipts", op)
		}
	}
	for _, op := range []string{"own", "reserve", "freeze", "activate", "thaw", "stage"} {
		body, _ := json.Marshal(map[string]string{"operation": op})
		if shardingMutatesReceipts(body) {
			t.Errorf("expected operation %q NOT to mutate receipts", op)
		}
	}
}

func TestClusterReadRouteClassifiesReadOnlyPostEndpoints(t *testing.T) {
	readPaths := []string{
		"/cluster/graph/read",
		"/cluster/graph/read-batch",
		"/cluster/graph/input",
		"/cluster/graph/pages",
		"/cluster/export",
		"/cluster/export/manifest",
		"/cluster/export/chunk",
	}
	for _, p := range readPaths {
		req := httptest.NewRequest(http.MethodPost, p, nil)
		if !clusterReadRoute(req) {
			t.Errorf("expected POST %s to be classified as read-only", p)
		}
	}
	for _, p := range []string{"/cluster/action", "/cluster/graph/action", "/cluster/graph/enable"} {
		req := httptest.NewRequest(http.MethodPost, p, nil)
		if clusterReadRoute(req) {
			t.Errorf("expected POST %s to be classified as mutation", p)
		}
	}
}

func TestInvalidTenantWithReadGenerationDoesNotPoisonCluster(t *testing.T) {
	ctx := context.Background()
	files, err := storage.OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = files.Close() })
	store := storage.NewTenantStore(files, "graphdb")
	api := &httpapi.Server{Store: store}
	app := &Application{Files: files, Store: store, Handler: api.InternalHandler()}

	badCmd := command{
		ID:                 "bad-gen-cmd",
		Kind:               "http",
		At:                 time.Unix(1, 0).UTC(),
		Method:             http.MethodPost,
		URI:                "/v1/commits",
		Tenant:             "bad/tenant",
		ExpectedGeneration: 1,
		Header:             http.Header{"X-Tenant-ID": []string{"bad/tenant"}, "Content-Type": []string{"application/json"}},
		Body:               []byte(`{}`),
	}
	badRaw, err := json.Marshal(badCmd)
	if err != nil {
		t.Fatal(err)
	}
	results, fatalErr := app.ApplyTypedBatch(ctx, []replication.ApplyEntry{{Index: 1, Data: badRaw}})
	if fatalErr != nil {
		t.Fatalf("invalid cmd.Tenant with ExpectedGeneration poisoned ApplyTypedBatch: %v", fatalErr)
	}
	if len(results) != 1 || results[0].Rejected == nil {
		t.Fatalf("expected deterministic rejection without fatal error, got %+v", results)
	}
	var res httpResult
	if err := json.Unmarshal(results[0].ResponseBytes(), &res); err != nil {
		t.Fatalf("decode rejected result: %v", err)
	}
	if res.Status != http.StatusBadRequest {
		t.Fatalf("status=%d want=%d body=%s", res.Status, http.StatusBadRequest, string(res.Body))
	}

	// Follow-up valid command must still apply cleanly.
	goodCmd := command{
		ID:     "good-tenant-cmd",
		Kind:   "http",
		At:     time.Unix(2, 0).UTC(),
		Method: http.MethodPost,
		URI:    "/v1/tenants",
		Tenant: "tenant-ok",
		Header: http.Header{"Content-Type": []string{"application/json"}},
		Body:   []byte(`{"tenant_id":"tenant-ok"}`),
	}
	goodRaw, err := json.Marshal(goodCmd)
	if err != nil {
		t.Fatal(err)
	}
	results, fatalErr = app.ApplyTypedBatch(ctx, []replication.ApplyEntry{{Index: 2, Data: goodRaw}})
	if fatalErr != nil || len(results) != 1 || results[0].Rejected != nil {
		t.Fatalf("subsequent valid apply failed: results=%+v fatal=%v", results, fatalErr)
	}

	// End-to-end non-sharded HA checks: ServeRoute + serveRead reject invalid tenants with 400.
	group := newTestCluster(t, false)
	leader := group.leader(-1)
	badWrite := httptest.NewRequest(http.MethodPost, "/v1/commits", strings.NewReader(`{}`))
	badWrite.Header.Set("Content-Type", "application/json")
	badWrite.Header.Set("X-Tenant-ID", "bad/tenant")
	badWrite.Header.Set("X-GraphDB-Read-Generation", "1")
	w := httptest.NewRecorder()
	group.nodes[leader].handler.ServeHTTP(w, badWrite)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("ServeRoute bad tenant + read generation: status=%d want=400 body=%s", w.Code, w.Body.String())
	}

	badRead := httptest.NewRequest(http.MethodGet, "/v1/entities", nil)
	badRead.Header.Set("X-Tenant-ID", "bad/tenant")
	w = httptest.NewRecorder()
	group.nodes[leader].handler.ServeHTTP(w, badRead)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("serveRead bad tenant: status=%d want=400 body=%s", w.Code, w.Body.String())
	}

	// Cluster remains operational after rejected invalid-tenant requests.
	group.mustRequest(leader, http.MethodPost, "/v1/tenants", `{"tenant_id":"tenant-a"}`, http.StatusOK)
	group.mustRequest(leader, http.MethodPost, "/v1/commits", `{"mutations":{"upsert_entities":[{"id":"host:1","kind":"host"}]}}`, http.StatusOK)
}

func TestBatchStatusRejectsEmptySegmentsAndInvalidTenant(t *testing.T) {
	files, err := storage.OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = files.Close() })
	store := storage.NewTenantStore(files, "graphdb")
	c := &Cluster{App: &Application{Files: files, Store: store}, WAL: true}

	for _, tc := range []struct {
		name   string
		target string
		tenant string
	}{
		{name: "empty_source", target: "/v1/ingest/batches//col/b1", tenant: "tenant-a"},
		{name: "empty_collector", target: "/v1/ingest/batches/src//b1", tenant: "tenant-a"},
		{name: "empty_batch", target: "/v1/ingest/batches/src/col/", tenant: "tenant-a"},
		{name: "missing_tenant", target: "/v1/ingest/batches/src/col/b1", tenant: ""},
		{name: "invalid_tenant", target: "/v1/ingest/batches/src/col/b1", tenant: "bad/tenant"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, tc.target, nil)
			if tc.tenant != "" {
				req.Header.Set("X-Tenant-ID", tc.tenant)
			}
			rec := httptest.NewRecorder()
			c.batchStatus(rec, req)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("status=%d want=400 body=%s", rec.Code, rec.Body.String())
			}
		})
	}
}

func TestScheduleHAMaintenancePassesDeadLetterKeyAndCleanupIndexOrphansAndFailsClosed(t *testing.T) {
	group := newTestCluster(t, false)
	leader := group.leader(-1)
	group.mustRequest(leader, http.MethodPost, "/v1/tenants", `{"tenant_id":"tenant-a"}`, http.StatusOK)
	group.mustRequest(leader, http.MethodPost, "/v1/commits", `{"mutations":{"upsert_entities":[{"id":"host:1","kind":"host"}]}}`, http.StatusOK)

	c := group.nodes[leader].cluster
	ctx := context.Background()
	cfg := storage.DefaultTenantConfig()
	gcInterval := int64(60)
	deadLetterMaxAge := int64(1234)
	cleanupOrphans := false
	cfg.Maintenance.GCIntervalSeconds = &gcInterval
	cfg.Maintenance.DeadLetterMaxAgeSeconds = &deadLetterMaxAge
	cfg.Maintenance.CleanupIndexOrphans = &cleanupOrphans
	cfgBody, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	group.mustRequest(leader, http.MethodPut, "/v1/tenant-config", string(cfgBody), http.StatusOK)

	t0 := time.Date(2026, 12, 25, 0, 0, 0, 0, time.UTC)
	lastGC := make(map[string]time.Time)
	c.scheduleHAMaintenanceOnce(ctx, t0, lastGC)
	t1 := t0.Add(2 * time.Minute)
	c.scheduleHAMaintenanceOnce(ctx, t1, lastGC)

	tasks, err := c.App.Store.ListTasks(ctx, "tenant-a", storage.TaskListOptions{Type: storage.TaskTypeGC})
	if err != nil {
		t.Fatal(err)
	}
	if len(tasks) == 0 {
		t.Fatal("expected scheduled GC task to be queued")
	}
	params := tasks[0].Params
	if _, hasTypo := params["dead_letter_max_age_seconds"]; hasTypo {
		t.Fatalf("unexpected typo key dead_letter_max_age_seconds in GC params: %+v", params)
	}
	if got, ok := params["deadletter_max_age_seconds"]; !ok || got != float64(1234) {
		t.Fatalf("deadletter_max_age_seconds=%#v want=1234 (params=%+v)", got, params)
	}
	if got, ok := params["cleanup_index_orphans"]; !ok || got != false {
		t.Fatalf("cleanup_index_orphans=%#v want=false (params=%+v)", got, params)
	}

	// Verify fail-closed when GetGraph returns a non-NotFound descriptor error in sharded mode.
	shardFiles, err := storage.OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = shardFiles.Close() })
	shardStore := storage.NewTenantStore(shardFiles, "graphdb")
	if _, err := shardStore.InitTenant(ctx, "tenant-corrupt"); err != nil {
		t.Fatal(err)
	}
	shardApp := &Application{Files: shardFiles, Store: shardStore, ShardID: "shard-a"}
	ownerBytes, _ := json.Marshal(sharding.Ownership{Epoch: 1, State: "active"})
	if err := shardFiles.Put(ctx, shardApp.ownershipKey("tenant-corrupt"), ownerBytes); err != nil {
		t.Fatal(err)
	}
	if err := shardFiles.Put(ctx, "graphdb/control/graphs/tenant-corrupt/graph.json", []byte("{not-json")); err != nil {
		t.Fatal(err)
	}
	// Cluster.Node is nil so any attempt to propose a task would panic.
	shardCluster := &Cluster{App: shardApp, config: config.RaftConfig{ShardID: "shard-a", Protocol: 5}}
	shardLastGC := map[string]time.Time{"tenant-corrupt": t0}
	shardCluster.scheduleHAMaintenanceOnce(ctx, t1, shardLastGC)
	if !shardLastGC["tenant-corrupt"].Equal(t0) {
		t.Fatalf("corrupt graph descriptor was not skipped fail-closed: lastGC=%v", shardLastGC["tenant-corrupt"])
	}
}

func putPartitionGraphForTest(t *testing.T, files *storage.FileStore, g partition.Graph) {
	t.Helper()
	raw, err := json.Marshal(g)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(raw)
	envelope, err := json.Marshal(struct {
		Digest string          `json:"digest"`
		Data   json.RawMessage `json:"data"`
	}{
		Digest: hex.EncodeToString(sum[:]),
		Data:   raw,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := files.Put(context.Background(), "graphdb/control/graphs/"+g.Tenant+"/graph.json", envelope); err != nil {
		t.Fatal(err)
	}
}

func TestPartitionedTenantInfoEnforcesTenantScope(t *testing.T) {
	ctx := context.Background()
	files, err := storage.OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = files.Close() })
	store := storage.NewTenantStore(files, "graphdb")
	if _, err := store.InitTenant(ctx, "tenant-a"); err != nil {
		t.Fatal(err)
	}
	app := &Application{Files: files, Store: store, ShardID: "shard-a"}
	putPartitionGraphForTest(t, files, partition.Graph{
		Format:     partition.FormatVersion,
		Tenant:     "tenant-a",
		Generation: 3,
		State:      "active",
		Version:    7,
	})
	c := &Cluster{App: app, config: config.RaftConfig{ShardID: "shard-a", Protocol: 5}, requireTenantScope: true}

	for _, tc := range []struct {
		name       string
		scopeHdr   string
		admin      bool
		wantStatus int
	}{
		{name: "mismatched_scope", scopeHdr: "tenant-b", admin: false, wantStatus: http.StatusForbidden},
		{name: "mismatched_scope_even_admin", scopeHdr: "tenant-b", admin: true, wantStatus: http.StatusForbidden},
		{name: "missing_scope_non_admin", scopeHdr: "", admin: false, wantStatus: http.StatusForbidden},
		{name: "missing_scope_admin", scopeHdr: "", admin: true, wantStatus: http.StatusOK},
		{name: "matching_scope", scopeHdr: "tenant-a", admin: false, wantStatus: http.StatusOK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reqCtx := ctx
			if tc.admin {
				reqCtx = storage.WithAdminAuthorized(reqCtx)
			}
			req := httptest.NewRequest(http.MethodGet, "/v1/tenants/tenant-a", nil).WithContext(reqCtx)
			if tc.scopeHdr != "" {
				req.Header.Set("X-Tenant-ID", tc.scopeHdr)
			}
			rec := httptest.NewRecorder()
			if !c.servePartitionedGraph(rec, req, nil, "tenant-a") {
				t.Fatal("expected servePartitionedGraph to handle partitioned tenant")
			}
			if rec.Code != tc.wantStatus {
				t.Fatalf("status=%d want=%d body=%s", rec.Code, tc.wantStatus, rec.Body.String())
			}
			if tc.wantStatus == http.StatusOK {
				var info storage.TenantInfo
				if err := json.Unmarshal(rec.Body.Bytes(), &info); err != nil {
					t.Fatalf("decode info: %v", err)
				}
				if info.ManifestVersion != 7 {
					t.Fatalf("manifest_version=%d want=7", info.ManifestVersion)
				}
			}
		})
	}
}

func TestCheckCloneOwnershipRejectsPartitionedTarget(t *testing.T) {
	ctx := context.Background()
	files, err := storage.OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = files.Close() })
	store := storage.NewTenantStore(files, "graphdb")
	app := &Application{Files: files, Store: store, ShardID: "shard-a"}

	ownerBytes, _ := json.Marshal(sharding.Ownership{Epoch: 2, State: "active"})
	if err := files.Put(ctx, app.ownershipKey("target-part"), ownerBytes); err != nil {
		t.Fatal(err)
	}
	if err := files.Put(ctx, app.ownershipKey("target-plain"), ownerBytes); err != nil {
		t.Fatal(err)
	}
	putPartitionGraphForTest(t, files, partition.Graph{
		Format:     partition.FormatVersion,
		Tenant:     "target-part",
		Generation: 1,
		State:      "initializing",
	})

	if err := app.checkCloneOwnership(ctx, []byte(`{"target_tenant_id":"target-part"}`), "2"); !errors.Is(err, storage.ErrConflict) {
		t.Fatalf("expected ErrConflict cloning into partitioned target, got %v", err)
	}
	if err := app.checkCloneOwnership(ctx, []byte(`{"target_tenant_id":"target-plain"}`), "2"); err != nil {
		t.Fatalf("expected ordinary target clone check to pass, got %v", err)
	}
}

func TestVisitTenantIngestReceiptsDoesNotRaceOnPendingDirty(t *testing.T) {
	ctx := context.Background()
	files, err := storage.OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = files.Close() })
	store := storage.NewTenantStore(files, "graphdb")
	app := &Application{
		Files:               files,
		Store:               store,
		ShardID:             "shard-a",
		tenantReceipts:      map[string]map[string]struct{}{"tenant-a": {"missing-1": {}, "missing-2": {}}},
		tenantReceiptOwners: map[string]string{"missing-1": "tenant-a", "missing-2": "tenant-a"},
		pendingDirty:        false,
	}

	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			app.mu.RLock()
			defer app.mu.RUnlock()
			_ = app.pendingDirty
			if err := app.visitTenantIngestReceipts(ctx, "tenant-a", func(storage.ObjectInfo, acceptedRequest) error { return nil }); err != nil {
				t.Errorf("visitTenantIngestReceipts: %v", err)
			}
		}()
	}
	wg.Wait()

	if app.pendingDirty {
		t.Fatal("evicting missing receipt under RLock must not mutate pendingDirty")
	}
	app.tenantReceiptsMu.Lock()
	remaining := len(app.tenantReceipts["tenant-a"])
	app.tenantReceiptsMu.Unlock()
	if remaining != 0 {
		t.Fatalf("expected missing receipts evicted, remaining=%d", remaining)
	}
}

func TestReplicateRestoreTransientErrorDoesNotFailTask(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	files, err := storage.OpenFileStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = files.Close() })
	store := storage.NewTenantStore(files, "graphdb")
	app := &Application{Files: files, Store: store, MaxSnapshotBytes: 64 << 20}
	// Node is nil; proposing a permanent task failure would panic.
	c := &Cluster{App: app}

	task := storage.Task{ID: "restore-1", TenantID: "tenant-a", Type: storage.TaskTypeTenantRestore}
	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	if err := c.replicateRestore(canceledCtx, task, []byte("backup-bytes"), 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled on transient Files.Get, got %v", err)
	}

	if os.Geteuid() != 0 {
		// Unreadable regular manifest file triggers non-NotFound Files.Get error without proposing failure.
		input := []byte("backup-bytes")
		prefix1 := app.restorePrefix(task.TenantID, task.ID)
		if err := files.Put(ctx, prefix1+"manifest.json", []byte(`{}`)); err != nil {
			t.Fatal(err)
		}
		manifestPath := filepath.Join(dir, prefix1+"manifest.json")
		if err := os.Chmod(manifestPath, 0o000); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(manifestPath, 0o644) })
		if err := c.replicateRestore(ctx, task, input, 1); err == nil {
			t.Fatal("expected transient Files.Get error on manifest to be returned")
		}

		// Also verify transient Files.Get error on staged part returns without proposing failure.
		task2 := storage.Task{ID: "restore-2", TenantID: "tenant-a", Type: storage.TaskTypeTenantRestore}
		sum := sha256.Sum256(input)
		manifestRaw, err := json.Marshal(restoreManifest{
			Bytes:      int64(len(input)),
			SHA256:     hex.EncodeToString(sum[:]),
			Generation: 1,
		})
		if err != nil {
			t.Fatal(err)
		}
		prefix2 := app.restorePrefix(task2.TenantID, task2.ID)
		if err := files.Put(ctx, prefix2+"manifest.json", manifestRaw); err != nil {
			t.Fatal(err)
		}
		partKey := restorePartKey(prefix2, 0)
		if err := files.Put(ctx, partKey, []byte("stale")); err != nil {
			t.Fatal(err)
		}
		partPath := filepath.Join(dir, partKey)
		if err := os.Chmod(partPath, 0o000); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(partPath, 0o644) })
		if err := c.replicateRestore(ctx, task2, input, 1); err == nil {
			t.Fatal("expected transient Files.Get error on part 0 to be returned")
		}

		// Verify transient Files.List error returns without proposing permanent task failure.
		listDir := t.TempDir()
		listFiles, err := storage.OpenFileStore(listDir)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = listFiles.Close() })
		unreadable := filepath.Join(listDir, "unreadable-dir")
		if err := os.MkdirAll(unreadable, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(unreadable, 0o000); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(unreadable, 0o755) })
		listCluster := &Cluster{App: &Application{Files: listFiles, Store: storage.NewTenantStore(listFiles, "graphdb"), MaxSnapshotBytes: 64 << 20}}
		task3 := storage.Task{ID: "restore-3", TenantID: "tenant-a", Type: storage.TaskTypeTenantRestore}
		if err := listCluster.replicateRestore(ctx, task3, input, 1); err == nil {
			t.Fatal("expected transient Files.List error to be returned")
		}
	}
}

func TestBufferedFragmentJournalIsNoopAndBatchErrorsSetHeader(t *testing.T) {
	ctx := context.Background()
	files, err := storage.OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = files.Close() })
	store := storage.NewTenantStore(files, "graphdb")
	app := &Application{Files: files, Store: store, ShardID: "shard-a"}

	if _, err := files.ApplyReplicated(ctx, 1, "bf-test", time.Unix(1, 0).UTC(), func(tx context.Context) ([]byte, error) {
		bf := &bufferedFragment{FileStore: files, writes: make(map[string][]byte)}
		// Embedded FileStore.JournalReplicatedObjects rejects invalid keys; bufferedFragment must no-op.
		if err := bf.JournalReplicatedObjects(tx, []string{"../invalid-key"}); err != nil {
			t.Fatalf("bufferedFragment.JournalReplicatedObjects leaked to embedded FileStore: %v", err)
		}
		if err := files.JournalReplicatedObjects(tx, []string{"../invalid-key"}); err == nil {
			t.Fatal("expected FileStore.JournalReplicatedObjects to reject invalid key")
		}
		return nil, nil
	}); err != nil {
		t.Fatal(err)
	}

	data, err := app.applyFragmentBatch(ctx, command{Tenant: "tenant-a", Body: []byte(`[]`)}, nil)
	if err != nil {
		t.Fatalf("applyFragmentBatch empty: %v", err)
	}
	var res httpResult
	if err := json.Unmarshal(data, &res); err != nil {
		t.Fatal(err)
	}
	if res.Status != http.StatusBadRequest || res.Header.Get("X-GraphDB-Error-Code") != "bad_request" {
		t.Fatalf("unexpected empty-batch error response: status=%d header=%v body=%s", res.Status, res.Header, string(res.Body))
	}
	var body map[string]any
	if err := json.Unmarshal(res.Body, &body); err != nil {
		t.Fatal(err)
	}
	if _, hasMsg := body["message"]; !hasMsg {
		t.Fatalf("expected message field in fragment batch error body: %+v", body)
	}
	if _, hasRetryable := body["retryable"]; !hasRetryable {
		t.Fatalf("expected retryable field in fragment batch error body: %+v", body)
	}
}
