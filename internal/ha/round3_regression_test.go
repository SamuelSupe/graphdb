package ha

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/storage"
)

func TestDecodePrepareIngestRequestRejectsTrailingTokens(t *testing.T) {
	valid := []byte(`{"source":"s1","collector_id":"c1","batch_id":"b1","items":[]}`)
	if _, err := decodePrepareIngestRequest("default", valid); err != nil {
		t.Fatalf("expected valid ingest request, got %v", err)
	}
	trailing := []byte(`{"source":"s1","collector_id":"c1","batch_id":"b1","items":[]}{"extra":1}`)
	if _, err := decodePrepareIngestRequest("default", trailing); err == nil {
		t.Fatal("expected trailing JSON token to be rejected")
	}
}

func TestPartitionIngestAfterUsesTenantIndex(t *testing.T) {
	app := &Application{
		pending:                    make(map[string]pendingAcceptance),
		pendingByTenant:            make(map[string]tenantPendingStats),
		pendingPartitionedByTenant: make(map[string]map[string]struct{}),
		pendingIngestAliases:       make(map[string][]string),
	}
	app.updatePendingAcceptance("k1", true, pendingAcceptance{partitioned: true, tenant: "t1", generation: 2, index: 10})
	app.updatePendingAcceptance("k2", true, pendingAcceptance{partitioned: true, tenant: "t1", generation: 2, index: 20})
	app.updatePendingAcceptance("k3", true, pendingAcceptance{partitioned: true, tenant: "t2", generation: 2, index: 5})
	app.updatePendingAcceptance("k4", true, pendingAcceptance{partitioned: false, tenant: "t1", generation: 2, index: 1})

	ctx := context.Background()
	first, err := app.partitionIngestAfter(ctx, "t1", 2, 0)
	if err != nil || first != "k1" {
		t.Fatalf("expected k1, got %q err=%v", first, err)
	}
	next, err := app.partitionIngestAfter(ctx, "t1", 2, 10)
	if err != nil || next != "k2" {
		t.Fatalf("expected k2, got %q err=%v", next, err)
	}
	app.updatePendingAcceptance("k1", false, pendingAcceptance{})
	first, err = app.partitionIngestAfter(ctx, "t1", 2, 0)
	if err != nil || first != "k2" {
		t.Fatalf("expected k2 after removing k1, got %q err=%v", first, err)
	}
	if app.pendingByTenant["t1"].count != 2 {
		t.Fatalf("expected t1 pending count 2 (k2+k4), got %d", app.pendingByTenant["t1"].count)
	}
}

func TestPausedRunQueuedTaskRecordsPermanentFailure(t *testing.T) {
	group := newTestCluster(t, true)
	leader := group.leader(-1)
	cluster := group.nodes[leader].cluster
	cluster.maintenanceMu.Lock()
	locked := true
	unlockLeader := func() {
		if locked {
			locked = false
			cluster.maintenanceMu.Unlock()
		}
	}
	t.Cleanup(unlockLeader)

	// Queue a bulk-import task whose source payload is invalid JSON (permanent error),
	// and simulate retry.conflicts == 3 so runQueuedTask takes the pauseMaintenance path.
	group.mustRequest(leader, "POST", "/v1/tenants", `{"tenant_id":"tenant-a"}`, http.StatusOK)
	queued := group.mustRequest(leader, "POST", "/v1/imports?format=jsonl", "not-json\n", http.StatusAccepted)
	var task storage.Task
	if err := json.Unmarshal(queued.Body.Bytes(), &task); err != nil {
		t.Fatal(err)
	}
	if cluster.maintenanceRetries == nil {
		cluster.maintenanceRetries = map[string]maintenanceRetry{}
	}
	cluster.maintenanceRetries[task.TenantID+"/"+task.ID] = maintenanceRetry{conflicts: 3}
	unlockLeader()

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if err := cluster.runQueuedTask(ctx); err != nil {
		t.Fatalf("runQueuedTask should record permanent failure instead of failing with canceled workCtx, got: %v", err)
	}
	current, err := cluster.App.Store.GetTask(ctx, task.TenantID, task.ID)
	if err != nil {
		t.Fatal(err)
	}
	if current.Status != storage.TaskStatusFailed {
		t.Fatalf("expected task status failed, got %q", current.Status)
	}
}
