package ha

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/partition"
	"gitlab.jiagouyun.com/guance/graphdb/internal/replication"
	"gitlab.jiagouyun.com/guance/graphdb/internal/storage"
)

func TestRoundRobinStartAdvancesFairly(t *testing.T) {
	ids := []string{"a", "b", "c", "d"}
	if got := roundRobinStart(ids, ""); got != 0 {
		t.Fatalf("empty cursor = %d, want 0", got)
	}
	if got := roundRobinStart(ids, "a"); got != 1 {
		t.Fatalf("cursor a = %d, want 1", got)
	}
	if got := roundRobinStart(ids, "d"); got != 0 {
		t.Fatalf("cursor d wrap = %d, want 0", got)
	}
	if got := roundRobinStart(ids, "bb"); got != 2 {
		t.Fatalf("deleted cursor bb = %d, want 2", got)
	}
}

func TestClassifyCommandAndDescriptorInvalidation(t *testing.T) {
	prepareCmd := command{Kind: "graph_partition", Body: []byte(`{"operation":"prepare"}`)}
	c := classifyCommand(prepareCmd)
	if !c.publication || !c.batchable || c.graphOp != "prepare" {
		t.Fatalf("unexpected prepare classification: %+v", c)
	}
	if !graphOpPreservesDescriptor(c.graphOp) {
		t.Fatal("prepare should preserve graph descriptor cache")
	}

	commitCmd := command{Kind: "graph_partition", Body: []byte(`{"operation":"commit"}`)}
	cc := classifyCommand(commitCmd)
	if !cc.publication || cc.batchable || cc.graphOp != "commit" {
		t.Fatalf("unexpected commit classification: %+v", cc)
	}
	if graphOpPreservesDescriptor(cc.graphOp) {
		t.Fatal("commit must invalidate graph descriptor cache")
	}
}

func TestPendingStatsTrackOrdinaryReadiness(t *testing.T) {
	app := &Application{
		pending:              map[string]pendingAcceptance{},
		pendingByTenant:      map[string]tenantPendingStats{},
		pendingIngestAliases: map[string][]string{},
	}
	if app.hasReadyFlushBatch(2, 1024) {
		t.Fatal("empty pending queue should not be ready")
	}
	app.updatePendingAcceptance("k1", true, pendingAcceptance{tenant: "t1", requestBytes: 100})
	if app.hasReadyFlushBatch(2, 1024) {
		t.Fatal("1 small request should not trigger batch threshold=2")
	}
	ok, err := app.hasOrdinaryPending(context.Background(), "t1")
	if err != nil || !ok {
		t.Fatalf("expected t1 ordinary pending=true, got %v err=%v", ok, err)
	}
	app.updatePendingAcceptance("k2", true, pendingAcceptance{tenant: "t1", requestBytes: 100})
	if !app.hasReadyFlushBatch(2, 1024) {
		t.Fatal("2 requests should trigger batch threshold=2")
	}
	app.updatePendingAcceptance("k1", false, pendingAcceptance{})
	app.updatePendingAcceptance("k2", false, pendingAcceptance{})
	ok, err = app.hasOrdinaryPending(context.Background(), "t1")
	if err != nil || ok {
		t.Fatalf("expected t1 ordinary pending=false after removal, got %v err=%v", ok, err)
	}
}

func TestTenantExportRefCountDelaysClose(t *testing.T) {
	files := storage.NewFileStore(t.TempDir())
	defer files.Close()
	view, err := files.CaptureObjectView(context.Background(), nil, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	f, err := view.CreateTemp()
	if err != nil {
		view.Close()
		t.Fatal(err)
	}
	if _, err := f.WriteString("hello"); err != nil {
		f.Close()
		view.Close()
		t.Fatal(err)
	}
	entry := &tenantExport{file: f, view: view}
	entry.refs.Store(1)

	// Reader pins entry while cache evicts it.
	entry.retain()
	entry.close() // cache drops ownership

	buf := make([]byte, 5)
	if _, err := entry.file.ReadAt(buf, 0); err != nil {
		t.Fatalf("expected ReadAt to succeed while reader holds ref: %v", err)
	}
	if string(buf) != "hello" {
		t.Fatalf("got %q, want hello", string(buf))
	}

	entry.close() // reader releases last ref
	if _, err := entry.file.ReadAt(buf, 0); err == nil || !os.IsTimeout(err) && err == nil {
		t.Fatal("expected file to be closed after last ref dropped")
	}
}

func TestPartitionErrorDelegatesReplicationAndPreservesSnapshotBudget(t *testing.T) {
	c := &Cluster{Node: &replication.Node{}}

	t.Run("outcome_unknown_timeout", func(t *testing.T) {
		rec := httptest.NewRecorder()
		c.partitionError(rec, fmt.Errorf("%w: %w", replication.ErrOutcomeUnknown, context.DeadlineExceeded))
		if rec.Code != http.StatusGatewayTimeout {
			t.Fatalf("status = %d, want 504", rec.Code)
		}
		if got := rec.Header().Get("X-GraphDB-Error-Code"); got != "write_outcome_unknown" {
			t.Fatalf("X-GraphDB-Error-Code = %q, want write_outcome_unknown", got)
		}
	})

	t.Run("backpressure", func(t *testing.T) {
		rec := httptest.NewRecorder()
		c.partitionError(rec, &storage.BackpressureError{RetryAfter: 2 * time.Second})
		if rec.Code != http.StatusTooManyRequests {
			t.Fatalf("status = %d, want 429", rec.Code)
		}
		if got := rec.Header().Get("X-GraphDB-Error-Code"); got != "write_backpressure" {
			t.Fatalf("X-GraphDB-Error-Code = %q, want write_backpressure", got)
		}
	})

	t.Run("snapshot_budget_not_clobbered_by_unavailable", func(t *testing.T) {
		rec := httptest.NewRecorder()
		c.partitionError(rec, errors.Join(partition.ErrPrepareSnapshotBudget, replication.ErrUnavailable))
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("status = %d, want 503", rec.Code)
		}
		if got := rec.Header().Get("X-GraphDB-Error-Code"); got != "graph_prepare_snapshot_budget" {
			t.Fatalf("X-GraphDB-Error-Code = %q, want graph_prepare_snapshot_budget", got)
		}
	})
}

func TestResultJSONSetsErrorCodeHeader(t *testing.T) {
	data, err := resultJSON(http.StatusServiceUnavailable, map[string]any{
		"code":      "ingest_queue_full",
		"error":     "queue full",
		"retryable": true,
	})
	if err != nil {
		t.Fatalf("resultJSON: %v", err)
	}
	rec := httptest.NewRecorder()
	writeResult(rec, data)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", rec.Code)
	}
	if got := rec.Header().Get("X-GraphDB-Error-Code"); got != "ingest_queue_full" {
		t.Fatalf("X-GraphDB-Error-Code = %q, want ingest_queue_full", got)
	}
	var payload map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
		t.Fatalf("unmarshal body: %v", err)
	}
	if payload["code"] != "ingest_queue_full" {
		t.Fatalf("body code = %v, want ingest_queue_full", payload["code"])
	}
}

func TestAdmitTenantMutationChannelLifecycle(t *testing.T) {
	c := &Cluster{}
	release, err := c.admitTenantMutation(command{Kind: "http", Tenant: "t1"})
	if err != nil {
		t.Fatalf("admitTenantMutation: %v", err)
	}
	entry := c.admissions["t1"]
	origCh := entry.changed
	release()
	if entry.changed != origCh {
		t.Fatal("expected release with pauseCount=0 not to allocate a replacement channel")
	}
	if _, exists := c.admissions["t1"]; exists {
		t.Fatal("expected idle tenant admission entry to be removed")
	}

	release2, err := c.admitTenantMutation(command{Kind: "http", Tenant: "t2"})
	if err != nil {
		t.Fatalf("admitTenantMutation t2: %v", err)
	}
	c.admissionMu.Lock()
	entry2 := c.admissions["t2"]
	entry2.pauseCount = 1
	ch2 := entry2.changed
	c.admissionMu.Unlock()
	release2()
	select {
	case <-ch2:
	default:
		t.Fatal("expected paused waiter channel to close on release")
	}
}
