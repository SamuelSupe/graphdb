package ha

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
	"gitlab.jiagouyun.com/guance/graphdb/internal/httpapi"
	"gitlab.jiagouyun.com/guance/graphdb/internal/storage"
)

func TestReplicatedReceiptGCProtectsAcceptedWAL(t *testing.T) {
	for _, tc := range []struct {
		mode   string
		legacy bool
	}{
		{"http", false}, {"inline_task", false}, {"prepared_task", false}, {"accept_after_prepare", false},
		{"http", true}, {"accept_after_prepare", true},
	} {
		t.Run(fmt.Sprintf("%s/legacy=%t", tc.mode, tc.legacy), func(t *testing.T) {
			mode := tc.mode
			f, err := storage.OpenFileStore(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = f.Close() })
			ctx := context.Background()
			const tenant = "tenant"
			newApp := func() *Application {
				s := storage.NewTenantStore(f, "test")
				s.ReplicationMode = true
				t.Cleanup(func() { _ = s.ShutdownTasks(ctx) })
				return &Application{Store: s, Files: f, MaxSnapshotBytes: 8 << 20, Handler: (&httpapi.Server{Store: s, Mode: "all"}).Handler()}
			}
			app := newApp()
			var index uint64
			at := time.Unix(1700000000, 0).UTC()
			marshal := func(v any) []byte {
				t.Helper()
				b, err := json.Marshal(v)
				if err != nil {
					t.Fatal(err)
				}
				return b
			}
			apply := func(cmd command) []byte {
				t.Helper()
				index++
				cmd.ID, cmd.At, cmd.Tenant, cmd.TupleIdentity = fmt.Sprint("command-", index), at, tenant, true
				cmd.GuardPendingReceipts = !tc.legacy && (cmd.Kind == "http" || cmd.Kind == "task")
				result, err := app.Apply(ctx, index, marshal(cmd))
				if err != nil {
					t.Fatal(err)
				}
				return result
			}
			httpResultBody := func(result []byte, status int) []byte {
				t.Helper()
				var r httpResult
				if err := json.Unmarshal(result, &r); err != nil || r.Status != status {
					t.Fatalf("expected HTTP %d, received %s (%v)", status, result, err)
				}
				return r.Body
			}
			post := func(uri, body string, status int) []byte {
				t.Helper()
				return httpResultBody(apply(command{Kind: "http", Method: http.MethodPost, URI: uri, Header: http.Header{"X-Tenant-Id": {tenant}, "Content-Type": {"application/json"}}, Body: []byte(body)}), status)
			}
			accept := func(req storage.IngestRequest) string {
				t.Helper()
				httpResultBody(apply(command{Kind: "accept", Body: marshal(req)}), http.StatusAccepted)
				generation, err := app.Store.ReplicationTenantGeneration(ctx, tenant)
				if err != nil {
					t.Fatal(err)
				}
				return app.ingestKey(tenant, req.Source, req.CollectorID, req.BatchID, generation)
			}
			flush := func(key string) storage.IngestResult {
				t.Helper()
				var results []storage.IngestResult
				b := apply(command{Kind: "flush", IDs: []string{key}})
				if err := json.Unmarshal(b, &results); err != nil || len(results) != 1 {
					t.Fatalf("flush %s: %v", b, err)
				}
				return results[0]
			}
			original := storage.IngestRequest{
				Source: "source", CollectorID: "collector", BatchID: "first", IdempotencyKey: "key",
				Items: []storage.IngestItem{{ExternalID: "a", Entity: &graph.Entity{ID: "host:a", Kind: "host"}}},
			}
			if mode == "inline_task" {
				// This layout stores only the batch receipt. A later request can
				// resolve its idempotency key through the batch-as-key fallback.
				original.IdempotencyKey = original.BatchID
			}
			if r := flush(accept(original)); r.Failed != 0 || r.Version != 1 {
				t.Fatalf("first flush: %+v", r)
			}
			unrelated := original
			unrelated.CollectorID = "other"
			if r := flush(accept(unrelated)); r.Failed != 0 || r.Version != 1 {
				t.Fatalf("unrelated noop flush: %+v", r)
			}
			conflicting := original
			conflicting.BatchID = "retry"
			conflicting.Items = []storage.IngestItem{{ExternalID: "b", Entity: &graph.Entity{ID: "host:b", Kind: "host"}}}
			at = at.Add(time.Hour - time.Second)
			var key string
			if mode != "accept_after_prepare" {
				key = accept(conflicting)
			}
			// A fresh application must reconstruct the active queue from disk.
			app = newApp()
			at = at.Add(2 * time.Second)
			const gcParams = `{"ingest_receipt_max_age_seconds":3600}`
			if mode == "http" {
				var report storage.GCReport
				b := post("/v1/control/gc?caller=test", gcParams, http.StatusOK)
				wantDeleted := 2 // The unrelated collector's expired batch and alias.
				if tc.legacy {
					wantDeleted = 4
				}
				if err := json.Unmarshal(b, &report); err != nil || report.DeletedIngestReceipts != wantDeleted {
					t.Fatalf("GC should remove %d receipts: %s (%v)", wantDeleted, b, err)
				}
			} else {
				var task storage.Task
				if err := json.Unmarshal(post("/v1/tasks", `{"type":"gc","params":`+gcParams+`}`, http.StatusAccepted), &task); err != nil {
					t.Fatal(err)
				}
				cmd := command{Kind: "task", IDs: []string{task.ID}}
				if mode != "inline_task" {
					src, err := app.Store.CaptureReplicatedMaintenance(ctx, task)
					if err != nil {
						t.Fatal(err)
					}
					defer src.Close()
					archive, err := app.buildReplicatedMaintenance(ctx, src)
					if err != nil {
						t.Fatal(err)
					}
					defer archive.Close()
					payload, err := io.ReadAll(archive)
					if err != nil {
						t.Fatal(err)
					}
					m := restoreManifest{Bytes: int64(len(payload)), SHA256: fmt.Sprintf("%x", sha256.Sum256(payload)), Generation: 1, Maintenance: true}
					apply(command{Kind: "restore_part", IDs: cmd.IDs, Restore: payload, Body: marshal(restorePart{restoreManifest: m})})
					cmd.Body = marshal(m)
					if mode == "accept_after_prepare" {
						key = accept(conflicting)
					}
				}
				if err := json.Unmarshal(apply(cmd), &task); err != nil {
					t.Fatal(err)
				}
				want := storage.TaskStatusSucceeded
				if mode == "accept_after_prepare" && !tc.legacy {
					want = storage.TaskStatusQueued
				}
				if task.Status != want {
					t.Fatalf("GC task=%+v, want %s", task, want)
				}
			}
			if tc.legacy {
				// A pre-upgrade Raft GC that deleted both receipts must continue
				// to produce its historical graph version on a cold replay.
				if r := flush(key); r.Failed != 0 || r.Version != 2 {
					t.Fatalf("legacy flush outcome changed: %+v", r)
				}
				return
			}
			if _, err := app.Store.GetIngestBatch(ctx, tenant, original.Source, original.CollectorID, original.BatchID); err != nil {
				t.Fatalf("original receipt: %v", err)
			}
			if mode != "accept_after_prepare" {
				if _, err := app.Store.GetIngestBatch(ctx, tenant, unrelated.Source, unrelated.CollectorID, unrelated.BatchID); !errors.Is(err, storage.ErrNotFound) {
					t.Fatalf("pending identity blocked GC for another collector: %v", err)
				}
			}
			if r := flush(key); r.Failed != 1 || r.ErrorCode != storage.IngestErrorIdempotencyConflict {
				t.Fatalf("conflicting acceptance: %+v", r)
			}
			current, err := app.Store.CurrentManifest(ctx, tenant)
			if err != nil || current.Version != 1 {
				t.Fatalf("manifest after conflict: v%d, %v", current.Version, err)
			}
			post("/v1/control/gc", gcParams, http.StatusOK)
			if _, err := app.Store.GetIngestBatch(ctx, tenant, original.Source, original.CollectorID, original.BatchID); !errors.Is(err, storage.ErrNotFound) {
				t.Fatalf("terminal acceptance kept receipt: %v", err)
			}
		})
	}
}

func TestHAReceiptGCLeaderProposalPreservesConflictOnAllReplicas(t *testing.T) {
	group := newTestCluster(t, true)
	leader := group.leader(-1)
	cluster := group.nodes[leader].cluster
	const tenant = "tenant-a"
	group.mustRequest(leader, http.MethodPost, "/v1/tenants", `{"tenant_id":"tenant-a"}`, http.StatusOK)
	ctx := context.Background()
	cmd, err := newCommand("http")
	if err != nil {
		t.Fatal(err)
	}
	cmd.At = time.Now().UTC().Add(-2 * time.Hour)
	cmd.Tenant, cmd.Method, cmd.URI = tenant, http.MethodPost, "/v1/ingest/batches"
	cmd.Header = http.Header{"X-Tenant-Id": {tenant}, "Content-Type": {"application/json"}}
	cmd.Body = []byte(`{"source":"agent","collector_id":"collector","batch_id":"a","idempotency_key":"idem","items":[{"entity":{"id":"host:a","kind":"host"}}]}`)
	data, err := cluster.propose(ctx, cmd)
	var r httpResult
	if err != nil || json.Unmarshal(data, &r) != nil || r.Status != http.StatusOK {
		t.Fatalf("historical ingest: %s, %v", data, err)
	}
	group.mustRequest(leader, http.MethodPost, "/v1/ingest/batches", `{"source":"agent","collector_id":"collector","batch_id":"b","idempotency_key":"idem","items":[{"entity":{"id":"host:b","kind":"host"}}]}`, http.StatusAccepted)
	group.mustRequest(leader, http.MethodPost, "/v1/control/gc", `{"ingest_receipt_max_age_seconds":3600}`, http.StatusOK)
	if err := cluster.flushPendingTenant(ctx, tenant); err != nil {
		t.Fatal(err)
	}
	checkpoint, err := cluster.App.Files.ReplicationCheckpoint()
	if err != nil {
		t.Fatal(err)
	}
	for i, node := range group.nodes {
		group.waitApplied(i, checkpoint.Index)
		app := node.cluster.App
		key := app.ingestKey(tenant, "agent", "collector", "b", 1)
		record, err := app.accepted(ctx, key)
		if err != nil || record.State != "failed" || record.Result == nil || record.Result.ErrorCode != storage.IngestErrorIdempotencyConflict {
			t.Fatalf("replica %d acceptance: %+v %v", i, record, err)
		}
		manifest, err := app.Store.CurrentManifest(ctx, tenant)
		if err != nil || manifest.Version != 1 {
			t.Fatalf("replica %d manifest v%d: %v", i, manifest.Version, err)
		}
	}
}
