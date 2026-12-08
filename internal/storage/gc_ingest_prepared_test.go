package storage

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"
)

func TestIngestReceiptGCPreparedPublicationRevalidatesRetention(t *testing.T) {
	for _, replaced := range []bool{false, true} {
		t.Run(fmt.Sprintf("replaced_%t", replaced), func(t *testing.T) {
			ctx := context.Background()
			files, err := OpenFileStore(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			defer files.Close()
			store := NewTenantStore(files, "test")
			store.ReplicationMode = true
			defer store.ShutdownTasks(ctx)
			request := ingestEntityRequest("prepared", "host:prepared")
			request.IdempotencyKey = "prepared-idem"
			old := time.Now().UTC().Add(-2 * time.Hour)
			first, err := store.Ingest(ReplicatedContext(ctx, "old-ingest", old), "tenant-a", request)
			if err != nil {
				t.Fatal(err)
			}
			task, err := store.StartTask(ReplicatedContext(ctx, "gc-task", time.Now().UTC()), "tenant-a", TaskTypeGC, map[string]any{"ingest_receipt_max_age_seconds": 3600})
			if err != nil {
				t.Fatal(err)
			}
			source, err := store.CaptureReplicatedMaintenance(ctx, task)
			if err != nil {
				t.Fatal(err)
			}
			defer source.Close()
			input, err := source.Build(ctx, 8<<20)
			if err != nil {
				t.Fatal(err)
			}
			defer input.Close()
			if replaced {
				// Another GC removes the expired identity while this prepared
				// deletion list is in flight. A new logical-noop ingest reuses it
				// without changing the manifest token, but starts a fresh window.
				if report, err := store.RunGC(ctx, "tenant-a", GCOptions{IngestReceiptMaxAge: time.Hour}); err != nil || report.DeletedIngestReceipts != 2 {
					t.Fatalf("concurrent GC: %+v %v", report, err)
				}
				result, err := store.Ingest(ctx, "tenant-a", request)
				if err != nil || result.Version != first.Version || result.SkipReason != IngestSkipReasonLogicalNoop {
					t.Fatalf("fresh noop receipt: %+v %v", result, err)
				}
			}
			published, err := store.PublishReplicatedMaintenance(ctx, "tenant-a", task.ID, input, 8<<20)
			if replaced {
				if !errors.Is(err, ErrConflict) {
					t.Fatalf("stale prepared deletion was accepted: %+v %v", published, err)
				}
				record, err := store.GetIngestBatch(ctx, "tenant-a", request.Source, request.CollectorID, request.BatchID)
				if err != nil || record.FinishedAt.Before(time.Now().UTC().Add(-time.Hour)) {
					t.Fatalf("fresh receipt lost: %+v %v", record, err)
				}
				current, err := store.GetTask(ctx, "tenant-a", task.ID)
				if err != nil || current.Status != TaskStatusQueued {
					t.Fatalf("conflict partially published task: %+v %v", current, err)
				}
			} else {
				if err != nil || published.Status != TaskStatusSucceeded || fmt.Sprint(published.Result["deleted_ingest_receipts"]) != "2" {
					t.Fatalf("prepared GC: %+v %v", published, err)
				}
				if _, err := store.GetIngestBatch(ctx, "tenant-a", request.Source, request.CollectorID, request.BatchID); !errors.Is(err, ErrNotFound) {
					t.Fatalf("expired prepared receipt remains: %v", err)
				}
			}
		})
	}
}
