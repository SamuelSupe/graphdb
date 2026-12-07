package storage

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"
)

func TestIngestReceiptGCPreservesDerivedCollectorHistory(t *testing.T) {
	ctx := context.Background()
	files, err := OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	store := NewTenantStore(files, "test")
	store.MaterializeCollectorStatus = false
	old := time.Now().UTC().Add(-24 * time.Hour)
	var entries []IngestBatchEntry
	for i := 1; i <= 2; i++ {
		batch := fmt.Sprintf("batch-%d", i)
		req := ingestEntityRequest(batch, "host:"+batch)
		req.Cursor, req.IdempotencyKey = "cursor-"+batch, "idem-"+batch
		entries = append(entries, IngestBatchEntry{Request: req})
	}
	if _, err := store.IngestDurableBatch(ReplicatedContext(ctx, "group", old), "tenant-a", entries); err != nil {
		t.Fatal(err)
	}
	status := func(s *TenantStore) CollectorStatus {
		t.Helper()
		got, err := s.GetCollectorStatus(ctx, "tenant-a", "agent", "collector-a")
		if err != nil {
			t.Fatal(err)
		}
		return got
	}
	want := status(store)
	if want.LastCursor != "cursor-batch-2" || want.AppliedTotal != 2 || want.LastVersion != 2 {
		t.Fatalf("initial status = %+v", want)
	}
	gc := func(s *TenantStore, wantDeleted int) {
		t.Helper()
		r, err := s.RunGC(ctx, "tenant-a", GCOptions{IngestReceiptMaxAge: time.Hour, UseReceiptHints: true})
		if err != nil || r.DeletedIngestReceipts != wantDeleted {
			t.Fatalf("receipt deletions = %d, want %d, error = %v", r.DeletedIngestReceipts, wantDeleted, err)
		}
	}
	gc(store, 2)
	for _, batch := range []string{"batch-1", "batch-2"} {
		_, err := files.Get(ctx, store.ingestIdempotencyKey("tenant-a", "agent", "collector-a", "idem-"+batch))
		if !errors.Is(err, ErrNotFound) {
			t.Fatalf("expired idempotency copy %s: %v", batch, err)
		}
	}
	reopened := NewTenantStore(files, "test")
	reopened.MaterializeCollectorStatus = false
	if got := status(reopened); !reflect.DeepEqual(want, got) {
		t.Fatalf("collector history after restart = %+v, want %+v", got, want)
	}
	// Even after switching the setting on, GC can run before the first read
	// or ingest has migrated the history into durable collector status.
	migrating := NewTenantStore(files, "test")
	gc(migrating, 0)
	if got := status(migrating); !reflect.DeepEqual(want, got) {
		t.Fatalf("migrated status = %+v, want %+v", got, want)
	}
	gc(migrating, 2)
	if got := status(NewTenantStore(files, "test")); !reflect.DeepEqual(want, got) {
		t.Fatalf("persisted status after GC = %+v, want %+v", got, want)
	}
}

func TestPreparedReceiptGCProtectsCollectorHistoryOnPublication(t *testing.T) {
	ctx := context.Background()
	for _, materializedAtBuild := range []bool{false, true} {
		t.Run(fmt.Sprintf("materialized_at_build_%t", materializedAtBuild), func(t *testing.T) {
			files, err := OpenFileStore(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			defer files.Close()
			store := NewTenantStore(files, "test")
			store.ReplicationMode = true
			store.MaterializeCollectorStatus = materializedAtBuild
			defer store.ShutdownTasks(ctx)
			req := ingestEntityRequest("batch", "host:a")
			req.Cursor, req.IdempotencyKey = "cursor", "idem"
			now := time.Now().UTC()
			if _, err := store.Ingest(ReplicatedContext(ctx, "ingest", now.Add(-24*time.Hour)), "tenant-a", req); err != nil {
				t.Fatal(err)
			}
			task, err := store.StartTask(ReplicatedContext(ctx, "task", now), "tenant-a", TaskTypeGC, map[string]any{"ingest_receipt_max_age_seconds": 3600})
			if err != nil {
				t.Fatal(err)
			}
			src, err := store.CaptureReplicatedMaintenance(ctx, task)
			if err != nil {
				t.Fatal(err)
			}
			defer src.Close()
			archive, err := src.Build(ctx, 8<<20)
			if err != nil {
				t.Fatal(err)
			}
			defer archive.Close()
			store.MaterializeCollectorStatus = false
			if materializedAtBuild {
				// Model a follower that derived this collector from its batches.
				if err := files.Delete(ctx, store.collectorStatusKey("tenant-a", req.Source, req.CollectorID)); err != nil {
					t.Fatal(err)
				}
			}
			published, err := store.PublishReplicatedMaintenance(ctx, "tenant-a", task.ID, archive, 8<<20)
			if materializedAtBuild {
				if err == nil || errors.Is(err, ErrConflict) {
					t.Fatalf("expected publication to reject deletion of required history: %v", err)
				}
				if _, err := files.Get(ctx, store.ingestIdempotencyKey("tenant-a", req.Source, req.CollectorID, req.IdempotencyKey)); err != nil {
					t.Fatalf("rejected publication partially deleted receipts: %v", err)
				}
			} else if err != nil || published.Status != TaskStatusSucceeded || fmt.Sprint(published.Result["deleted_ingest_receipts"]) != "1" {
				t.Fatalf("prepared cleanup = %+v, error = %v", published, err)
			}
			reopened := NewTenantStore(files, "test")
			reopened.MaterializeCollectorStatus = false
			status, err := reopened.GetCollectorStatus(ctx, "tenant-a", req.Source, req.CollectorID)
			if err != nil || status.LastCursor != req.Cursor || status.AppliedTotal != 1 {
				t.Fatalf("reopened status = %+v, error = %v", status, err)
			}
		})
	}
}

func TestCollectorStatusAcrossGCAndMaterializationChanges(t *testing.T) {
	ctx := context.Background()
	objects := NewMemoryStore()
	old := time.Now().UTC().Add(-24 * time.Hour)
	open := func(materialize bool) *TenantStore {
		s := NewTenantStore(objects, "test")
		s.MaterializeCollectorStatus = materialize
		return s
	}
	request := func(n int) IngestRequest {
		id := fmt.Sprintf("batch-%d", n)
		req := ingestEntityRequest(id, "host:"+id)
		req.Cursor = "cursor-" + id
		return req
	}
	check := func(s *TenantStore, latest int) {
		t.Helper()
		got, err := s.GetCollectorStatus(ctx, "tenant-a", "agent", "collector-a")
		if err != nil || got.LastCursor != request(latest).Cursor || got.AppliedTotal != latest || got.LastVersion != int64(latest) {
			t.Fatalf("expected cumulative status through batch %d, got %+v, error = %v", latest, got, err)
		}
	}
	collect := func(s *TenantStore, want int) {
		t.Helper()
		r, err := s.RunGC(ctx, "tenant-a", GCOptions{IngestReceiptMaxAge: time.Hour})
		if err != nil || r.DeletedIngestReceipts != want {
			t.Fatalf("expired receipts = %d, want %d, error = %v", r.DeletedIngestReceipts, want, err)
		}
	}
	store := open(true)
	if _, err := store.Ingest(ReplicatedContext(ctx, "first", old), "tenant-a", request(1)); err != nil {
		t.Fatal(err)
	}
	collect(store, 1)
	check(open(false), 1)
	disabled := open(false)
	if _, err := disabled.IngestDurableBatch(ReplicatedContext(ctx, "group", old.Add(time.Minute)), "tenant-a", []IngestBatchEntry{{Request: request(2)}, {Request: request(3)}}); err != nil {
		t.Fatal(err)
	}
	check(open(false), 3)
	reenabled := open(true)
	if _, err := reenabled.Ingest(ReplicatedContext(ctx, "last", old.Add(2*time.Minute)), "tenant-a", request(4)); err != nil {
		t.Fatal(err)
	}
	check(reenabled, 4)
	collect(reenabled, 3)
	check(open(false), 4)
}

func TestReceiptGCWaitsForCollectorCheckpointToAdvance(t *testing.T) {
	ctx := context.Background()
	store := NewTenantStore(NewMemoryStore(), "test")
	old := time.Now().UTC().Add(-24 * time.Hour)
	for _, batch := range []string{"before", "at-checkpoint", "same-time", "later"} {
		finished := old
		switch batch {
		case "before":
			finished = old.Add(-time.Minute)
		case "later":
			finished = old.Add(time.Minute)
		}
		record := receiptGCFixture(batch, finished)
		if err := store.saveIngestBatch(ctx, "tenant-a", record); err != nil {
			t.Fatal(err)
		}
		if batch == "at-checkpoint" {
			putReceiptGCCollectorStatus(t, store, record)
		}
	}
	report, err := store.RunGC(ctx, "tenant-a", GCOptions{IngestReceiptMaxAge: time.Hour})
	if err != nil || report.DeletedIngestReceipts != 2 {
		t.Fatalf("expected two covered receipts to expire, got %d, error = %v", report.DeletedIngestReceipts, err)
	}
	for _, batch := range []string{"same-time", "later"} {
		if _, err := store.GetIngestBatch(ctx, "tenant-a", "agent", "collector-a", batch); err != nil {
			t.Fatalf("missing batch %s ahead of checkpoint: %v", batch, err)
		}
	}
}
