package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v2/internal/graph"
)

func receiptGCFixture(batch string, finished time.Time) IngestBatchRecord {
	return IngestBatchRecord{
		TenantID: "tenant-a", Request: ingestEntityRequest(batch, "host:"+batch),
		Result:    IngestResult{BatchID: batch, Applied: 1, Version: 1},
		StartedAt: finished.Add(-time.Second), FinishedAt: finished,
	}
}

// Low-level receipt fixtures bypass ingest, which normally persists this status.
func putReceiptGCCollectorStatus(t *testing.T, store *TenantStore, record IngestBatchRecord) {
	t.Helper()
	var status CollectorStatus
	applyCollectorStatusResult(&status, record.TenantID, record.Request, record.Result, record.StartedAt, record.FinishedAt)
	key := store.collectorStatusKey(record.TenantID, record.Request.Source, record.Request.CollectorID)
	if _, err := store.putCollectorStatusWithMeta(context.Background(), key, status, ObjectMeta{Key: key}); err != nil {
		t.Fatal(err)
	}
}

func TestIngestReceiptGCExpiresOnlyCompletedSuccess(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 11, 13, 12, 0, 0, 0, time.UTC)
	gcCtx := ReplicatedContext(ctx, "receipt-gc", now)
	store := NewTenantStore(NewMemoryStore(), "test")
	old := now.Add(-2 * time.Hour)
	cases := []struct {
		name    string
		edit    func(*IngestBatchRecord)
		expired bool
	}{
		{name: "success", expired: true},
		{name: "logical-noop", expired: true, edit: func(r *IngestBatchRecord) {
			r.Result.Applied, r.Result.Skipped, r.Result.SkipReason = 0, true, IngestSkipReasonLogicalNoop
		}},
		{name: "recent", edit: func(r *IngestBatchRecord) { r.FinishedAt = now.Add(-time.Minute) }},
		{name: "boundary", edit: func(r *IngestBatchRecord) { r.FinishedAt = now.Add(-time.Hour) }},
		{name: "future", edit: func(r *IngestBatchRecord) { r.FinishedAt = now.Add(time.Minute) }},
		{name: "partial-failure", edit: func(r *IngestBatchRecord) { r.Result.Failed = 1 }},
		{name: "failure-details", edit: func(r *IngestBatchRecord) {
			r.Result.Failures = []IngestFailure{{Index: 0, Error: "failed without aggregate counter"}}
		}},
		{name: "failure", edit: func(r *IngestBatchRecord) { r.Result.Applied, r.Result.Failed = 0, 1 }},
		{name: "error", edit: func(r *IngestBatchRecord) { r.Result.ErrorCode = "failed" }},
		{name: "unfinished", edit: func(r *IngestBatchRecord) { r.FinishedAt = time.Time{} }},
		{name: "invalid-time", edit: func(r *IngestBatchRecord) { r.StartedAt = now }},
		{name: "foreign-tenant", edit: func(r *IngestBatchRecord) { r.TenantID = "tenant-b" }},
		{name: "legacy-no-tenant", edit: func(r *IngestBatchRecord) { r.TenantID = "" }},
		{name: "wrong-result", edit: func(r *IngestBatchRecord) { r.Result.BatchID = "different" }},
	}
	putReceiptGCCollectorStatus(t, store, receiptGCFixture("latest", now))
	wantDeleted := map[string]bool{}
	for _, tc := range cases {
		record := receiptGCFixture(tc.name, old)
		if tc.edit != nil {
			tc.edit(&record)
		}
		key := store.ingestBatchKey("tenant-a", record.Request.Source, record.Request.CollectorID, tc.name)
		if err := putIngestRecordFixture(ctx, store, key, record); err != nil {
			t.Fatal(err)
		}
		wantDeleted[key] = tc.expired
	}
	// Legacy batch and idempotency copies have the same retention contract.
	legacy := receiptGCFixture("legacy", old)
	legacy.Request.IdempotencyKey = "legacy-idem"
	for _, key := range []string{
		store.legacyIngestBatchKey("tenant-a", "agent", "legacy"),
		store.legacyIngestIdempotencyKey("tenant-a", "agent", "legacy-idem"),
	} {
		if err := putIngestRecordFixture(ctx, store, key, legacy); err != nil {
			t.Fatal(err)
		}
		wantDeleted[key] = true
	}
	for _, key := range []string{
		store.ingestBatchKey("tenant-a", "agent", "collector-a", "corrupt"),
		store.ingestBatchKey("tenant-a", "agent", "collector-a", "invalid-parquet"),
		store.ingestBatchKey("tenant-a", "agent", "collector-a", "wrong-path"),
		store.tenantObjectPrefix("tenant-a") + "ingest/agent/collectors/another-collector.parquet",
		store.tenantObjectPrefix("tenant-a") + "ingest/agent/deadletters/old.parquet",
		store.tenantObjectPrefix("tenant-a") + "ingest/agent/attempt-failures/writer/old.parquet",
	} {
		data := []byte("not a receipt")
		if key == store.ingestBatchKey("tenant-a", "agent", "collector-a", "wrong-path") {
			var err error
			data, err = marshalParquetIngestRecord(ctx, receiptGCFixture("other", old))
			if err != nil {
				t.Fatal(err)
			}
		} else if key == store.ingestBatchKey("tenant-a", "agent", "collector-a", "invalid-parquet") {
			data = []byte("PAR1invalidPAR1")
		}
		if err := store.Objects.Put(ctx, key, data); err != nil {
			t.Fatal(err)
		}
		wantDeleted[key] = false
	}
	if report, err := store.RunGC(gcCtx, "tenant-a", GCOptions{}); err != nil || report.DeletedIngestReceipts != 0 {
		t.Fatalf("disabled retention: %+v %v", report, err)
	}
	for key := range wantDeleted {
		if _, err := store.Objects.Get(ctx, key); err != nil {
			t.Fatalf("disabled GC removed %s: %v", key, err)
		}
	}
	if _, err := store.RunGC(gcCtx, "tenant-a", GCOptions{IngestReceiptMaxAge: -time.Second}); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("negative retention: %v", err)
	}
	report, err := store.RunGC(gcCtx, "tenant-a", GCOptions{IngestReceiptMaxAge: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	if report.DeletedIngestReceipts != 4 {
		t.Fatalf("deleted=%d, want 4", report.DeletedIngestReceipts)
	}
	for key, expired := range wantDeleted {
		_, err := store.Objects.Get(ctx, key)
		if expired && !errors.Is(err, ErrNotFound) || !expired && err != nil {
			t.Errorf("%s expired=%t err=%v", key, expired, err)
		}
	}
}

func TestIngestReceiptGCPreservesReplayAndStatusWithinRetention(t *testing.T) {
	ctx := context.Background()
	files, err := OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	store := NewTenantStore(files, "test")
	request := ingestEntityRequest("retained", "host:retained")
	request.IdempotencyKey = "retained-idem"
	first, err := store.Ingest(ctx, "tenant-a", request)
	if err != nil {
		t.Fatal(err)
	}
	original, err := store.GetIngestBatch(ctx, "tenant-a", request.Source, request.CollectorID, request.BatchID)
	if err != nil {
		t.Fatal(err)
	}
	config := testIngestServiceConfig(t)
	service, err := OpenIngestService(store, config)
	if err != nil {
		t.Fatal(err)
	}
	defer closeIngestService(t, service)
	if report, err := store.RunGC(ctx, "tenant-a", GCOptions{IngestReceiptMaxAge: time.Hour}); err != nil || report.DeletedIngestReceipts != 0 {
		t.Fatalf("retained GC: %+v %v", report, err)
	}
	for _, batch := range []string{request.BatchID, "replay-alias"} {
		replay := request
		replay.BatchID = batch
		result, err := store.Ingest(ctx, "tenant-a", replay)
		if err != nil || !result.Skipped || result.SkipReason != IngestSkipReasonIdempotentReplay || result.Version != first.Version || result.BatchID != first.BatchID {
			t.Fatalf("retained replay %q: %+v %v", batch, result, err)
		}
	}
	conflicting := ingestEntityRequest(request.BatchID, "host:changed")
	conflicting.IdempotencyKey = request.IdempotencyKey
	if _, err := store.Ingest(ctx, "tenant-a", conflicting); !errors.Is(err, ErrIngestIdentityConflict) {
		t.Fatalf("retained identity conflict: %v", err)
	}
	status, err := service.Status(ctx, "tenant-a", request.Source, request.CollectorID, request.BatchID)
	if err != nil || status.State != IngestStateCommitted || status.Result == nil || status.Result.Version != first.Version {
		t.Fatalf("retained status: %+v %v", status, err)
	}
	unchanged, err := store.GetIngestBatch(ctx, "tenant-a", request.Source, request.CollectorID, request.BatchID)
	if err != nil || !reflect.DeepEqual(original, unchanged) {
		t.Fatalf("replay changed receipt: %+v %v", unchanged, err)
	}
	// Reopen both read paths to prove the retained result is persisted, not only cached.
	reopened := NewTenantStore(files, "test")
	if record, err := reopened.GetIngestBatch(ctx, "tenant-a", request.Source, request.CollectorID, request.BatchID); err != nil || !reflect.DeepEqual(original, record) {
		t.Fatalf("reopened receipt: %+v %v", record, err)
	}
	aged := original
	aged.FinishedAt = time.Now().UTC().Add(-2 * time.Hour)
	aged.StartedAt = aged.FinishedAt.Add(-time.Second)
	for _, key := range []string{
		store.ingestBatchKey("tenant-a", request.Source, request.CollectorID, request.BatchID),
		store.ingestIdempotencyKey("tenant-a", request.Source, request.CollectorID, request.IdempotencyKey),
	} {
		if err := putIngestRecordFixture(ctx, store, key, aged); err != nil {
			t.Fatal(err)
		}
	}
	if report, err := store.RunGC(ctx, "tenant-a", GCOptions{IngestReceiptMaxAge: time.Hour}); err != nil || report.DeletedIngestReceipts != 2 {
		t.Fatalf("expired GC: %+v %v", report, err)
	}
	if _, err := service.Status(ctx, "tenant-a", request.Source, request.CollectorID, request.BatchID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expired status retained stale result: %v", err)
	}
	result, err := store.Ingest(ctx, "tenant-a", conflicting)
	if err != nil || result.Skipped || result.Version <= first.Version {
		t.Fatalf("expired identity still cached: %+v %v", result, err)
	}
}

func TestIngestReceiptGCBudgetAndDryRun(t *testing.T) {
	for _, local := range []bool{false, true} {
		t.Run(fmt.Sprintf("local_%t", local), func(t *testing.T) {
			ctx := context.Background()
			var objects ObjectStore = NewMemoryStore()
			if local {
				files, err := OpenFileStore(t.TempDir())
				if err != nil {
					t.Fatal(err)
				}
				defer files.Close()
				objects = files
			}
			store := NewTenantStore(objects, "test")
			old := time.Now().UTC().Add(-2 * time.Hour)
			putReceiptGCCollectorStatus(t, store, receiptGCFixture("batch-039", old.Add(time.Second)))
			for i := range 40 {
				record := receiptGCFixture(fmt.Sprintf("batch-%03d", i), old)
				record.Request.IdempotencyKey = fmt.Sprintf("idem-%03d", i)
				if err := store.saveIngestBatch(ctx, "tenant-a", record); err != nil {
					t.Fatal(err)
				}
			}
			letter := DeadLetter{ID: "collector-a/old", TenantID: "tenant-a", Source: "agent", CreatedAt: old, UpdatedAt: old, Status: "pending"}
			letterKey := store.deadLetterKey("tenant-a", "agent", letter.ID)
			if _, err := store.putDeadLetterWithMeta(ctx, "tenant-a", letterKey, letter, ObjectMeta{Key: letterKey}); err != nil {
				t.Fatal(err)
			}
			for _, dry := range []bool{true, false} {
				options := GCOptions{IngestReceiptMaxAge: time.Hour, DeadLetterMaxAge: time.Hour, MaxDeletes: 7, DryRun: dry}
				seen := map[string]bool{}
				receipts, letters := 0, 0
				for call := 0; ; call++ {
					if call > 30 {
						t.Fatal("receipt cursor made no progress")
					}
					report, err := store.RunGC(ctx, "tenant-a", options)
					if err != nil {
						t.Fatal(err)
					}
					if report.Checkpoint.Deleted+report.Checkpoint.Planned > options.MaxDeletes {
						t.Fatalf("budget exceeded: %+v", report)
					}
					receipts += report.DeletedIngestReceipts
					letters += report.DeletedDeadLetters
					keys := report.Checkpoint.DeletedKeys
					if dry {
						keys = report.Checkpoint.PlannedKeys
					}
					for _, key := range keys {
						if seen[key] {
							t.Fatalf("duplicate cursor result: %s", key)
						}
						seen[key] = true
					}
					if report.Checkpoint.Completed {
						break
					}
					if !report.Checkpoint.Paused || report.Checkpoint.NextCursor <= options.CheckpointCursor {
						t.Fatalf("stalled: %+v", report.Checkpoint)
					}
					options.CheckpointCursor = report.Checkpoint.NextCursor
				}
				if len(seen) != 81 {
					t.Fatalf("dry=%t seen=%d, want 81", dry, len(seen))
				}
				if dry && (receipts != 0 || letters != 0) || !dry && (receipts != 80 || letters != 1) {
					t.Fatalf("dry=%t deleted receipts=%d deadletters=%d", dry, receipts, letters)
				}
				remaining, err := objects.List(ctx, store.tenantObjectPrefix("tenant-a")+"ingest/")
				if err != nil || dry && len(remaining) != 82 || !dry && len(remaining) != 1 {
					t.Fatalf("dry=%t remaining=%d %v", dry, len(remaining), err)
				}
			}
		})
	}
}

type receiptGCRaceStore struct {
	ObjectStore
	key               string
	replacement       []byte
	getErr, deleteErr error
	emptyETag         bool
	unconditional     int
}

func (s *receiptGCRaceStore) GetWithMeta(ctx context.Context, key string) ([]byte, ObjectMeta, error) {
	if key == s.key && s.getErr != nil {
		return nil, ObjectMeta{}, s.getErr
	}
	data, meta, err := s.ObjectStore.GetWithMeta(ctx, key)
	if key == s.key && s.emptyETag {
		meta.ETag = ""
	}
	return data, meta, err
}

func (s *receiptGCRaceStore) DeleteConditional(ctx context.Context, key string, condition PutCondition) error {
	if key == s.key {
		if s.deleteErr != nil {
			return s.deleteErr
		}
		if s.replacement != nil {
			if err := s.ObjectStore.Put(ctx, key, s.replacement); err != nil {
				return err
			}
			s.replacement = nil
		}
	}
	return s.ObjectStore.DeleteConditional(ctx, key, condition)
}

func (s *receiptGCRaceStore) Delete(ctx context.Context, key string) error {
	if key == s.key {
		s.unconditional++
	}
	return s.ObjectStore.Delete(ctx, key)
}

func TestIngestReceiptGCConditionalDeletionSafety(t *testing.T) {
	storageErr := errors.New("object storage unavailable")
	for _, mode := range []string{"replaced", "unsupported", "empty-etag", "get-error", "delete-error"} {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			objects := &receiptGCRaceStore{ObjectStore: NewMemoryStore()}
			store := NewTenantStore(objects, "test")
			record := receiptGCFixture("race", time.Now().UTC().Add(-2*time.Hour))
			putReceiptGCCollectorStatus(t, store, record)
			objects.key = store.ingestBatchKey("tenant-a", "agent", "collector-a", "race")
			if err := putIngestRecordFixture(ctx, store, objects.key, record); err != nil {
				t.Fatal(err)
			}
			switch mode {
			case "replaced":
				record.FinishedAt = time.Now().UTC()
				var err error
				objects.replacement, err = marshalParquetIngestRecord(ctx, record)
				if err != nil {
					t.Fatal(err)
				}
			case "unsupported":
				objects.deleteErr = ErrConditionalDeleteUnsupported
			case "empty-etag":
				objects.emptyETag = true
			case "get-error":
				objects.getErr = storageErr
			case "delete-error":
				objects.deleteErr = storageErr
			}
			report, err := store.RunGC(ctx, "tenant-a", GCOptions{IngestReceiptMaxAge: time.Hour})
			wantErr := mode == "get-error" || mode == "delete-error"
			if wantErr && !errors.Is(err, storageErr) || !wantErr && err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if report.DeletedIngestReceipts != 0 || objects.unconditional != 0 {
				t.Fatalf("unsafe deletion: %+v unconditional=%d", report, objects.unconditional)
			}
			if !wantErr && report.Checkpoint.DeferredFiles != 1 {
				t.Fatalf("missing retry diagnostic: %+v", report.Checkpoint)
			}
			data, err := objects.ObjectStore.Get(ctx, objects.key)
			if err != nil {
				t.Fatal(err)
			}
			if mode == "replaced" {
				fresh, err := decodeParquetIngestRecord(ctx, data)
				if err != nil || !fresh.FinishedAt.Equal(record.FinishedAt) {
					t.Fatalf("fresh receipt lost: %+v %v", fresh, err)
				}
			}
		})
	}
}

func TestIngestReceiptGCProtectsPendingWAL(t *testing.T) {
	for _, tc := range []struct{ recovered, alias bool }{{false, false}, {true, false}, {true, true}} {
		t.Run(fmt.Sprintf("recovered_%t_alias_%t", tc.recovered, tc.alias), func(t *testing.T) {
			recovered := tc.recovered
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			store := NewTenantStore(NewMemoryStore(), "test")
			config := testIngestServiceConfig(t)
			config.FlushInterval = time.Hour
			if recovered {
				config.FlushInterval = time.Millisecond
			}
			envelope := recoveryTestEnvelopes(t, 1, 0)[0]
			envelope.Request.IdempotencyKey = "pending-idem"
			first, err := store.Ingest(ctx, "tenant-a", envelope.Request)
			if err != nil {
				t.Fatal(err)
			}
			record, err := store.GetIngestBatch(ctx, "tenant-a", envelope.Request.Source, envelope.Request.CollectorID, envelope.Request.BatchID)
			if err != nil {
				t.Fatal(err)
			}
			record.FinishedAt = time.Now().UTC().Add(-2 * time.Hour)
			record.StartedAt = record.FinishedAt.Add(-time.Second)
			for _, key := range []string{
				store.ingestBatchKey("tenant-a", "agent", "collector-a", envelope.Request.BatchID),
				store.ingestIdempotencyKey("tenant-a", "agent", "collector-a", "pending-idem"),
			} {
				if err := putIngestRecordFixture(ctx, store, key, record); err != nil {
					t.Fatal(err)
				}
			}
			if tc.alias {
				envelope.Request.IdempotencyKey = envelope.Request.BatchID
				envelope.Request.BatchID = "pending-alias"
			}
			// Rebuild identity/digest because this fixture adds an idempotency key.
			envelope.RecordID = ingestRecordID(ingestRequestIdentity("tenant-a", envelope.Request))
			digestRequest := envelope.Request
			digestRequest.BatchID = ""
			payload, err := json.Marshal(digestRequest)
			if err != nil {
				t.Fatal(err)
			}
			envelope.Digest = sha256Sum(payload)
			if recovered {
				seedRecoveryWAL(t, config.WAL, []walIngestEnvelope{envelope}, nil)
			}
			entered, release := make(chan struct{}, 1), make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			wrapped := &recoveryTestStore{TenantStore: store}
			wrapped.ingest = func(ctx context.Context, tenant string, entries []IngestBatchEntry, hooks IngestBatchHooks) ([]IngestResult, error) {
				if recovered {
					select {
					case entered <- struct{}{}:
					default:
					}
					select {
					case <-release:
					case <-ctx.Done():
						return nil, ctx.Err()
					}
				}
				return store.IngestDurableBatchWithHooks(ctx, tenant, entries, hooks)
			}
			service, err := OpenIngestService(wrapped, config)
			if err != nil {
				t.Fatal(err)
			}
			defer closeIngestService(t, service)
			defer unblock()
			if recovered {
				select {
				case <-entered:
				case <-ctx.Done():
					t.Fatal("recovery did not dispatch")
				}
				status, err := service.Status(ctx, "tenant-a", "agent", "collector-a", envelope.Request.BatchID)
				if err != nil || !status.RecoveryPending {
					t.Fatalf("recovery status: %+v %v", status, err)
				}
			}
			accepted, err := service.Accept(ctx, "tenant-a", envelope.Request)
			if err != nil {
				t.Fatal(err)
			}
			report, err := store.RunGC(ctx, "tenant-a", GCOptions{IngestReceiptMaxAge: time.Hour})
			if err != nil || report.DeletedIngestReceipts != 0 || report.Checkpoint.DeferredFiles != 2 {
				t.Fatalf("pending WAL receipt not protected: %+v %v", report, err)
			}
			unblock()
			result, err := service.Wait(ctx, accepted)
			if err != nil || result.Version != first.Version || !result.Skipped {
				t.Fatalf("pending replay: %+v %v", result, err)
			}
			report, err = store.RunGC(ctx, "tenant-a", GCOptions{IngestReceiptMaxAge: time.Hour})
			if err != nil || report.DeletedIngestReceipts != 2 {
				t.Fatalf("finalized receipt not reclaimed: %+v %v", report, err)
			}
		})
	}
}

func TestPackedLocalReceiptsReclaimedByReceiptGCWithAndWithoutHints(t *testing.T) {
	for _, useHints := range []bool{false, true} {
		name := "no_hints"
		if useHints {
			name = "with_hints"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			files, err := OpenFileStore(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			defer files.Close()
			if err := files.EnableLocalReceiptPacking(ctx, "graphdb"); err != nil {
				t.Fatal(err)
			}
			store := NewTenantStore(files, "graphdb")
			defer store.ShutdownTasks(ctx)

			oldAt := time.Now().UTC().Add(-24 * time.Hour)
			freshAt := time.Now().UTC().Add(-10 * time.Minute)
			expiredReq := IngestRequest{
				Source: "agent", CollectorID: "collector-a", BatchID: "expired-batch", IdempotencyKey: "expired-idem",
				Items: []IngestItem{{Entity: &graph.Entity{ID: "host:expired", Kind: "host"}}},
			}
			freshReq := IngestRequest{
				Source: "agent", CollectorID: "collector-b", BatchID: "fresh-batch", IdempotencyKey: "fresh-idem",
				Items: []IngestItem{{Entity: &graph.Entity{ID: "host:fresh", Kind: "host"}}},
			}
			if _, err := store.Ingest(ReplicatedContext(ctx, "old", oldAt), "tenant-a", expiredReq); err != nil {
				t.Fatal(err)
			}
			if _, err := store.Ingest(ReplicatedContext(ctx, "fresh", freshAt), "tenant-a", freshReq); err != nil {
				t.Fatal(err)
			}
			// Re-run GC on the current time so cutoff is now - 12h.
			report, err := store.RunGC(ctx, "tenant-a", GCOptions{
				IngestReceiptMaxAge: 12 * time.Hour,
				UseReceiptHints:     useHints,
			})
			if err != nil {
				t.Fatalf("RunGC packed receipts: %v", err)
			}
			if report.DeletedIngestReceipts != 2 {
				t.Fatalf("DeletedIngestReceipts = %d, want 2 (batch + idempotency); report=%+v", report.DeletedIngestReceipts, report)
			}
			if _, err := store.GetIngestBatch(ctx, "tenant-a", "agent", "collector-a", "expired-batch"); !errors.Is(err, ErrNotFound) {
				t.Fatalf("expired packed receipt still readable: %v", err)
			}
			if _, err := store.GetIngestBatch(ctx, "tenant-a", "agent", "collector-b", "fresh-batch"); err != nil {
				t.Fatalf("fresh packed receipt lost: %v", err)
			}
		})
	}
}
