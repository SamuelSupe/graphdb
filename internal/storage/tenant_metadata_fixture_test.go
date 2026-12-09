package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"go.opentelemetry.io/otel/trace"
)

func removeTenantMetadataFixture(t *testing.T, store *TenantStore, tenant string) {
	t.Helper()
	for _, key := range []string{store.tenantMetadataKey(tenant), store.tenantMetadataBackupKey(tenant), store.tenantMetadataPendingKey(tenant)} {
		if err := store.Objects.Delete(context.Background(), key); err != nil {
			t.Fatal(err)
		}
	}
	store.deleteCachedTenantMetadata(tenant)
}

func waitForLocalRestoreTask(t *testing.T, store *TenantStore, tenant, id string) Task {
	t.Helper()
	var last Task
	end := time.Now().Add(10 * time.Second)
	for time.Now().Before(end) {
		task, err := store.GetTask(context.Background(), tenant, id)
		if errors.Is(err, ErrNotFound) {
			time.Sleep(5 * time.Millisecond)
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		last = task
		if taskTerminal(task.Status) && !store.taskRuntimeActive(tenant, id) {
			return task
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("task never became terminal: %+v active=%v", last, store.taskRuntimeActive(tenant, id))
	return Task{}
}

func seedLocalRestoreBackup(t *testing.T, store *TenantStore) string {
	t.Helper()
	ctx := context.Background()
	_, err := store.Commit(ctx, "source", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:original", Kind: "host"}}}, CommitOptions{})
	if err != nil {
		t.Fatal(err)
	}
	backup, err := store.StartTask(ctx, "source", TaskTypeTenantBackup, nil)
	if err != nil {
		t.Fatal(err)
	}
	backup = waitForLocalRestoreTask(t, store, "source", backup.ID)
	if backup.Status != TaskStatusSucceeded {
		t.Fatalf("backup: %+v", backup)
	}
	return backup.Result["backup_manifest_key"].(string)
}

type localIngestPublicationFault struct {
	ObjectStore
	key      string
	failing  atomic.Bool
	attempts atomic.Int64
	err      error
}

func (s *localIngestPublicationFault) UnwrapObjectStore() ObjectStore { return s.ObjectStore }

func (s *localIngestPublicationFault) PutConditional(ctx context.Context, key string, data []byte, condition PutCondition) (ObjectMeta, error) {
	if key == s.key && s.failing.Load() {
		s.attempts.Add(1)
		if s.err != nil {
			return ObjectMeta{}, s.err
		}
		return ObjectMeta{}, errors.New("injected local ingest publication failure")
	}
	return s.ObjectStore.PutConditional(ctx, key, data, condition)
}

type tenantMetadataTestLogger struct {
	mu      sync.Mutex
	records []map[string]any
}

func (l *tenantMetadataTestLogger) InfoContext(ctx context.Context, event string, fields map[string]any) {
	l.record(ctx, event, fields)
}

func (l *tenantMetadataTestLogger) ErrorContext(ctx context.Context, event string, fields map[string]any) {
	l.record(ctx, event, fields)
}

func (l *tenantMetadataTestLogger) record(ctx context.Context, event string, fields map[string]any) {
	record := map[string]any{"event": event, "trace_id": trace.SpanContextFromContext(ctx).TraceID().String()}
	for key, value := range fields {
		record[key] = value
	}
	l.mu.Lock()
	l.records = append(l.records, record)
	l.mu.Unlock()
}

type ingestWALTestObserver struct {
	mu    sync.Mutex
	syncs []ingestWALSyncObservation
}

type ingestWALSyncObservation struct {
	status  string
	records int
	bytes   int
}

func (o *ingestWALTestObserver) RecordIngestWALAppend(string, string, int, time.Duration) {}

func (o *ingestWALTestObserver) RecordIngestWALSync(status string, records int, bytes int, _ time.Duration) {
	o.mu.Lock()
	o.syncs = append(o.syncs, ingestWALSyncObservation{status: status, records: records, bytes: bytes})
	o.mu.Unlock()
}

func (o *ingestWALTestObserver) RecordIngestWALState(int, int64, uint64, uint64) {}
func (o *ingestWALTestObserver) RecordIngestQueue(int, int64, time.Duration)     {}
func (o *ingestWALTestObserver) RecordIngestQueueCache(string)                   {}
func (o *ingestWALTestObserver) RecordIngestFlush(string, time.Duration, int, int, int, int, int, bool) {
}
func (o *ingestWALTestObserver) RecordIngestRecovery(string, int, int, int, time.Duration) {}
func (o *ingestWALTestObserver) RecordIngestTerminal(string, time.Duration)                {}

func (o *ingestWALTestObserver) syncSnapshot() []ingestWALSyncObservation {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]ingestWALSyncObservation(nil), o.syncs...)
}

func openIngestWALRecords(config IngestWALConfig) (*IngestWAL, []IngestWALRecord, error) {
	if config.Objects == nil {
		config.Objects = NewMemoryStore()
	}
	var records []IngestWALRecord
	wal, err := openIngestWAL(config, func(record IngestWALRecord) error {
		records = append(records, record)
		return nil
	}, make(ingestWALLiveRecords))
	if err != nil {
		return nil, nil, err
	}
	return wal, records, nil
}

func recoverIngestWALConfig(config IngestWALConfig) ([]IngestWALRecord, []ObjectInfo, error) {
	if config.Objects == nil {
		return nil, nil, fmt.Errorf("WAL Objects is nil")
	}
	streamRoot := config.streamPrefix() + "/"
	segments, err := config.Objects.List(context.Background(), streamRoot+"segments/")
	if err != nil {
		return nil, nil, err
	}
	var records []IngestWALRecord
	if ckptData, err := config.Objects.Get(context.Background(), streamRoot+ingestWALCheckpointObject); err == nil {
		_, _ = decodeIngestWALFrames(ckptData, ingestWALCheckpointObject, func(rec IngestWALRecord) error {
			records = append(records, rec)
			return nil
		})
	}
	for _, seg := range segments {
		data, err := config.Objects.Get(context.Background(), seg.Key)
		if err != nil {
			return nil, nil, err
		}
		if _, err := decodeIngestWALFrames(data, seg.Key, func(rec IngestWALRecord) error {
			records = append(records, rec)
			return nil
		}); err != nil {
			return nil, nil, err
		}
	}
	return records, segments, nil
}

type recoveryTestStore struct {
	*TenantStore
	ingest func(context.Context, string, []IngestBatchEntry, IngestBatchHooks) ([]IngestResult, error)
}

func (s *recoveryTestStore) IngestDurableBatchWithHooks(ctx context.Context, tenant string, entries []IngestBatchEntry, hooks IngestBatchHooks) ([]IngestResult, error) {
	if s.ingest != nil {
		return s.ingest(ctx, tenant, entries, hooks)
	}
	return s.TenantStore.IngestDurableBatchWithHooks(ctx, tenant, entries, hooks)
}

func recoveryTestEnvelopes(t testing.TB, count, payloadBytes int) []walIngestEnvelope {
	t.Helper()
	out := make([]walIngestEnvelope, 0, count)
	for i := range count {
		batchID := fmt.Sprintf("rec-batch-%d", i)
		req := ingestEntityRequest(batchID, fmt.Sprintf("host:rec-%d", i))
		if payloadBytes > 0 {
			req.Items[0].Entity.Fields = graph.Fields{"pad": string(make([]byte, payloadBytes))}
		}
		var err error
		req, err = PrepareIngestRequest("tenant-a", req)
		if err != nil {
			t.Fatal(err)
		}
		raw, err := json.Marshal(req)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, walIngestEnvelope{
			RecordID:    ingestRecordID(ingestRequestIdentity("tenant-a", req)),
			TenantID:    "tenant-a",
			Request:     req,
			Digest:      sha256Sum(raw),
			AcceptedAt:  time.Now().UTC(),
			AcceptedLSN: uint64(i + 1),
			State:       IngestStateAccepted,
		})
	}
	return out
}

func seedRecoveryWAL(t testing.TB, config IngestWALConfig, envelopes []walIngestEnvelope, _ any) {
	t.Helper()
	wal, _, err := openIngestWALRecords(config)
	if err != nil {
		t.Fatal(err)
	}
	for _, env := range envelopes {
		raw, err := json.Marshal(env)
		if err != nil {
			_ = wal.Close()
			t.Fatal(err)
		}
		if _, err := wal.Append(context.Background(), IngestWALAccepted, raw); err != nil {
			_ = wal.Close()
			t.Fatal(err)
		}
	}
	if err := wal.Close(); err != nil {
		t.Fatal(err)
	}
}
