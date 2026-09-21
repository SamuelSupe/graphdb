package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
	"golang.org/x/sync/semaphore"
)

type recoveryTestStore struct {
	*TenantStore
	ingest func(context.Context, string, []IngestBatchEntry, IngestBatchHooks) ([]IngestResult, error)
}

func (s *recoveryTestStore) IngestDurableBatchWithHooks(ctx context.Context, tenant string, entries []IngestBatchEntry, hooks IngestBatchHooks) ([]IngestResult, error) {
	return s.ingest(ctx, tenant, entries, hooks)
}

func recoveryTestEnvelopes(t testing.TB, count, payloadBytes int) []walIngestEnvelope {
	t.Helper()
	envelopes := make([]walIngestEnvelope, count)
	for i := range envelopes {
		request := ingestEntityRequest(fmt.Sprintf("recovery-%d", i), fmt.Sprintf("host:%d", i))
		request.Items[0].Entity.Fields = map[string]any{"payload": strings.Repeat("x", payloadBytes)}
		request, err := PrepareIngestRequest("tenant-a", request)
		if err != nil {
			t.Fatal(err)
		}
		payload, err := json.Marshal(request)
		if err != nil {
			t.Fatal(err)
		}
		envelopes[i] = walIngestEnvelope{
			RecordID: ingestRecordID(ingestRequestIdentity("tenant-a", request)),
			TenantID: "tenant-a", Request: request, Digest: sha256Sum(payload),
			State: IngestStateAccepted, AcceptedAt: time.Now().UTC(),
		}
	}
	return envelopes
}

func seedRecoveryWAL(t testing.TB, config IngestWALConfig, envelopes []walIngestEnvelope, prepared any) {
	t.Helper()
	wal, err := openIngestWAL(config, func(IngestWALRecord) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	defer wal.Close()
	for _, envelope := range envelopes {
		payload, err := json.Marshal(envelope)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := wal.Append(context.Background(), IngestWALAccepted, payload); err != nil {
			t.Fatal(err)
		}
	}
	if prepared != nil {
		payload, err := json.Marshal(prepared)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := wal.Append(context.Background(), IngestWALPrepared, payload); err != nil {
			t.Fatal(err)
		}
	}
}

// Open the production scanner/index without a scheduler so tests can inspect
// exact load/retry/release boundaries independently of timing.
func openRecoveryHarness(t *testing.T, config IngestServiceConfig, store IngestStore) (*IngestService, []*ingestPending) {
	t.Helper()
	var index ingestRecoveryIndex
	wal, err := openIngestWAL(config.WAL, index.visit)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	s := &IngestService{
		wal: wal, store: store, config: config, runCtx: ctx, cancel: cancel,
		recoveryMemory: semaphore.NewWeighted(config.QueueMemoryBytes),
		active:         make(map[string]*ingestPending), activeByStatus: make(map[string]*ingestPending),
	}
	t.Cleanup(func() {
		cancel()
		if err := wal.Close(); err != nil {
			t.Error(err)
		}
	})
	items, err := s.installRecovered(&index)
	if err != nil {
		t.Fatal(err)
	}
	return s, items
}

func TestIngestServiceRecoveryKeepsBacklogOnDisk(t *testing.T) {
	config := testIngestServiceConfig(t)
	config.QueueMemoryBytes = 128 << 10
	config.FlushInterval = time.Hour
	config.FlushMaxBytes = 64 << 20
	const count, payloadBytes = 32, 64 << 10
	envelopes := recoveryTestEnvelopes(t, count, payloadBytes)
	seedRecoveryWAL(t, config.WAL, envelopes, nil)
	var mu sync.Mutex
	var batches []int
	store := &recoveryTestStore{TenantStore: NewTenantStore(NewMemoryStore(), "test")}
	store.ingest = func(_ context.Context, _ string, entries []IngestBatchEntry, _ IngestBatchHooks) ([]IngestResult, error) {
		mu.Lock()
		batches = append(batches, len(entries))
		mu.Unlock()
		results := make([]IngestResult, len(entries))
		for i, entry := range entries {
			if len(entry.Request.Items) != 1 || len(entry.Request.Items[0].Entity.Fields["payload"].(string)) != payloadBytes {
				return nil, fmt.Errorf("missing recovered payload")
			}
			results[i] = IngestResult{BatchID: entry.Request.BatchID, Applied: 1}
		}
		return results, nil
	}
	s, err := OpenIngestService(store, config)
	if err != nil {
		t.Fatal(err)
	}
	defer closeIngestService(t, s)
	if readiness := s.Readiness(); readiness.Pending != count || readiness.Writable || readiness.PendingBytes <= config.QueueMemoryBytes {
		t.Fatalf("backlog readiness = %#v", readiness)
	}
	s.mu.RLock()
	for _, pending := range s.active {
		if len(pending.envelope.Request.Items) != 0 || pending.recovery == nil {
			t.Error("queued recovery retained graph payload")
		}
	}
	s.mu.RUnlock()
	request := envelopes[0].Request
	status, err := s.Status(context.Background(), "tenant-a", request.Source, request.CollectorID, request.BatchID)
	if err != nil || !status.RecoveryPending {
		t.Fatalf("unloaded status = %#v, %v", status, err)
	}
	acceptance, err := s.Accept(context.Background(), "tenant-a", request)
	if err != nil || acceptance.acceptedLSN != 1 {
		t.Fatalf("dedupe unloaded request = %#v, %v", acceptance, err)
	}
	conflict := request
	conflict.Cursor = "different payload"
	if _, err := s.Accept(context.Background(), "tenant-a", conflict); !errors.Is(err, ErrIngestIdentityConflict) {
		t.Fatalf("unloaded conflicting identity: %v", err)
	}
	if _, err := s.Accept(context.Background(), "tenant-a", ingestEntityRequest("new-batch", "new-host")); !errors.Is(err, ErrIngestQueueFull) {
		t.Fatalf("admission over backlog high water: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := s.FlushTenant(ctx, "tenant-a"); err != nil {
		t.Fatal(err)
	}
	if result, err := s.Wait(ctx, acceptance); err != nil || result.Applied != 1 {
		t.Fatalf("wait recovered result = %#v, %v", result, err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(batches) != count {
		t.Fatalf("batch sizes = %v, want one request per memory window", batches)
	}
	if s.Readiness().Pending != 0 {
		t.Fatal("recovery did not drain")
	}
}

func TestIngestRecoverySharedWindowAndCancellation(t *testing.T) {
	config := testIngestServiceConfig(t)
	config.QueueMemoryBytes = 128 << 10
	seedRecoveryWAL(t, config.WAL, recoveryTestEnvelopes(t, 2, 96<<10), nil)
	s, items := openRecoveryHarness(t, config, NewTenantStore(NewMemoryStore(), "test"))
	release, err := s.loadRecoveryPayloads(items[:1])
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	finished := make(chan error, 1)
	go func() {
		release, err := s.loadRecoveryPayloads(items[1:])
		if err == nil {
			release()
		}
		finished <- err
	}()
	select {
	case err := <-finished:
		t.Fatalf("second worker bypassed shared budget: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	s.cancel()
	select {
	case err := <-finished:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("waiting worker cancellation: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("budget wait did not cancel")
	}
	if len(items[1].envelope.Request.Items) != 0 {
		t.Fatal("waiting worker loaded payload before acquiring budget")
	}
}

func TestIngestServiceRecoveryWindowAcrossWorkers(t *testing.T) {
	config := testIngestServiceConfig(t)
	config.QueueMemoryBytes = 128 << 10
	config.FlushWorkers = 2
	config.FlushMaxRequests = 1
	envelopes := recoveryTestEnvelopes(t, 2, 96<<10)
	envelopes[1].TenantID = "tenant-b"
	envelopes[1].RecordID = ingestRecordID(ingestRequestIdentity("tenant-b", envelopes[1].Request))
	seedRecoveryWAL(t, config.WAL, envelopes, nil)
	started := make(chan string, 2)
	release := make(chan struct{}, 1)
	store := &recoveryTestStore{TenantStore: NewTenantStore(NewMemoryStore(), "test")}
	store.ingest = func(ctx context.Context, tenant string, entries []IngestBatchEntry, _ IngestBatchHooks) ([]IngestResult, error) {
		if len(entries) != 1 || len(entries[0].Request.Items) != 1 {
			return nil, fmt.Errorf("missing payload")
		}
		started <- tenant
		select {
		case <-release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		return []IngestResult{{BatchID: entries[0].Request.BatchID, Applied: 1}}, nil
	}
	s, err := OpenIngestService(store, config)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { close(release); closeIngestService(t, s) }()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("first worker did not start")
	}
	select {
	case <-started:
		t.Fatal("concurrent recovery payloads exceeded shared budget")
	case <-time.After(20 * time.Millisecond):
	}
	s.mu.RLock()
	loaded := 0
	for _, pending := range s.active {
		if len(pending.envelope.Request.Items) > 0 {
			loaded++
		}
	}
	s.mu.RUnlock()
	if loaded != 1 {
		t.Fatalf("loaded requests = %d, want one shared-window holder", loaded)
	}
	release <- struct{}{}
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("second worker did not resume after release")
	}
}

func TestIngestRecoveryRetryReleasesPayloadAndReloadsLatestPrepared(t *testing.T) {
	config := testIngestServiceConfig(t)
	envelopes := recoveryTestEnvelopes(t, 1, 64<<10)
	seedRecoveryWAL(t, config.WAL, envelopes, nil)
	attempts := 0
	store := &recoveryTestStore{TenantStore: NewTenantStore(NewMemoryStore(), "test")}
	store.ingest = func(ctx context.Context, _ string, entries []IngestBatchEntry, hooks IngestBatchHooks) ([]IngestResult, error) {
		attempts++
		if len(entries) != 1 || len(entries[0].Request.Items) != 1 {
			return nil, fmt.Errorf("missing accepted payload")
		}
		result := IngestResult{BatchID: entries[0].Request.BatchID, Applied: 1, Version: 7}
		if attempts == 1 {
			plan := &IngestPreparedRequest{
				FlushID: "retry-flush", BaseGeneration: 3, Result: result,
				Commit: &graph.Commit{Mutations: graph.Mutations{UpsertEntities: []graph.Entity{*entries[0].Request.Items[0].Entity}}},
			}
			if err := hooks.Prepared(ctx, []*IngestPreparedRequest{plan}); err != nil {
				return nil, err
			}
			return nil, errors.New("temporary object store outage")
		}
		plan := entries[0].Prepared
		if plan == nil || plan.Commit == nil || plan.Result.Version != 7 || len(plan.Commit.Mutations.UpsertEntities) != 1 {
			return nil, fmt.Errorf("missing latest prepared payload on retry")
		}
		return []IngestResult{result}, nil
	}
	s, items := openRecoveryHarness(t, config, store)
	if retry := s.flushTenant(items); len(retry) != 1 {
		t.Fatalf("retry count = %d", len(retry))
	}
	pending := items[0]
	if len(pending.envelope.Request.Items) != 0 || pending.envelope.Prepared.Commit != nil || pending.recovery.prepared.lsn <= pending.acceptedLSN {
		t.Fatal("retry retained payload or lost latest prepared location")
	}
	if !s.recoveryMemory.TryAcquire(config.QueueMemoryBytes) {
		t.Fatal("retry leaked recovery budget")
	}
	s.recoveryMemory.Release(config.QueueMemoryBytes)
	if err := s.prune(context.Background()); err != nil {
		t.Fatal(err)
	}
	if retry := s.flushTenant(items); len(retry) != 0 || attempts != 2 {
		t.Fatalf("prepared replay: retries=%d attempts=%d error=%s", len(retry), attempts, s.Readiness().LastError)
	}
	if len(s.active) != 0 || pending.result.Version != 7 {
		t.Fatal("prepared replay did not finalize")
	}
}

func TestIngestServiceRecoveryPreservesIndivisibleGroups(t *testing.T) {
	for _, kind := range []string{"cas", "prepared", "legacy-prepared"} {
		t.Run(kind, func(t *testing.T) {
			config := testIngestServiceConfig(t)
			config.QueueMemoryBytes = 1 // An existing indivisible group must still recover.
			config.FlushMaxRequests = 1
			config.WAL.AppendQueue = 1
			envelopes := recoveryTestEnvelopes(t, 8, 1024)
			var prepared any
			if kind == "cas" {
				expected := int64(0)
				for i := range envelopes {
					envelopes[i].Request.ExpectedVersion = &expected
				}
			} else {
				batch := walPreparedBatchEnvelope{}
				legacy := struct {
					Items []walIngestEnvelope `json:"items"`
				}{}
				for _, envelope := range envelopes {
					plan := &IngestPreparedRequest{FlushID: "one-flush", BaseGeneration: 2,
						Commit: &graph.Commit{ID: envelope.RecordID}, Result: IngestResult{Applied: 1}}
					batch.Items = append(batch.Items, walPreparedEnvelope{RecordID: envelope.RecordID, Prepared: plan})
					envelope.Prepared = plan
					legacy.Items = append(legacy.Items, envelope)
				}
				prepared = batch
				if kind == "legacy-prepared" {
					prepared = legacy
				}
			}
			seedRecoveryWAL(t, config.WAL, envelopes, prepared)
			called := make(chan int, 16)
			store := &recoveryTestStore{TenantStore: NewTenantStore(NewMemoryStore(), "test")}
			store.ingest = func(_ context.Context, _ string, entries []IngestBatchEntry, _ IngestBatchHooks) ([]IngestResult, error) {
				called <- len(entries)
				results := make([]IngestResult, len(entries))
				for i, entry := range entries {
					if len(entry.Request.Items) != 1 || (kind != "cas" && (entry.Prepared == nil || entry.Prepared.Commit == nil)) {
						return nil, fmt.Errorf("incomplete recovery group")
					}
					results[i] = IngestResult{BatchID: entry.Request.BatchID, Applied: 1}
				}
				return results, nil
			}
			s, err := OpenIngestService(store, config)
			if err != nil {
				t.Fatal(err)
			}
			defer closeIngestService(t, s)
			select {
			case n := <-called:
				if n != len(envelopes) {
					t.Fatalf("split %s group: %d of %d", kind, n, len(envelopes))
				}
			case <-time.After(5 * time.Second):
				t.Fatal("oversized group could not recover")
			}
		})
	}
}

func TestIngestRecoveryLazyReadFailsClosed(t *testing.T) {
	config := testIngestServiceConfig(t)
	seedRecoveryWAL(t, config.WAL, recoveryTestEnvelopes(t, 1, 1024), nil)
	store := &recoveryTestStore{TenantStore: NewTenantStore(NewMemoryStore(), "test"),
		ingest: func(context.Context, string, []IngestBatchEntry, IngestBatchHooks) ([]IngestResult, error) {
			t.Error("replayed corrupt WAL")
			return nil, nil
		},
	}
	s, items := openRecoveryHarness(t, config, store)
	ref := items[0].recovery.accepted
	file, err := os.OpenFile(filepath.Join(config.WAL.Dir, ref.segment), os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	_, err = file.WriteAt([]byte{0}, ref.offset+ingestWALHeaderBytes)
	_ = file.Close()
	if err != nil {
		t.Fatal(err)
	}
	if retry := s.flushTenant(items); len(retry) != 1 {
		t.Fatal("corrupt request was discarded")
	}
	if s.Readiness().Ready || !errors.Is(s.fatalErr, ErrIngestRepairRequired) || len(s.active) != 1 {
		t.Fatalf("lazy corruption did not fail closed: %#v", s.Readiness())
	}
	if !s.recoveryMemory.TryAcquire(config.QueueMemoryBytes) {
		t.Fatal("failed read leaked budget")
	}
	s.recoveryMemory.Release(config.QueueMemoryBytes)
}

func TestIngestRecoveryRestoresRequestOptions(t *testing.T) {
	config := testIngestServiceConfig(t)
	envelopes := recoveryTestEnvelopes(t, 1, 4096)
	expected := int64(5)
	request := &envelopes[0].Request
	request.ExpectedVersion = &expected
	request.FullSync = true
	request.Cursor = "cursor"
	request.StaleAction = "delete"
	request.StaleKind = "host"
	request.FailureMode = IngestFailureModeAtomic
	request.IdempotencyKey = "idempotency"
	request.Preconditions = []IngestPrecondition{{ResourceType: "entity", ID: "host:0", Field: "payload", Op: "eq", Value: strings.Repeat("y", 4096)}}
	envelopes[0].RecordID = ingestRecordID(ingestRequestIdentity("tenant-a", *request))
	envelopes[0].AcceptedGeneration = 9
	seedRecoveryWAL(t, config.WAL, envelopes, nil)
	s, items := openRecoveryHarness(t, config, NewTenantStore(NewMemoryStore(), "test"))
	if len(items[0].envelope.Request.Preconditions) != 0 || len(items[0].envelope.Request.Items) != 0 {
		t.Fatal("index retained condition/item payload")
	}
	release, err := s.loadRecoveryPayloads(items)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(items[0].envelope.Request, *request) || s.pendingAcceptedGeneration(items[0]) != 9 {
		t.Fatalf("request options changed during recovery: %#v", items[0].envelope.Request)
	}
	release()
	if len(items[0].envelope.Request.Preconditions) != 0 || len(items[0].envelope.Request.Items) != 0 {
		t.Fatal("release retained condition/item payload")
	}
}

func TestIngestRecoveryDropsFinalizedPayloadsBeforeOwnerCheck(t *testing.T) {
	config := testIngestServiceConfig(t)
	config.OwnerID = "current-writer"
	envelopes := recoveryTestEnvelopes(t, 32, 64<<10)
	for i := range envelopes {
		envelopes[i].WriterID = "previous-writer"
	}
	seedRecoveryWAL(t, config.WAL, envelopes, nil)
	wal, err := openIngestWAL(config.WAL, func(IngestWALRecord) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	for _, envelope := range envelopes {
		payload, err := json.Marshal(walPendingStateEnvelope{RecordID: envelope.RecordID, State: IngestStateCommitted})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := wal.Append(context.Background(), IngestWALFinalized, payload); err != nil {
			t.Fatal(err)
		}
	}
	if err := wal.Close(); err != nil {
		t.Fatal(err)
	}
	s, err := OpenIngestService(NewTenantStore(NewMemoryStore(), "test"), config)
	if err != nil {
		t.Fatal(err)
	}
	defer closeIngestService(t, s)
	if readiness := s.Readiness(); readiness.Pending != 0 || readiness.PendingBytes != 0 {
		t.Fatalf("finalized payload retained: %#v", readiness)
	}
	// Startup pruning must reclaim completed closed segments without replay.
	entries, err := os.ReadDir(config.WAL.Dir)
	if err != nil {
		t.Fatal(err)
	}
	segments := 0
	for _, entry := range entries {
		if strings.HasSuffix(entry.Name(), ingestWALFileExtension) {
			segments++
		}
	}
	if segments != 1 {
		t.Fatalf("completed WAL segments = %d, want only the open segment", segments)
	}
}

func TestIngestRecoveryPrunePinsUnloadedRequests(t *testing.T) {
	config := testIngestServiceConfig(t)
	config.WAL.SegmentBytes = 128 << 10
	seedRecoveryWAL(t, config.WAL, recoveryTestEnvelopes(t, 4, 96<<10), nil)
	store := &recoveryTestStore{TenantStore: NewTenantStore(NewMemoryStore(), "test"),
		ingest: func(_ context.Context, _ string, entries []IngestBatchEntry, _ IngestBatchHooks) ([]IngestResult, error) {
			results := make([]IngestResult, len(entries))
			for i, entry := range entries {
				results[i] = IngestResult{BatchID: entry.Request.BatchID, Applied: 1}
			}
			return results, nil
		},
	}
	s, items := openRecoveryHarness(t, config, store)
	if retry := s.flushTenant(items[:1]); len(retry) != 0 {
		t.Fatal("first request did not finish")
	}
	if err := s.prune(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(config.WAL.Dir, items[0].recovery.accepted.segment)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("completed segment not pruned: %v", err)
	}
	release, err := s.loadRecoveryPayloads(items[1:])
	if err != nil {
		t.Fatalf("pruning lost unloaded request: %v", err)
	}
	release()
}

// Compare the old collect-then-index shape with the production streaming path
// on the same retained WAL. B/op is total allocation, not a peak RSS claim.
func BenchmarkIngestRecoveryRetainedWAL(b *testing.B) {
	config := DefaultIngestWALConfig(b.TempDir())
	config.Durability = IngestWALDurabilityOS
	config.FsyncInterval = time.Microsecond
	envelopes := recoveryTestEnvelopes(b, 64, 256<<10)
	seedRecoveryWAL(b, config, envelopes, nil)
	envelopes = nil
	runtime.GC()
	for _, collect := range []bool{true, false} {
		name := "stream"
		if collect {
			name = "collect"
		}
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				var index ingestRecoveryIndex
				if collect {
					records, _, _, _, err := recoverIngestWAL(config.Dir)
					if err != nil {
						b.Fatal(err)
					}
					for _, record := range records {
						if err := index.visit(record); err != nil {
							b.Fatal(err)
						}
					}
				} else {
					if _, _, _, err := scanIngestWAL(config.Dir, index.visit); err != nil {
						b.Fatal(err)
					}
				}
				if len(index.pending) != 64 {
					b.Fatal("lost pending records")
				}
			}
		})
	}
}
