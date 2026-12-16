package storage

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

type afterReceiptPutStore struct {
	ObjectStore
	once     sync.Once
	trigger  string
	afterPut func() error
}

func (o *afterReceiptPutStore) PutConditional(ctx context.Context, key string, data []byte, c PutCondition) (ObjectMeta, error) {
	meta, err := o.ObjectStore.PutConditional(ctx, key, data, c)
	if key == o.trigger && err == nil {
		o.once.Do(func() { err = o.afterPut() })
	}
	return meta, err
}

func TestS3GroupedReceiptsRollBackOnlyOwnCreates(t *testing.T) {
	for _, mode := range []string{"single", "mixed"} {
		t.Run(mode, func(t *testing.T) { testStaleGroupedReceipts(t, mode == "mixed") })
	}
}

func testStaleGroupedReceipts(t *testing.T, mixed bool) {
	t.Helper()
	ctx := t.Context()
	const tenant = "tenant-a"
	raw := NewMemoryStore()
	source := &afterReceiptPutStore{ObjectStore: raw}
	s := newS3IngestTestWriter(t, source)
	a, b := ingestEntityRequest("first", "host:a"), ingestEntityRequest("second", "host:b")
	if mixed {
		b.CollectorID = "collector-b"
		b.IdempotencyKey = "other-key"
	}
	source.trigger = s.ingestBatchKey(tenant, a.Source, a.CollectorID, a.BatchID)
	other := s.ingestBatchKey(tenant, b.Source, b.CollectorID, b.BatchID)
	lease, _, ok := s.getCachedWriterLease(tenant)
	if !ok {
		t.Fatal("missing writer lease")
	}
	lease.OwnerID = "successor"
	lease.FenceEpoch++
	lease.FenceToken = "successor-fence"
	encoded, err := marshalParquetWriterLease(ctx, lease)
	if err != nil {
		t.Fatal(err)
	}
	source.afterPut = func() error {
		if err := raw.Put(ctx, s.writerLeaseKey(tenant), encoded); err != nil {
			return err
		}
		return raw.Put(ctx, source.trigger, []byte("successor receipt"))
	}
	_, err = s.IngestDurableBatch(ctx, tenant, []IngestBatchEntry{{Request: a}, {Request: b}})
	if !errors.Is(err, ErrConflict) {
		t.Fatalf("stale publication = %v", err)
	}
	if data, err := raw.Get(ctx, source.trigger); err != nil || string(data) != "successor receipt" {
		t.Fatalf("successor overwritten: %q %v", data, err)
	}
	if _, err := raw.Get(ctx, other); !errors.Is(err, ErrNotFound) {
		t.Fatalf("stale receipt retained: %v", err)
	}
	if mixed {
		if _, err := raw.Get(ctx, s.ingestIdempotencyKey(tenant, b.Source, b.CollectorID, b.IdempotencyKey)); !errors.Is(err, ErrNotFound) {
			t.Fatalf("stale alias retained: %v", err)
		}
	}
	for _, r := range []IngestRequest{a, b} {
		if _, err := raw.Get(ctx, s.collectorStatusKey(tenant, r.Source, r.CollectorID)); !errors.Is(err, ErrNotFound) {
			t.Fatalf("collector %s advanced: %v", r.CollectorID, err)
		}
	}
}

func standaloneReceiptPoller(s *TenantStore) *IngestService {
	config := DefaultIngestServiceConfig("poll")
	config.OwnerID = "writer"
	config.WAL.OwnerID, config.WAL.Dir, config.WAL.Prefix = config.OwnerID, "", s.Prefix
	return &IngestService{store: s, config: config, openedAt: time.Now(), wal: &IngestWAL{
		config: config.WAL, s3IngestOptimizations: true, leaseEpoch: 1, leaseDeadlineMono: time.Now().Add(time.Minute),
	}}
}

func TestS3PolledWALRechecksExpiredFailureRangeOnlyUnderLoad(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		const tenant = "tenant-a"
		base := newCountingObjectStore(NewMemoryStore())
		s := newS3IngestTestWriter(t, base)
		cache := FindWriterObjectCache(s.Objects)
		cache.negativeTTL = time.Second
		svc := standaloneReceiptPoller(s)
		bound, err := s.acquireAndBindWriterFence(ctx, tenant)
		if err != nil {
			t.Fatal(err)
		}
		first := ingestEntityRequest("first", "host:a")
		s.prepareReceiptDirectory(bound, tenant, first)
		s.prepareReceiptDirectory(bound, tenant, first)
		prefetch := func(i int) {
			r := ingestEntityRequest(fmt.Sprintf("batch-%d", i), "host:a")
			items := []*ingestPending{{statusRequested: true, envelope: walIngestEnvelope{TenantID: tenant, Request: r, AcceptedAt: time.Now()}}}
			var reads sync.WaitGroup
			svc.prefetchPolledAttemptKeys(ctx, items, &reads)
			reads.Wait()
		}
		time.Sleep(2 * time.Second)
		base.reset()
		prefetch(0)
		if base.listCalls != 0 || base.headCalls != 1 {
			t.Fatalf("cold poll did not use exact probe: LIST %d, HEAD %d", base.listCalls, base.headCalls)
		}
		for i := 1; i < 96; i++ {
			prefetch(i)
		}
		t.Logf("after expiry: LIST %d HEAD %d", base.listCalls, base.headCalls)
		if base.listCalls != 1 || base.headCalls > 32 {
			t.Fatalf("repeated polls after expiry: LIST %d, HEAD %d", base.listCalls, base.headCalls)
		}
		err = s.PersistIngestAttemptFailure(ctx, svc.config.OwnerID, tenant, first, IngestResult{BatchID: first.BatchID, Failed: 1, ErrorCode: IngestErrorIdempotencyConflict}, time.Now(), time.Now())
		if err != nil {
			t.Fatal(err)
		}
		base.reset()
		prefetch(100)
		if base.headCalls != 1 {
			t.Fatal("a newer failure did not invalidate the empty prefix")
		}
	})
}

func TestS3GroupStatusRespectsNewFailureAndCacheChanges(t *testing.T) {
	ctx := t.Context()
	const tenant = "tenant-a"
	base := newCountingObjectStore(NewMemoryStore())
	s := newS3IngestTestWriter(t, base)
	svc := standaloneReceiptPoller(s)
	config := svc.config
	first := ingestEntityRequest("a", "host:a")
	bound, err := s.acquireAndBindWriterFence(ctx, tenant)
	if err != nil {
		t.Fatal(err)
	}
	s.prepareReceiptDirectory(bound, tenant, first)
	s.prepareReceiptDirectory(bound, tenant, first)
	first.Cursor = "cursor-a"
	other := ingestEntityRequest("b", "host:b")
	poll := func(r IngestRequest) (IngestBatchStatus, error) {
		return svc.Status(ctx, tenant, r.Source, r.CollectorID, r.BatchID)
	}
	items := []*ingestPending{
		{statusRequested: true, envelope: walIngestEnvelope{TenantID: tenant, Request: first, AcceptedAt: time.Now()}},
		{statusRequested: true, envelope: walIngestEnvelope{TenantID: tenant, Request: other, AcceptedAt: time.Now()}},
	}
	var reads sync.WaitGroup
	if _, err := s.IngestDurableBatchWithHooks(ctx, tenant, []IngestBatchEntry{{Request: first}, {Request: other}}, IngestBatchHooks{
		Published: func() {
			base.reset()
			svc.prefetchPolledAttemptKeys(ctx, items, &reads)
			reads.Wait()
			if base.listCalls+base.headCalls+base.getCalls+base.getWithMetaCalls != 0 {
				t.Error("polled fresh receipts probed a known empty failure range")
			}
		},
	}); err != nil {
		t.Fatal(err)
	}
	reads.Wait()
	base.reset()
	observed, err := poll(first)
	if err != nil {
		t.Fatal(err)
	}
	if base.listCalls+base.headCalls+base.getCalls+base.getWithMetaCalls != 0 {
		t.Error("polled status did not reuse the fresh receipt and empty failure range")
	}
	record, err := s.GetIngestBatch(ctx, tenant, first.Source, first.CollectorID, first.BatchID)
	if err != nil {
		t.Fatal(err)
	}
	want := IngestBatchStatusFromRecord(config.OwnerID, tenant, first.Source, first.CollectorID, first.BatchID, record)
	if !reflect.DeepEqual(observed, want) {
		t.Fatalf("polled result differs from persisted receipt: %+v, want %+v", observed, want)
	}
	after := record.FinishedAt.Add(time.Second)
	if err := s.PersistIngestAttemptFailure(ctx, config.OwnerID, tenant, first, IngestResult{BatchID: first.BatchID, Failed: 1, ErrorCode: IngestErrorIdempotencyConflict}, after, after); err != nil {
		t.Fatal(err)
	}
	if status, err := poll(first); err != nil || status.State != IngestStateFailed {
		t.Fatalf("newer failure hidden: %+v %v", status, err)
	}
	key := s.ingestBatchKey(tenant, other.Source, other.CollectorID, other.BatchID)
	if err := s.Objects.Delete(ctx, key); err != nil {
		t.Fatal(err)
	}
	if _, err := poll(other); !errors.Is(err, ErrNotFound) {
		t.Fatalf("deleted receipt remained queryable: %v", err)
	}
}

func newReceiptLeaseProbe(t *testing.T) (*TenantStore, *atomic.Int64) {
	t.Helper()
	fake := newFakeS3Server(t, "receipt-lease", false)
	var checks atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if (r.Method == http.MethodHead || r.Method == http.MethodGet) && strings.HasSuffix(r.URL.Path, "/control/writer-lease.parquet") {
			checks.Add(1)
		}
		fake.serveHTTP(w, r)
	}))
	t.Cleanup(server.Close)
	return newS3IngestTestWriter(t, fake.newStore(t, func(c *S3Config) { c.Endpoint = server.URL })), &checks
}

func TestS3MultiCollectorLeaseChecks(t *testing.T) {
	s, checks := newReceiptLeaseProbe(t)
	const tenant = "tenant-a"
	var single int64
	for round := range 3 {
		var entries []IngestBatchEntry
		for _, collector := range []string{"first", "second"} {
			r := ingestEntityRequest(fmt.Sprintf("batch-%d", round), fmt.Sprintf("host:%s-%d", collector, round))
			r.CollectorID = collector
			if round == 2 {
				r.IdempotencyKey = "alias"
			}
			entries = append(entries, IngestBatchEntry{Request: r})
		}
		checks.Store(0)
		results, err := s.IngestDurableBatch(t.Context(), tenant, entries)
		if err != nil || len(results) != 2 || results[0].Applied != 1 || results[1].Applied != 1 {
			t.Fatalf("round %d: %+v, %v", round, results, err)
		}
		if round == 1 {
			single = checks.Load()
		}
		if round == 2 {
			t.Logf("lease reads without alias=%d with alias=%d", single, checks.Load())
			if count := checks.Load(); count != single || single == 0 {
				t.Errorf("multiple collectors, lease reads without alias=%d with alias=%d", single, count)
			}
			for i, entry := range entries {
				r := entry.Request
				r.BatchID = "new-name"
				replay, err := s.IngestDurableBatch(t.Context(), tenant, []IngestBatchEntry{{Request: r}})
				if err != nil || len(replay) != 1 || !replay[0].Skipped || replay[0].Version != results[i].Version {
					t.Fatalf("alias in collector %s: %+v %v", r.CollectorID, replay, err)
				}
			}
		}
	}
}

func TestS3SingleReceiptAndAliasUseSameLeaseChecks(t *testing.T) {
	ctx := t.Context()
	const tenant = "tenant-a"
	s, checks := newReceiptLeaseProbe(t)
	var version int64
	for _, direct := range []bool{false, true} {
		commit := func(r IngestRequest) (IngestResult, error) {
			if direct {
				return s.IngestWithAdmission(ctx, tenant, r, func() {})
			}
			results, err := s.IngestDurableBatch(ctx, tenant, []IngestBatchEntry{{Request: r}})
			if err != nil {
				return IngestResult{}, err
			}
			return results[0], nil
		}
		var single int64
		for i := range 3 {
			version++
			r := ingestEntityRequest(fmt.Sprintf("batch-%d", version), fmt.Sprintf("host:%d", version))
			if i == 2 {
				r.IdempotencyKey = "external-" + r.BatchID
			}
			checks.Store(0)
			result, err := commit(r)
			if err != nil || result.Version != version || result.Applied != 1 {
				t.Fatalf("direct=%t: %+v, %v", direct, result, err)
			}
			count := checks.Load()
			if i == 1 {
				single = count
			}
			if i == 2 {
				t.Logf("direct=%t single=%d alias=%d", direct, single, count)
				if single == 0 || count != single {
					t.Errorf("single and dual-key receipts used %d and %d lease reads (direct=%t)", single, count, direct)
				}
				r.BatchID = "retry-" + r.BatchID
				replay, err := commit(r)
				if err != nil || !replay.Skipped || replay.Version != version {
					t.Fatalf("alias replay: %+v, %v", replay, err)
				}
			}
		}
	}
	status, err := s.GetCollectorStatus(ctx, tenant, "agent", "collector-a")
	if err != nil || status.LastVersion != version || int64(status.AppliedTotal) != version {
		t.Fatalf("unexpected status: %+v %v", status, err)
	}
}

func TestS3DirectPublicationRetainsOrderAtCollectorCheckpoint(t *testing.T) {
	ctx := t.Context()
	const tenant = "tenant-a"
	objectsReceipt := make(chan struct{})
	objects := &afterReceiptPutStore{ObjectStore: NewMemoryStore(), afterPut: func() error { close(objectsReceipt); return nil }}
	s := newS3IngestTestWriter(t, objects)
	r1, r2, r3 := ingestEntityRequest("one", "host:a"), ingestEntityRequest("two", "host:b"), ingestEntityRequest("three", "host:c")
	r1.Cursor, r2.Cursor, r3.Cursor = "first", "second", "third"
	r3.IdempotencyKey = "third-alias"
	if _, err := s.IngestWithAdmission(ctx, tenant, r1, func() { t.Error("released while migrating collector") }); err != nil {
		t.Fatal(err)
	}
	objects.trigger = s.ingestBatchKey(tenant, r3.Source, r3.CollectorID, r3.BatchID)
	entered := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		_, err := s.IngestWithAdmission(ctx, tenant, r2, func() {
			close(entered)
			select {
			case <-ctx.Done():
			case <-time.After(5 * time.Second):
				t.Error("successor did not reach durable receipt")
			case <-objectsReceipt:
			}
		})
		done <- err
	}()
	select {
	case <-entered:
	case err := <-done:
		t.Fatalf("did not release after warm receipt: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("publication stalled")
	}
	if r, err := s.GetIngestBatch(ctx, tenant, r2.Source, r2.CollectorID, r2.BatchID); err != nil || r.Result.Version != 2 {
		t.Fatalf("released without durable receipt: %+v %v", r.Result, err)
	}
	if _, err := s.IngestWithAdmission(ctx, tenant, r3, func() {}); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	status, err := s.GetCollectorStatus(ctx, tenant, r1.Source, r1.CollectorID)
	if err != nil || status.AppliedTotal != 3 || status.LastVersion != 3 || status.LastBatchID != r3.BatchID {
		t.Fatalf("out of order materialized status: %+v %v", status, err)
	}
}

func TestS3DirectReplayRestoresMissingReceipt(t *testing.T) {
	for _, missing := range []string{"idempotency", "batches"} {
		t.Run(missing, func(t *testing.T) {
			ctx := t.Context()
			const tenant = "tenant-a"
			raw := &failPutOnceStore{ObjectStore: NewMemoryStore(), contains: "/ingest/agent/" + missing + "/"}
			s := newS3IngestTestWriter(t, raw)
			r := ingestEntityRequest("first", "host:a")
			r.IdempotencyKey = "external"
			commit := func(r IngestRequest) (IngestResult, error) {
				return s.IngestWithAdmission(ctx, tenant, r, func() {})
			}
			first, err := commit(r)
			if err == nil || first.Applied != 1 || first.Version == 0 {
				t.Fatalf("expected a committed graph with a failed metadata PUT, got %+v, %v", first, err)
			}
			replay, err := commit(r)
			if err != nil || !replay.Skipped || replay.Version != first.Version {
				t.Fatalf("same request replay: %+v, %v", replay, err)
			}
			// The collector may issue a new batch ID after recovering the original.
			next := r
			next.BatchID = "second"
			again, err := commit(next)
			if err != nil || !again.Skipped || again.Version != first.Version || again.BatchID != r.BatchID {
				t.Fatalf("replay by alias produced a new result: %+v, %v", again, err)
			}
			batch, err := s.GetIngestBatch(ctx, tenant, r.Source, r.CollectorID, r.BatchID)
			if err != nil || batch.Result.Version != first.Version {
				t.Fatalf("batch status after recovery: %+v, %v", batch.Result, err)
			}
			status, err := s.GetCollectorStatus(ctx, tenant, r.Source, r.CollectorID)
			if err != nil || status.AppliedTotal != 1 || status.LastVersion != first.Version {
				t.Fatalf("collector after recovery: %+v, %v", status, err)
			}
		})
	}
}
