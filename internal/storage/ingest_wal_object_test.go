package storage

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path"
	"reflect"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

func TestS3WALOriginalDecoderPreservesAcceptedAndPreparedData(t *testing.T) {
	service := &IngestService{wal: &IngestWAL{s3IngestOptimizations: true}}
	now := time.Date(2026, 12, 1, 17, 16, 15, 14, time.FixedZone("local", 8*3600))
	zeroWithOffset := time.Time{}.In(now.Location())
	entity := graph.Entity{
		ID: "a", Kind: "host",
		Fields: graph.Fields{"version": 0, "created_at": "0001-01-01T00:00:00Z", "nested": []any{true, "abc"}},
	}
	if err := graph.SetEntityLabels(&entity, []string{"blue", "dev"}); err != nil {
		t.Fatal(err)
	}
	edge := graph.Edge{ID: "ab", Type: "runs_on", From: "a", To: "b"}
	existing := graph.Entity{ID: "b", Kind: "service", Version: 6, CreatedAt: zeroWithOffset, UpdatedAt: now}
	oldEdge := graph.Edge{ID: "ba", Type: "uses", From: "b", To: "a", Version: 7, CreatedAt: now, UpdatedAt: zeroWithOffset}
	envelope := walIngestEnvelope{
		RecordID: "accepted", TenantID: "tenant-a", State: IngestStateAccepted, Digest: "digest", AcceptedAt: now, AcceptedGeneration: 3,
		Request: IngestRequest{
			Source: "cmdb", CollectorID: "c", BatchID: "batch", IdempotencyKey: "other", Cursor: "cursor",
			Items: []IngestItem{
				{ExternalID: "one", Entity: &entity}, {ExternalID: "two", Edge: &edge},
				{ExternalID: "three", Entity: &existing}, {ExternalID: "four", Edge: &oldEdge},
				{ExternalID: "five", CIType: &graph.CIType{Name: "service"}},
			},
		},
	}
	plan := &IngestPreparedRequest{
		FlushID: "f", StartedAt: now, BaseGeneration: 3, FinalVersion: 8,
		Result: IngestResult{Applied: 5, BatchID: "batch", Version: 8},
		Commit: &graph.Commit{ID: "commit", Version: 8, CreatedAt: now, Mutations: graph.Mutations{
			UpsertEntities: []graph.Entity{entity, existing}, UpsertEdges: []graph.Edge{edge, oldEdge},
			DeleteEntities: []string{"gone"}, UpsertCITypes: []graph.CIType{{Name: "service"}},
		}},
	}

	check := func(name string, original any, wire []byte, err error, old, decoded any) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		raw, err := json.Marshal(original)
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(raw, old); err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(wire, decoded); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(old, decoded) {
			t.Fatalf("%s lost fields on replay: %s, original %s", name, wire, raw)
		}
		if len(wire) >= len(raw) {
			t.Fatalf("%s WAL payload did not shrink: %d vs %d", name, len(wire), len(raw))
		}
	}
	wire, err := service.marshalAcceptedWAL(envelope)
	check("accept", envelope, wire, err, &walIngestEnvelope{}, &walIngestEnvelope{})
	wire, err = service.marshalPreparedWAL(plan)
	check("prepared", plan, wire, err, &IngestPreparedRequest{}, &IngestPreparedRequest{})

	items := []encodedWALPreparedItem{
		{RecordID: "one<>&\n\"\\🚀", Prepared: wire},
		{RecordID: "two", Prepared: json.RawMessage(`{"flush_id":"x},{y","result":{"version":9007199254740993}}`)},
		{RecordID: "three", Prepared: wire},
	}
	req, err := service.wal.preparedRequest(items)
	if err != nil {
		t.Fatal(err)
	}
	expected, err := json.Marshal(encodedWALPreparedBatch{Items: items})
	if err != nil || !bytes.Equal(expected, req.payload) {
		t.Fatalf("PREPARED frame changed: %v", err)
	}
	live := make(map[string]*objectWALLiveRecord)
	for _, item := range items {
		live[item.RecordID] = &objectWALLiveRecord{}
	}
	req.trackDurable(live, 7)
	clear(req.payload)
	for _, item := range items {
		single, err := json.Marshal(encodedWALPreparedBatch{Items: []encodedWALPreparedItem{item}})
		got := live[item.RecordID].latest
		if err != nil || got == nil || got.LSN != 7 || !bytes.Equal(got.Payload, single) {
			t.Fatalf("changed prepared plan for %q: %v", item.RecordID, err)
		}
	}
}

func TestObjectIngestWALSerialAcceptRechecksCoalescingAfterIdle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := DefaultIngestWALConfig("serial-accept")
		cfg.Objects = NewMemoryStore()
		wal, err := openIngestWAL(cfg, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer wal.Close()
		accept := func(id string) {
			t.Helper()
			res, err := wal.Append(context.Background(), IngestWALAccepted, []byte(fmt.Sprintf(`{"record_id":%q}`, id)))
			if err != nil || !res.Durable {
				t.Errorf("accept %s: %+v, %v", id, res, err)
			}
		}
		accept("first")
		now := time.Now()
		accept("second")
		if delay := time.Since(now); delay != 0 {
			t.Fatalf("serial accept incurred a %v timer delay", delay)
		}
		time.Sleep(cfg.FsyncInterval)
		go accept("third")
		synctest.Wait()
		accept("fourth")
		synctest.Wait()
		segments, err := cfg.Objects.List(context.Background(), wal.streamPrefix+"/segments/")
		if err != nil || len(segments) != 3 {
			t.Fatalf("after an idle gap concurrent accepts should share a PUT, segments=%d, err=%v", len(segments), err)
		}
	})
}

func TestObjectIngestWALCheckpointPreservesPreparedFieldsAfterPartialRetirement(t *testing.T) {
	ctx := context.Background()
	for _, backend := range []string{"memory", "s3"} {
		t.Run(backend, func(t *testing.T) {
			cfg := DefaultIngestWALConfig("prepared-checkpoint")
			cfg.Objects = NewMemoryStore()
			if backend == "s3" {
				cfg.Objects = newFakeS3Server(t, "graphdb", false).newStore(t)
			}
			cfg.FsyncInterval = 0
			wal, err := openIngestWAL(cfg, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer wal.Close()
			service := &IngestService{wal: wal, activeByStatus: make(map[string]*ingestPending)}
			var items []*ingestPending
			var plans []*IngestPreparedRequest
			for _, id := range []string{"retired", "live"} {
				pending := &ingestPending{envelope: walIngestEnvelope{
					RecordID: id, TenantID: "tenant", Request: IngestRequest{BatchID: id},
				}}
				service.activeByStatus[ingestStatusKey("tenant", "", "", id)] = pending
				payload, err := json.Marshal(pending.envelope)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := wal.Append(ctx, IngestWALAccepted, payload); err != nil {
					t.Fatal(err)
				}
				clear(payload) // The public API cannot retain its caller's buffer.
				items = append(items, pending)
				plans = append(plans, &IngestPreparedRequest{
					FlushID: "flush",
					Commit: &graph.Commit{Mutations: graph.Mutations{UpsertEntities: []graph.Entity{{
						ID: id, Kind: "host", Fields: graph.Fields{"counter": int64(1<<53 + 1)},
					}}}},
				})
			}
			if err := service.appendPreparedBatchState(ctx, items, plans); err != nil {
				t.Fatal(err)
			}
			if _, err := wal.Append(ctx, IngestWALFinalized, []byte(`{"record_id":"retired"}`)); err != nil {
				t.Fatal(err)
			}
			if err := wal.prune(ctx, 0, true); err != nil {
				t.Fatal(err)
			}
			survivor, err := service.marshalPreparedWAL(plans[1])
			if err != nil {
				t.Fatal(err)
			}
			want, err := json.Marshal(encodedWALPreparedBatch{Items: []encodedWALPreparedItem{{RecordID: "live", Prepared: survivor}}})
			if err != nil {
				t.Fatal(err)
			}
			var accepted, prepared int
			_, _, found, err := decodeObjectWALKey(ctx, cfg.Objects, wal.checkpointKey, func(rec IngestWALRecord) error {
				switch rec.Type {
				case IngestWALAccepted:
					accepted++
					var env walIngestEnvelope
					if err := json.Unmarshal(rec.Payload, &env); err != nil || env.RecordID != "live" || rec.LSN != 2 {
						t.Fatalf("accepted record mismatch at %d: %s", rec.LSN, rec.Payload)
					}
				case IngestWALPrepared:
					prepared++
					if rec.LSN != 3 || !bytes.Equal(rec.Payload, want) {
						t.Fatalf("checkpoint changed the surviving prepared plan at %d: %s, want %s", rec.LSN, rec.Payload, want)
					}
				}
				return nil
			})
			if err != nil || !found || accepted != 1 || prepared != 1 {
				t.Fatalf("checkpoint found=%v accepted=%d prepared=%d err=%v", found, accepted, prepared, err)
			}
		})
	}
}

func TestObjectIngestWALCompletedControlBatchDoesNotWaitForNewWriters(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		cfg := DefaultIngestWALConfig("control-batch")
		cfg.Objects = NewMemoryStore()
		wal, err := openIngestWAL(cfg, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer wal.Close()
		records := []ingestWALBatchRecord{
			{kind: IngestWALFinalized, id: "one", payload: []byte(`{"record_id":"one"}`)},
			{kind: IngestWALFailed, id: "two", payload: []byte(`{"record_id":"two"}`)},
		}
		for i, rec := range records {
			res, err := wal.Append(ctx, IngestWALAccepted, rec.payload)
			if err != nil || !res.Durable || res.LSN != uint64(i+1) {
				t.Fatalf("accepted: %+v, %v", res, err)
			}
		}
		start := time.Now()
		responses := wal.appendBatch(ctx, records)
		if elapsed := time.Since(start); elapsed != 0 {
			t.Fatalf("complete terminal group incurred a %v timer delay", elapsed)
		}
		for i, resp := range responses {
			if resp.err != nil || !resp.result.Durable || resp.result.LSN != uint64(3+i) {
				t.Fatalf("terminal: %+v", resp)
			}
		}
		start = time.Now()
		if res, err := wal.Append(ctx, IngestWALAccepted, records[0].payload); err != nil || !res.Durable {
			t.Fatalf("next acceptance: %+v, %v", res, err)
		}
		if elapsed := time.Since(start); elapsed > time.Millisecond {
			t.Fatalf("terminal frames counted as concurrent writers: waited %v", elapsed)
		}
	})
}

func TestObjectIngestWALFullTenantWindowSyncsWithoutExtraWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := DefaultIngestWALConfig("accept-window")
		cfg.Objects = NewMemoryStore()
		cfg.AcceptWindow = 2
		cfg.FsyncInterval = 15 * time.Millisecond
		wal, err := openIngestWAL(cfg, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer wal.Close()
		synctest.Wait()
		wal.s3IngestOptimizations = true
		var seq uint64
		group := func(want, spacing time.Duration, tenants ...string) {
			t.Helper()
			start := time.Now()
			var wait sync.WaitGroup
			for i, tenant := range tenants {
				if i > 0 && spacing > 0 {
					time.Sleep(spacing)
				}
				seq++
				id := fmt.Sprint(seq)
				payload := []byte(fmt.Sprintf("{\"record_id\":%q}", id))
				wait.Go(func() {
					res, err := wal.appendAccepted(t.Context(), tenant, payload, []string{id}, nil)
					if err != nil || !res.Durable {
						t.Errorf("durable acceptance: %+v, %v", res, err)
					}
				})
				synctest.Wait()
			}
			wait.Wait()
			if elapsed := time.Since(start); elapsed != want {
				t.Fatalf("tenants %v waited %v, want %v", tenants, elapsed, want)
			}
		}
		group(0, 0, "a", "a")
		// A staggered pair should still share one durable PUT. Splitting
		// the pair would make the second caller wait another interval.
		group(12*time.Millisecond, 12*time.Millisecond, "a", "a")
		group(cfg.FsyncInterval, 0, "a", "b")
		group(cfg.FsyncInterval, 0, "b")
	})
}

func TestObjectIngestWALGroupCommitCoalescesConcurrentBatchesOnS3(t *testing.T) {
	ctx := context.Background()
	srv := newFakeS3Server(t, "graphdb-wal-coalesce", false)
	s3Objects := srv.newStore(t)

	store := NewTenantStoreWithOptions(s3Objects, "prod", TenantStoreOptions{
		InstanceID: "writer-pod-a",
		LeaseTTL:   5 * time.Second,
	})
	defer store.StopBackground()

	cfg := DefaultIngestServiceConfig("writer-pod-a")
	cfg.OwnerID = "writer-pod-a"
	delayed := &delayedWALPutStore{ObjectStore: s3Objects, entered: make(chan struct{}), release: make(chan struct{})}
	cfg.WAL.Objects = delayed
	cfg.WAL.Prefix = "prod"
	cfg.WAL.OwnerID = "writer-pod-a"
	cfg.WAL.BufferBytes = 4 << 20
	cfg.FlushInterval = time.Hour // hold asynchronous graph flush until we check WAL segments

	service, err := OpenIngestService(store, cfg)
	if err != nil {
		t.Fatalf("OpenIngestService: %v", err)
	}
	defer closeIngestService(t, service)

	srv.resetCounters()

	const workers = 16
	// Concurrent callers perform independent S3 reads before enqueueing.
	// Hold the first PUT so the other requests overlap at the WAL even
	// when scheduling and network delays exceed the coalescing window.
	delayed.armed.Store(true)
	var wg sync.WaitGroup
	accepted := make([]IngestAcceptance, workers)
	errs := make([]error, workers)
	for i := range workers {
		wg.Go(func() {
			req := ingestEntityRequest(fmt.Sprintf("batch-%02d", i), fmt.Sprintf("host:%02d", i))
			accepted[i], errs[i] = service.Accept(ctx, "tenant-a", req)
		})
		if i == 0 {
			select {
			case <-delayed.entered:
			case <-time.After(5 * time.Second):
				close(delayed.release)
				wg.Wait()
				t.Fatalf("first WAL PUT did not start, Accept error: %v", errs[0])
			}
		}
	}
	deadline := time.Now().Add(5 * time.Second)
	for len(service.wal.appendCh) < workers-1 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	queued := len(service.wal.appendCh)
	close(delayed.release)
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Fatalf("worker %d Accept failed: %v", i, err)
		}
	}

	if queued != workers-1 {
		t.Fatalf("only %d of %d requests queued behind the first PUT", queued, workers-1)
	}
	// All queued requests fit in a single segment behind the first PUT.
	segObjects, err := s3Objects.List(ctx, "prod/wal/writers/writer-pod-a/segments/")
	if err != nil {
		t.Fatalf("List WAL segments: %v", err)
	}
	if len(segObjects) != 2 {
		t.Fatalf("16 concurrent batches produced %d S3 WAL segments, want 2", len(segObjects))
	}

	flushCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := service.FlushTenant(flushCtx, "tenant-a"); err != nil {
		t.Fatalf("FlushTenant: %v", err)
	}
	for i, acc := range accepted {
		res, err := service.Wait(flushCtx, acc)
		if err != nil || res.Applied != 1 {
			t.Fatalf("Wait worker %d = %+v, %v", i, res, err)
		}
	}

	g, manifest, err := store.Load(ctx, "tenant-a")
	if err != nil {
		t.Fatalf("Load tenant-a: %v", err)
	}
	if g.Entities.Len() != workers || manifest.Version < 1 {
		t.Fatalf("flushed graph entities=%d version=%d, want %d entities", g.Entities.Len(), manifest.Version, workers)
	}
}

type lostWALRenewalResponseStore struct {
	ObjectStore
	lost              bool
	takeoverAfterRead bool
}

func (s *lostWALRenewalResponseStore) GetWithMeta(ctx context.Context, key string) ([]byte, ObjectMeta, error) {
	raw, meta, err := s.ObjectStore.GetWithMeta(ctx, key)
	if err == nil && s.takeoverAfterRead && path.Base(key) == ingestWALLeaseObject && s.lost {
		// A competing claim lands between the verification read and the retry.
		err = s.ObjectStore.Put(ctx, key, []byte(`{"token":"other","fence_token":"other","fence_epoch":2}`))
	}
	return raw, meta, err
}

func (s *lostWALRenewalResponseStore) PutConditional(ctx context.Context, key string, data []byte, cond PutCondition) (ObjectMeta, error) {
	meta, err := s.ObjectStore.PutConditional(ctx, key, data, cond)
	if err == nil && !s.lost && path.Base(key) == ingestWALLeaseObject && cond.IfMatch != "" {
		s.lost = true
		<-ctx.Done() // The new ETag is durable but the response never arrives.
		return ObjectMeta{}, ctx.Err()
	}
	return meta, err
}

func TestObjectIngestWALLostRenewalResponse(t *testing.T) {
	for _, tc := range []struct {
		name              string
		change            func(*objectWALStreamLease)
		expireLocal       bool
		takeoverAfterRead bool
	}{
		{name: "own_renewal"},
		{name: "takeover_after_read", takeoverAfterRead: true},
		{name: "local_deadline", expireLocal: true},
		{name: "other_stream", change: func(l *objectWALStreamLease) { l.StreamID += "-other" }},
		{name: "other_owner", change: func(l *objectWALStreamLease) { l.Token += "-other" }},
		{name: "other_fence", change: func(l *objectWALStreamLease) { l.FenceToken += "-other" }},
		{name: "next_epoch", change: func(l *objectWALStreamLease) { l.FenceEpoch++ }},
		{name: "expired", change: func(l *objectWALStreamLease) { l.ExpiresAt = time.Now().UTC() }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := t.Context()
				objects := &lostWALRenewalResponseStore{ObjectStore: NewMemoryStore(), takeoverAfterRead: tc.takeoverAfterRead}
				cfg := DefaultIngestWALConfig("lost-renewal")
				cfg.Objects = objects
				cfg.LeaseTTL = 30 * time.Second
				w, err := openIngestWAL(cfg, nil, nil)
				if err != nil {
					t.Fatal(err)
				}
				defer w.Close()

				// The first renewal at 10s times out at 15s. The next renewal
				// at 20s uses the old ETag, before the original 30s deadline.
				time.Sleep(16 * time.Second)
				synctest.Wait()
				if !objects.lost {
					t.Fatal("missing renewal timeout")
				}
				if tc.expireLocal {
					w.leaseMu.Lock()
					w.leaseDeadlineMono = time.Now()
					w.leaseMu.Unlock()
				}
				if tc.change != nil {
					data, err := objects.Get(ctx, w.leaseKey)
					if err != nil {
						t.Fatal(err)
					}
					var lease objectWALStreamLease
					if err := json.Unmarshal(data, &lease); err != nil {
						t.Fatal(err)
					}
					tc.change(&lease)
					data, err = json.Marshal(lease)
					if err != nil {
						t.Fatal(err)
					}
					if err := objects.Put(ctx, w.leaseKey, data); err != nil {
						t.Fatal(err)
					}
				}
				time.Sleep(5 * time.Second)
				synctest.Wait()
				res, err := w.Append(ctx, IngestWALAccepted, []byte(`{"record_id":"probe"}`))
				if tc.change != nil || tc.expireLocal || tc.takeoverAfterRead {
					if !errors.Is(err, ErrIngestWALFailed) || !errors.Is(err, ErrLeaseHeld) || res.Durable {
						t.Fatalf("unowned WAL accepted: %+v, %v", res, err)
					}
					return
				}
				if err != nil || !res.Durable {
					t.Fatalf("own renewal rejected: %+v, %v", res, err)
				}
				time.Sleep(20 * time.Second)
				synctest.Wait()
				if res, err := w.Append(ctx, IngestWALAccepted, []byte(`{"record_id":"after"}`)); err != nil || !res.Durable {
					t.Fatalf("later append: %+v, %v", res, err)
				}
			})
		})
	}
}

func TestIdleWALShardLeaseLossChangesReadiness(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		objects := NewMemoryStore()
		store := NewTenantStore(objects, "test")
		defer store.StopBackground()
		cfg := DefaultIngestServiceConfig("")
		cfg.OwnerID, cfg.WALShards = "writer", 2
		cfg.WAL.Objects, cfg.WAL.Prefix = objects, "test"
		cfg.WAL.LeaseTTL = 30 * time.Second
		service, err := OpenShardedIngestService(store, cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer service.Close(ctx)
		if r := service.Readiness(); !r.Ready || !r.Writable {
			t.Fatalf("initial readiness: %+v", r)
		}
		// Replace a single lease while no client requests are in flight.
		if err := objects.Put(ctx, service.shards[1].wal.leaseKey, []byte(`{"fence_epoch":2}`)); err != nil {
			t.Fatal(err)
		}
		time.Sleep(11 * time.Second)
		synctest.Wait()
		if r := service.Readiness(); r.Ready || r.Writable || r.LastError == "" || r.Pending != 0 {
			t.Fatalf("idle writer still ready after lease loss: %+v", r)
		}
	})
}

func TestObjectIngestWALRetriesS3Backpressure(t *testing.T) {
	for _, tc := range []struct {
		name     string
		failures int
		attempts int
		durable  bool
	}{
		{"slowdown", 1, 2, true},
		{"slowdown_then_rate_limit", 2, 3, true},
		{"persistent", 10, 3, false},
		{"lost_response_then_conflict", 1, 2, false},
		{"disabled", 1, 1, false},
		{"retry_after_exceeds_budget", 1, 1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := newFakeS3Server(t, "wal-throttle", false)
			var mu sync.Mutex
			var attempts int
			var key string
			var payload []byte
			proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPut || !strings.Contains(r.URL.Path, "/segments/") {
					srv.serveHTTP(w, r)
					return
				}
				data, err := io.ReadAll(r.Body)
				if err != nil {
					t.Error(err)
					return
				}
				r.Body = io.NopCloser(bytes.NewReader(data))
				mu.Lock()
				attempts++
				n := attempts
				if n == 1 {
					key, payload = r.URL.Path, data
				}
				if key != r.URL.Path || !bytes.Equal(payload, data) || r.Header.Get("If-None-Match") != "*" {
					t.Error("WAL retry changed key, content or creation condition")
				}
				mu.Unlock()
				if n > tc.failures {
					srv.serveHTTP(w, r)
					return
				}
				if tc.name == "lost_response_then_conflict" {
					rec := httptest.NewRecorder()
					srv.serveHTTP(rec, r)
					if rec.Code != http.StatusOK {
						t.Errorf("staging successful write: %d", rec.Code)
					}
				}
				if tc.name == "retry_after_exceeds_budget" {
					w.Header().Set("Retry-After", "120")
				}
				if n == 2 {
					writeFakeS3Error(w, http.StatusTooManyRequests, "TooManyRequests", "rate limited")
					return
				}
				writeFakeS3Error(w, http.StatusServiceUnavailable, "SlowDown", "busy")
			}))
			defer proxy.Close()
			cfg := DefaultIngestWALConfig("")
			cfg.OwnerID, cfg.Prefix = "writer-a", "prod"
			s3Objects := srv.newStore(t, func(c *S3Config) {
				c.Endpoint = proxy.URL
				c.DisableIngestOptimizations = tc.name == "disabled"
			})
			pressure := NewWritePressure(BackpressureConfig{ObjectErrorThreshold: 1, ObjectErrorWindow: 30 * time.Second})
			cfg.Objects = NewMeteredObjectStore(s3Objects, pressure, nil)
			wal, err := openIngestWAL(cfg, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer wal.Close()
			res, err := wal.Append(t.Context(), IngestWALAccepted, []byte(`{"record_id":"a"}`))
			mu.Lock()
			got := attempts
			mu.Unlock()
			if res.Durable != tc.durable || (err == nil) != tc.durable || got != tc.attempts {
				t.Fatalf("WAL attempts=%d durable=%t error=%v", got, res.Durable, err)
			}
			if !tc.durable && !errors.Is(err, ErrIngestWALFailed) {
				t.Fatalf("expected failed writer: %v", err)
			}
			reasons := pressure.Reasons("a")
			if tc.durable && len(reasons) > 0 {
				t.Fatalf("recovered throttling blocked a subsequent publication: %v", reasons)
			}
			if tc.name == "persistent" && (len(reasons) != 1 || reasons[0].Code != "object_store_errors_high") {
				t.Fatalf("exhausted retry did not signal store pressure: %v", reasons)
			}
			if tc.durable && (res.LSN != 1 || wal.currentError() != nil) {
				t.Fatalf("unexpected stream state: %+v %v", res, wal.currentError())
			}
		})
	}
}

func TestObjectIngestWALRuntimeFailureFailsClosedOnS3(t *testing.T) {
	ctx := context.Background()
	srv := newFakeS3Server(t, "graphdb-wal-failclosed", false)
	s3Objects := srv.newStore(t)
	store := NewTenantStore(s3Objects, "prod")

	cfg := DefaultIngestServiceConfig("writer-a")
	cfg.OwnerID = "writer-a"
	cfg.WAL.Objects = s3Objects
	cfg.WAL.Prefix = "prod"
	cfg.WAL.OwnerID = "writer-a"
	cfg.WAL.FsyncInterval = time.Millisecond
	cfg.FlushInterval = time.Hour

	service, err := OpenIngestService(store, cfg)
	if err != nil {
		t.Fatalf("OpenIngestService: %v", err)
	}
	closed := false
	defer func() {
		if !closed {
			_ = service.Close(ctx)
		}
	}()

	prefixReq := ingestEntityRequest("batch-ok", "host:ok")
	prefixAcc, err := service.Accept(ctx, "tenant-a", prefixReq)
	if err != nil {
		t.Fatalf("accept durable prefix: %v", err)
	}

	// Inject S3 PutObject failure on WAL segments.
	srv.failPutPrefix.Store("prod/wal/writers/writer-a/segments/")
	if _, err := service.Accept(ctx, "tenant-a", ingestEntityRequest("batch-fail", "host:fail")); !errors.Is(err, ErrIngestWALFailed) {
		t.Fatalf("Accept on S3 WAL outage err = %v, want ErrIngestWALFailed", err)
	}
	readiness := service.Readiness()
	if readiness.Ready || readiness.Writable || readiness.LastError == "" {
		t.Fatalf("Readiness after fatal S3 WAL failure = %+v, want not ready/writable", readiness)
	}
	waitCtx, cancelWait := context.WithTimeout(ctx, time.Second)
	_, waitErr := service.Wait(waitCtx, prefixAcc)
	cancelWait()
	if !errors.Is(waitErr, ErrIngestWALFailed) {
		t.Fatalf("Wait after fatal WAL error = %v, want ErrIngestWALFailed", waitErr)
	}

	closeCtx, cancelClose := context.WithTimeout(ctx, 2*time.Second)
	closeErr := service.Close(closeCtx)
	cancelClose()
	closed = true
	if !errors.Is(closeErr, ErrIngestWALFailed) {
		t.Fatalf("Close after fatal WAL error = %v, want ErrIngestWALFailed", closeErr)
	}

	// Heal S3 and verify clean recovery of the durable prefix batch.
	srv.failPutPrefix.Store("")
	reopened, err := OpenIngestService(store, cfg)
	if err != nil {
		t.Fatalf("reopen IngestService: %v", err)
	}
	defer closeIngestService(t, reopened)

	flushCtx, flushCancel := context.WithTimeout(ctx, 5*time.Second)
	defer flushCancel()
	if err := reopened.FlushTenant(flushCtx, "tenant-a"); err != nil {
		t.Fatalf("FlushTenant after recovery: %v", err)
	}
	g, _, err := store.Load(ctx, "tenant-a")
	if err != nil {
		t.Fatalf("Load after recovery: %v", err)
	}
	if _, ok := g.GetEntity("host:ok"); !ok {
		t.Fatal("durable prefix batch lost across S3 WAL failure recovery")
	}
	if _, leaked := g.GetEntity("host:fail"); leaked {
		t.Fatal("unacknowledged failed WAL batch leaked into graph")
	}
}

// Only the crashed writer's stream should expire. Keep the normal lease
// duration for recovery, independent of the time taken by Parquet encoding.
func expireStoppedWALLease(t *testing.T, ctx context.Context, wal *IngestWAL) {
	t.Helper()
	data, meta, err := wal.objects.GetWithMeta(ctx, wal.leaseKey)
	if err != nil {
		t.Fatal(err)
	}
	var lease objectWALStreamLease
	if err := json.Unmarshal(data, &lease); err != nil {
		t.Fatal(err)
	}
	lease.ExpiresAt = time.Now().UTC().Add(-time.Second)
	data, err = json.Marshal(lease)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := wal.objects.PutConditional(ctx, wal.leaseKey, data, PutCondition{IfMatch: meta.ETag}); err != nil {
		t.Fatal(err)
	}
}

func TestObjectIngestWALOrphanWriterStreamRecoveryOnS3(t *testing.T) {
	ctx := context.Background()
	srv := newFakeS3Server(t, "graphdb-wal-orphan", false)

	// Writer A accepts 3 batches into S3 WAL and then crashes before flushing to graph.
	s3A := srv.newStore(t)
	storeA := NewTenantStoreWithOptions(s3A, "prod", TenantStoreOptions{
		InstanceID: "writer-pod-a",
	})
	cfgA := DefaultIngestServiceConfig("writer-pod-a")
	cfgA.OwnerID = "writer-pod-a"
	cfgA.WAL.Objects = s3A
	cfgA.WAL.Prefix = "prod"
	cfgA.WAL.OwnerID = "writer-pod-a"
	cfgA.WAL.FsyncInterval = time.Millisecond
	cfgA.FlushInterval = time.Hour

	serviceA, err := OpenIngestService(storeA, cfgA)
	if err != nil {
		t.Fatalf("OpenIngestService A: %v", err)
	}
	for i := 1; i <= 3; i++ {
		req := ingestEntityRequest(fmt.Sprintf("orphan-batch-%d", i), fmt.Sprintf("host:orphan-%d", i))
		if _, err := serviceA.Accept(ctx, "tenant-a", req); err != nil {
			t.Fatalf("writerA Accept %d: %v", i, err)
		}
	}

	// Simulate abrupt pod SIGKILL: stop local goroutines WITHOUT flushing queue or releasing S3 WAL lease.
	serviceA.cancel()
	<-serviceA.schedulerOK
	serviceA.workers.Wait()
	close(serviceA.wal.leaseClose)
	serviceA.wal.leaseWG.Wait()
	close(serviceA.wal.closeCh)
	<-serviceA.wal.doneCh
	storeA.StopBackground()

	// Stateless Writer B starts immediately: while writer A's WAL stream lease is still valid,
	// RecoverOrphanWriterWALs must NOT steal the active stream.
	s3B := srv.newStore(t)
	storeB := NewTenantStoreWithOptions(s3B, "prod", TenantStoreOptions{
		InstanceID: "writer-pod-b",
	})
	defer storeB.StopBackground()

	cfgB := DefaultIngestServiceConfig("writer-pod-b")
	cfgB.OwnerID = "writer-pod-b"
	cfgB.WAL.Objects = s3B
	cfgB.WAL.Prefix = "prod"
	cfgB.WAL.OwnerID = "writer-pod-b"
	cfgB.WAL.FsyncInterval = time.Millisecond
	cfgB.FlushInterval = 20 * time.Millisecond

	serviceB, err := OpenIngestService(storeB, cfgB)
	if err != nil {
		t.Fatalf("OpenIngestService B: %v", err)
	}
	defer closeIngestService(t, serviceB)

	if premature, err := serviceB.RecoverOrphanWriterWALs(ctx); err != nil || premature != 0 {
		t.Fatalf("premature orphan recovery = %d, %v, want 0 while lease active", premature, err)
	}

	expireStoppedWALLease(t, ctx, serviceA.wal)

	recovered, err := serviceB.RecoverOrphanWriterWALs(ctx)
	if err != nil || recovered != 3 {
		t.Fatalf("RecoverOrphanWriterWALs = %d, %v, want 3 replayed batches", recovered, err)
	}

	// Verify all 3 orphaned batches were committed to tenant-a in a single
	// batched manifest publish (1 commit segment covering versions 1..3) and
	// writer A's S3 WAL stream was cleaned up.
	g, manifest, err := storeB.Load(ctx, "tenant-a")
	if err != nil {
		t.Fatalf("Load tenant-a after orphan recovery: %v", err)
	}
	if g.Entities.Len() != 3 || manifest.Version != 3 {
		t.Fatalf("recovered graph entities=%d version=%d, want 3 entities version=3", g.Entities.Len(), manifest.Version)
	}
	if len(manifest.CommitSegments) != 1 || manifest.CommitSegments[0].Count != 3 {
		t.Fatalf("orphan batched CommitSegments = %+v, want 1 batched segment with count=3", manifest.CommitSegments)
	}
	for i := 1; i <= 3; i++ {
		id := fmt.Sprintf("host:orphan-%d", i)
		if _, ok := g.GetEntity(id); !ok {
			t.Fatalf("missing recovered entity %s", id)
		}
	}
	leftover, err := s3B.List(ctx, "prod/wal/writers/writer-pod-a/")
	if err != nil {
		t.Fatalf("list orphan WAL stream objects: %v", err)
	}
	// All segments must be removed; watermark-only checkpoint.wal (0 live records)
	// and retired lease.json stay in-place so late older-epoch zombies can never
	// resurrect already-recovered batches and FenceEpoch stays monotonic.
	if len(leftover) != 2 ||
		leftover[0].Key != "prod/wal/writers/writer-pod-a/checkpoint.wal" ||
		leftover[1].Key != "prod/wal/writers/writer-pod-a/lease.json" {
		t.Fatalf("orphan WAL stream leftover objects = %+v, want watermark checkpoint.wal + retired lease.json", leftover)
	}
	rawCkpt, err := s3B.Get(ctx, leftover[0].Key)
	if err != nil {
		t.Fatalf("get watermark checkpoint.wal: %v", err)
	}
	var ckptLive int
	var ckptEpoch int64
	if _, ckptErr := decodeIngestWALFrames(rawCkpt, leftover[0].Key, func(rec IngestWALRecord) error {
		if rec.Type == IngestWALCheckpointMeta {
			ckptEpoch = max(ckptEpoch, rec.checkpointEpoch)
			return nil
		}
		ckptLive++
		return nil
	}); ckptErr != nil || ckptLive != 0 || ckptEpoch < 2 {
		t.Fatalf("watermark checkpoint.wal live=%d epoch=%d err=%v, want 0 live recs with epoch >= 2", ckptLive, ckptEpoch, ckptErr)
	}
	rawLease, err := s3B.Get(ctx, leftover[1].Key)
	if err != nil {
		t.Fatalf("get retired lease.json: %v", err)
	}
	var retired objectWALStreamLease
	if err := json.Unmarshal(rawLease, &retired); err != nil || retired.Token != "" || retired.FenceEpoch < 2 {
		t.Fatalf("retired lease.json = %+v (err=%v), want empty Token and preserved FenceEpoch >= 2", retired, err)
	}
}

func TestObjectIngestWALOrphanRecoveryPreservesAttemptStatus(t *testing.T) {
	for _, shards := range []int{1, 2} {
		t.Run(fmt.Sprintf("shards_%d", shards), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			const tenant = "tenant-a" // routes to shard one when two shards are configured
			objects := &failIngestRecordOnceStore{ObjectStore: NewMemoryStore()}
			store := NewTenantStore(objects, "test")
			defer store.StopBackground()
			original := ingestEntityRequest("batch-1", "host:original")
			conflict := ingestEntityRequest(original.BatchID, "host:conflict")
			if result, err := store.Ingest(ctx, tenant, original); err != nil || result.Version != 1 {
				t.Fatalf("original write: %+v, %v", result, err)
			}
			cfg := testIngestServiceConfig(t)
			cfg.WAL.Dir = ""
			cfg.WAL.Objects = objects
			cfg.FlushInterval = time.Hour
			cfg.OwnerID = "new-writer"
			cfg.WALShards = shards
			service, err := OpenShardedIngestService(store, cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = service.Close(ctx) }()
			oldCfg := cfg
			oldCfg.OwnerID = "old-writer"
			oldCfg.WAL.OwnerID = oldCfg.OwnerID
			oldCfg.WALShards = 1
			orphan := func(request IngestRequest) {
				t.Helper()
				oldStore := NewTenantStore(objects, "test")
				defer oldStore.StopBackground()
				old, err := OpenIngestService(oldStore, oldCfg)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := old.Accept(ctx, tenant, request); err != nil {
					t.Fatal(err)
				}
				crashIngestService(t, old)
			}
			recoverStream := func(failCheckpoint bool) {
				t.Helper()
				prefix := oldCfg.WAL.streamPrefix()
				if failCheckpoint {
					objects.mu.Lock()
					objects.failKey = path.Join(prefix, ingestWALCheckpointObject)
					objects.failed = false
					objects.mu.Unlock()
				}
				count, err := service.shards[0].recoverSingleOrphanWALStream(ctx, path.Join(prefix, ingestWALLeaseObject))
				if (err != nil) != failCheckpoint || failCheckpoint && count != 1 {
					t.Fatalf("orphan recovery (fail checkpoint = %t): %d, %v", failCheckpoint, count, err)
				}
			}
			local := func(request IngestRequest, wantCode string) {
				t.Helper()
				accepted, err := service.Accept(ctx, tenant, request)
				if err != nil {
					t.Fatal(err)
				}
				if result, err := service.WaitCommitted(ctx, accepted); err != nil || result.ErrorCode != wantCode {
					t.Fatalf("local write: %+v, %v", result, err)
				}
			}
			check := func(want string) {
				t.Helper()
				status, err := service.Status(ctx, tenant, original.Source, original.CollectorID, original.BatchID)
				if err != nil || status.State != want || status.Result == nil ||
					want == IngestStateFailed && status.Result.ErrorCode != IngestErrorIdempotencyConflict ||
					want == IngestStateCommitted && status.Result.Version != 1 {
					t.Fatalf("want %s, got %+v, %v", want, status, err)
				}
				_, err = store.GetIngestAttemptFailure(ctx, service.shardFor(tenant).WriterID(), tenant, original.Source, original.CollectorID, original.BatchID)
				if want == IngestStateFailed && err != nil || want == IngestStateCommitted && !errors.Is(err, ErrNotFound) {
					t.Fatalf("durable attempt for %s: %v", want, err)
				}
			}

			// The older local caller still receives its own conflict, while
			// status follows the newer exact replay recovered before the flush.
			older, err := service.Accept(ctx, tenant, conflict)
			if err != nil {
				t.Fatal(err)
			}
			orphan(original)
			recoverStream(false)
			if result, err := service.WaitCommitted(ctx, older); err != nil || result.ErrorCode != IngestErrorIdempotencyConflict {
				t.Fatalf("older conflict: %+v, %v", result, err)
			}
			check(IngestStateCommitted)

			// A crash after takeover only leaves the older conflict in the
			// local WAL. Its recovery must still respect the durable ordering.
			if _, err := service.Accept(ctx, tenant, conflict); err != nil {
				t.Fatal(err)
			}
			orphan(original)
			recoverStream(false)
			for _, shard := range service.shards {
				crashIngestService(t, shard)
			}
			restarted, err := OpenShardedIngestService(store, cfg)
			if err != nil {
				t.Fatal(err)
			}
			service = restarted
			if err := service.FlushTenant(ctx, tenant); err != nil {
				t.Fatal(err)
			}
			check(IngestStateCommitted)

			// A fresh acceptance of a committed payload can finish before
			// the first takeover of an older, still unpublished conflict.
			orphan(conflict)
			local(original, "")
			check(IngestStateCommitted)
			recoverStream(false)
			check(IngestStateCommitted)

			// A checkpoint retry must not restore an already resolved failure.
			orphan(conflict)
			recoverStream(true)
			check(IngestStateFailed)
			local(original, "")
			recoverStream(false)
			check(IngestStateCommitted)

			// Even the first takeover of an older replay must leave a newer
			// local failure and its cached status intact.
			orphan(original)
			local(conflict, IngestErrorIdempotencyConflict)
			recoverStream(false)
			check(IngestStateFailed)

			// A newer exact replay clears that failure, but its cleanup must
			// never clear a subsequent conflict.
			orphan(original)
			recoverStream(true)
			check(IngestStateCommitted)
			local(conflict, IngestErrorIdempotencyConflict)
			recoverStream(false)
			check(IngestStateFailed)
			if version, err := store.CurrentVersion(ctx, tenant); err != nil || version != 1 {
				t.Fatalf("graph version after replay = %d, err = %v", version, err)
			}
		})
	}
}

func TestObjectIngestWALOrphanRecoveryReleasesLeaseOnApplyError(t *testing.T) {
	ctx := context.Background()
	srv := newFakeS3Server(t, "graphdb-wal-orphan-release", false)

	// Writer A accepts 2 batches for tenant-a and 1 for tenant-b, then crashes.
	s3A := srv.newStore(t)
	storeA := NewTenantStoreWithOptions(s3A, "prod", TenantStoreOptions{
		InstanceID: "writer-pod-a",
	})
	cfgA := DefaultIngestServiceConfig("writer-pod-a")
	cfgA.OwnerID = "writer-pod-a"
	cfgA.WAL.Objects = s3A
	cfgA.WAL.Prefix = "prod"
	cfgA.WAL.OwnerID = "writer-pod-a"
	cfgA.WAL.FsyncInterval = time.Millisecond
	cfgA.FlushInterval = time.Hour

	serviceA, err := OpenIngestService(storeA, cfgA)
	if err != nil {
		t.Fatalf("OpenIngestService A: %v", err)
	}
	for _, item := range []struct {
		tenant string
		key    string
		id     string
	}{
		{"tenant-a", "orphan-a1", "host:a1"},
		{"tenant-b", "orphan-b1", "host:b1"},
		{"tenant-a", "orphan-a2", "host:a2"},
	} {
		if _, err := serviceA.Accept(ctx, item.tenant, ingestEntityRequest(item.key, item.id)); err != nil {
			t.Fatalf("writerA Accept %s: %v", item.key, err)
		}
	}
	// Crash writer A abruptly without closing WAL cleanly.
	serviceA.cancel()
	<-serviceA.schedulerOK
	serviceA.workers.Wait()
	close(serviceA.wal.leaseClose)
	serviceA.wal.leaseWG.Wait()
	close(serviceA.wal.closeCh)
	<-serviceA.wal.doneCh
	storeA.StopBackground()

	expireStoppedWALLease(t, ctx, serviceA.wal)

	// Writer B uses a long WAL LeaseTTL (10s) and fails during apply due to an injected
	// S3 Put failure on tenant commits. It must immediately release the orphan claim lease
	// on failure so a retry succeeds right away without waiting 10s!
	s3B := srv.newStore(t)
	storeB := NewTenantStoreWithOptions(s3B, "prod", TenantStoreOptions{
		InstanceID: "writer-pod-b",
		LeaseTTL:   10 * time.Second,
	})
	defer storeB.StopBackground()

	cfgB := DefaultIngestServiceConfig("writer-pod-b")
	cfgB.OwnerID = "writer-pod-b"
	cfgB.WAL.Objects = s3B
	cfgB.WAL.Prefix = "prod"
	cfgB.WAL.OwnerID = "writer-pod-b"
	cfgB.WAL.LeaseTTL = 10 * time.Second
	cfgB.WAL.FsyncInterval = time.Millisecond
	cfgB.FlushInterval = 20 * time.Millisecond

	serviceB, err := OpenIngestService(storeB, cfgB)
	if err != nil {
		t.Fatalf("OpenIngestService B: %v", err)
	}
	defer closeIngestService(t, serviceB)

	srv.failPutPrefix.Store("prod/tenants/")
	recovered, err := serviceB.RecoverOrphanWriterWALs(ctx)
	if err != nil {
		t.Fatalf("RecoverOrphanWriterWALs top-level err = %v", err)
	}
	if recovered != 0 {
		t.Fatalf("recovered during injected tenant Put failure = %d, want 0", recovered)
	}

	// Clear injected failure and immediately retry: must recover all 3 batches right away
	// (proving the 10s claim lease was released on apply error) while preserving interleaved
	// tenant ordering (tenant-a gets v1 then v2, tenant-b gets v1).
	srv.failPutPrefix.Store("")
	recovered, err = serviceB.RecoverOrphanWriterWALs(ctx)
	if err != nil || recovered != 3 {
		t.Fatalf("immediate retry RecoverOrphanWriterWALs = %d, %v, want 3", recovered, err)
	}
	gA, mA, err := storeB.Load(ctx, "tenant-a")
	if err != nil || gA.Entities.Len() != 2 || mA.Version != 2 {
		t.Fatalf("tenant-a after interleaved recovery entities=%d version=%d err=%v, want 2 entities version=2", gA.Entities.Len(), mA.Version, err)
	}
	gB, mB, err := storeB.Load(ctx, "tenant-b")
	if err != nil || gB.Entities.Len() != 1 || mB.Version != 1 {
		t.Fatalf("tenant-b after interleaved recovery entities=%d version=%d err=%v, want 1 entity version=1", gB.Entities.Len(), mB.Version, err)
	}
}

type pausedCheckpointStore struct {
	ObjectStore
	entered, resume chan struct{}
}

func (b *pausedCheckpointStore) PutConditional(ctx context.Context, key string, data []byte, cond PutCondition) (ObjectMeta, error) {
	if strings.HasSuffix(key, "/checkpoint.wal") {
		close(b.entered)
		<-b.resume
	}
	return b.ObjectStore.PutConditional(ctx, key, data, cond)
}

func TestObjectIngestWALConcurrentCheckpointKeepsNewTail(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	b := &pausedCheckpointStore{NewMemoryStore(), make(chan struct{}), make(chan struct{})}
	cfg := DefaultIngestWALConfig("checkpoint-tail")
	cfg.Objects = b
	w, err := openIngestWAL(cfg, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	resume := sync.OnceFunc(func() { close(b.resume) })
	defer resume()
	appendFrame := func(kind IngestWALRecordType, id string) {
		t.Helper()
		if r, err := w.Append(ctx, kind, []byte(fmt.Sprintf(`{"record_id":%q}`, id))); err != nil || !r.Durable {
			t.Fatalf("append %s: %+v %v", id, r, err)
		}
	}
	appendFrame(IngestWALAccepted, "a")
	done := make(chan error, 1)
	w.requestCheckpoint(func(err error) { done <- err })
	select {
	case <-b.entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	appendFrame(IngestWALFinalized, "a")
	appendFrame(IngestWALAccepted, "b")
	resume()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	var got []string
	reopened, err := openIngestWAL(cfg, func(rec IngestWALRecord) error {
		if rec.Type != IngestWALCheckpointMeta {
			got = append(got, fmt.Sprintf("%d/%d/%s", rec.LSN, rec.Type, rec.Payload))
		}
		return nil
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	want := fmt.Sprintf(`[1/%d/{"record_id":"a"} 2/%d/{"record_id":"a"} 3/%d/{"record_id":"b"}]`, IngestWALAccepted, IngestWALFinalized, IngestWALAccepted)
	if fmt.Sprint(got) != want {
		t.Fatalf("replayed %v, want %s", got, want)
	}
}

func TestObjectWALPartialPruneAfterTakeoverPreservesLiveTail(t *testing.T) {
	ctx := context.Background()
	cfg := DefaultIngestWALConfig("stream")
	cfg.Objects = NewMemoryStore()
	cfg.FsyncInterval = time.Millisecond
	open := func(replay func(IngestWALRecord) error) *IngestWAL {
		w, err := openIngestWAL(cfg, replay, nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := w.Close(); err != nil {
				t.Error(err)
			}
		})
		return w
	}
	first := open(nil)
	retired := []byte(`{"record_id":"retired"}`)
	pending := []byte(`{"record_id":"pending"}`)
	for _, item := range []struct {
		kind IngestWALRecordType
		data []byte
	}{
		{IngestWALAccepted, retired}, {IngestWALFinalized, retired}, {IngestWALAccepted, pending},
	} {
		if _, err := first.Append(ctx, item.kind, item.data); err != nil {
			t.Fatal(err)
		}
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	second := open(nil)
	if second.leaseEpoch <= first.leaseEpoch {
		t.Fatal("expected a new writer epoch")
	}
	if err := second.Prune(ctx, 3); err != nil {
		t.Fatal(err)
	}
	if err := second.Close(); err != nil {
		t.Fatal(err)
	}
	var accepted []uint64
	third := open(func(rec IngestWALRecord) error {
		if rec.Type == IngestWALAccepted {
			accepted = append(accepted, rec.LSN)
		}
		return nil
	})
	if len(accepted) != 1 || accepted[0] != 3 {
		t.Fatalf("recovered ACCEPTED LSNs %v, want [3]", accepted)
	}
	next, err := third.Append(ctx, IngestWALFinalized, pending)
	if err != nil || next.LSN != 4 {
		t.Fatalf("next append = %+v, %v, want LSN 4", next, err)
	}
}

func TestObjectWALPartialPruneNeverRewindsPublishedWatermark(t *testing.T) {
	ctx := context.Background()
	cfg := DefaultIngestWALConfig("partial")
	cfg.Objects = NewMemoryStore()
	cfg.FsyncInterval = time.Millisecond
	w, err := openIngestWAL(cfg, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	for _, id := range []string{"a", "b", "c"} {
		for _, kind := range []IngestWALRecordType{IngestWALAccepted, IngestWALFinalized} {
			if _, err := w.Append(ctx, kind, []byte(fmt.Sprintf(`{"record_id":%q}`, id))); err != nil {
				t.Fatal(err)
			}
		}
	}
	// No live records remain. The checkpoint covers all six records,
	// but this partial prune only retires the first two segments.
	if err := w.Prune(ctx, 3); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Append(ctx, IngestWALAccepted, []byte(`{"record_id":"d"}`)); err != nil {
		t.Fatal(err)
	}
	if err := w.Prune(ctx, 4); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	var seq []uint64
	again, err := openIngestWAL(cfg, func(rec IngestWALRecord) error {
		if rec.Type != IngestWALCheckpointMeta {
			seq = append(seq, rec.LSN)
		}
		return nil
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer again.Close()
	if len(seq) != 1 || seq[0] != 7 {
		t.Fatalf("replay %v, want [7] after checkpoint through LSN 6", seq)
	}
}

func TestObjectWALGapCannotBeSilentlySkippedByWriterOrOrphan(t *testing.T) {
	for _, orphan := range []bool{false, true} {
		for _, checkpoint := range []bool{false, true} {
			t.Run(fmt.Sprintf("orphan=%t/checkpoint=%t", orphan, checkpoint), func(t *testing.T) {
				ctx := context.Background()
				mem := NewMemoryStore()
				cfg := DefaultIngestWALConfig("stream")
				cfg.Objects = mem
				cfg.FsyncInterval = 0
				w, err := openIngestWAL(cfg, nil, nil)
				if err != nil {
					t.Fatal(err)
				}
				defer w.Close()
				for _, name := range []string{"a", "b", "c"} {
					if _, err := w.Append(ctx, IngestWALFinalized, []byte(fmt.Sprintf(`{"record_id":%q}`, name))); err != nil {
						t.Fatal(err)
					}
					if name == "a" && checkpoint {
						if err := w.Prune(ctx, 2); err != nil {
							t.Fatal(err)
						}
					}
				}
				if err := w.Close(); err != nil {
					t.Fatal(err)
				}
				segments := path.Join(cfg.streamPrefix(), "segments") + "/"
				if err := mem.Delete(ctx, segments+formatObjectWALSegmentName(w.leaseEpoch, 2, 2)); err != nil {
					t.Fatal(err)
				}
				if orphan {
					store := NewTenantStore(mem, "")
					defer store.StopBackground()
					sc := DefaultIngestServiceConfig("other")
					sc.WAL.Objects = mem
					service, err := OpenIngestService(store, sc)
					if err != nil {
						t.Fatal(err)
					}
					defer service.Close(ctx)
					if _, err := service.recoverSingleOrphanWALStream(ctx, w.leaseKey); !errors.Is(err, ErrIngestWALCorrupt) {
						t.Errorf("orphan recovery skipped missing segment 2: %v", err)
					}
				} else {
					reopened, err := openIngestWAL(cfg, nil, nil)
					if reopened != nil {
						_ = reopened.Close()
					}
					if !errors.Is(err, ErrIngestWALCorrupt) {
						t.Errorf("writer skipped missing segment 2: %v", err)
					}
				}
				if _, err := mem.Get(ctx, segments+formatObjectWALSegmentName(w.leaseEpoch, 3, 3)); err != nil {
					t.Errorf("lost remaining segment after failed recovery: %v", err)
				}
			})
		}
	}
}

func TestObjectWALCheckpointPreservesPlanAcrossLegacyPublication(t *testing.T) {
	ctx := context.Background()
	cfg := DefaultIngestWALConfig("legacy-plan")
	cfg.Objects = NewMemoryStore()
	cfg.FsyncInterval = 0
	first, err := openIngestWAL(cfg, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	var expected ingestRecovery
	for _, item := range []struct {
		kind    IngestWALRecordType
		payload string
	}{
		{IngestWALAccepted, `{"record_id":"r","tenant_id":"t","state":"accepted"}`},
		{IngestWALPrepared, `{"items":[{"record_id":"r","prepared":{"flush_id":"f","base_version":2}}]}`},
		{IngestWALPublished, `{"record_id":"r","state":"published"}`},
	} {
		payload := []byte(item.payload)
		result, err := first.Append(ctx, item.kind, payload)
		if err != nil {
			t.Fatal(err)
		}
		if err := expected.apply(IngestWALRecord{Type: item.kind, LSN: result.LSN, Payload: payload}); err != nil {
			t.Fatal(err)
		}
	}
	if err := first.prune(ctx, 0, true); err != nil {
		t.Fatal(err)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	var got ingestRecovery
	second, err := openIngestWAL(cfg, got.apply, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	want := expected.pending["r"].envelope
	if p := got.pending["r"]; p == nil || p.state != IngestStatePublished || p.envelope.Prepared == nil || !reflect.DeepEqual(p.envelope, want) {
		t.Fatalf("checkpoint lost prepared data: pending=%+v, want publication with plan %+v", p, want.Prepared)
	}
}

func TestObjectWALCheckpointOwnsLegacyPreparedBytes(t *testing.T) {
	ctx := t.Context()
	cfg := DefaultIngestWALConfig("legacy-replay")
	cfg.Objects = NewMemoryStore()
	cfg.FsyncInterval = 0
	writer, err := openIngestWAL(cfg, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	for _, rec := range []IngestWALRecord{
		{Type: IngestWALAccepted, Payload: []byte(`{"record_id":"r","tenant_id":"t"}`)},
		{Type: IngestWALPrepared, Payload: []byte(`{"record_id":"r","state":"prepared","prepared":{"flush_id":"f"}}`)},
	} {
		if _, err := writer.Append(ctx, rec.Type, rec.Payload); err != nil {
			t.Fatal(err)
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	recovered, err := openIngestWAL(cfg, func(rec IngestWALRecord) error {
		// Reusing scratch space after consuming a frame must not mutate the
		// writer's independent representation of its next checkpoint.
		clear(rec.Payload)
		return nil
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer recovered.Close()
	if err := recovered.prune(ctx, 0, true); err != nil {
		t.Fatal(err)
	}
	if err := recovered.Close(); err != nil {
		t.Fatal(err)
	}
	var replay ingestRecovery
	last, err := openIngestWAL(cfg, replay.apply, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer last.Close()
	if p := replay.pending["r"]; p == nil || p.envelope.Prepared == nil || p.envelope.Prepared.FlushID != "f" {
		t.Fatalf("plan after checkpoint: %+v", p)
	}
}

func TestRecoveryRequiresUnambiguousLiveRecords(t *testing.T) {
	accepted := IngestWALRecord{Type: IngestWALAccepted, LSN: 1, Payload: []byte(`{"record_id":"r","tenant_id":"t"}`)}
	reused := IngestWALRecord{Type: IngestWALAccepted, LSN: 2, Payload: []byte(`{"record_id":"r","tenant_id":"t2"}`)}
	legacy := IngestWALRecord{Type: IngestWALPrepared, LSN: 2, Payload: []byte(`{"record_id":"r","state":"prepared","prepared":{"flush_id":"f"}}`)}
	published := IngestWALRecord{Type: IngestWALPublished, LSN: 2, Payload: []byte(`{"record_id":"r","state":"published"}`)}
	terminal := IngestWALRecord{Type: IngestWALFinalized, LSN: 3, Payload: []byte(`{"record_id":"r"}`)}
	next := reused
	next.LSN = 4
	for _, tc := range []struct {
		name    string
		records []IngestWALRecord
		wantErr bool
	}{
		{"two active owners", []IngestWALRecord{accepted, reused}, true},
		{"legacy plan lost its owner", []IngestWALRecord{legacy}, true},
		{"publication lost its owner", []IngestWALRecord{published}, true},
		{"resolved plan", []IngestWALRecord{legacy, terminal}, false},
		{"resolved publication", []IngestWALRecord{published, terminal}, false},
		{"new lifecycle", []IngestWALRecord{accepted, terminal, next}, false},
		{"no active after terminal", []IngestWALRecord{accepted, legacy, terminal}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var r ingestRecovery
			var err error
			for _, rec := range tc.records {
				if err = r.apply(rec); err != nil {
					break
				}
			}
			if err == nil {
				err = r.validate()
			}
			if tc.wantErr && !errors.Is(err, ErrIngestWALCorrupt) || !tc.wantErr && err != nil {
				t.Fatalf("want corrupt=%t, got %v", tc.wantErr, err)
			}
		})
	}
}
