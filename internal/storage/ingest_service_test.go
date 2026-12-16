package storage

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"runtime"
	"runtime/debug"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"

	"go.opentelemetry.io/otel"
)

func TestIngestServiceRecoveryBoundsTerminalHistory(t *testing.T) {
	config := DefaultIngestServiceConfig(t.TempDir())
	config.WAL.Objects = NewMemoryStore()
	config.WAL.Prefix = "test"
	config.QueueMemoryBytes = 8 << 20
	config.FlushInterval = time.Hour
	var segBuf bytes.Buffer
	var lsn uint64
	write := func(kind IngestWALRecordType, value any) {
		t.Helper()
		payload, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		lsn++
		if err := encodeIngestWALFrame(&segBuf, kind, lsn, payload); err != nil {
			t.Fatal(err)
		}
	}
	for i := range 128 {
		id := fmt.Sprintf("history-%d", i)
		request := ingestEntityRequest(id, id)
		request.Items[0].Entity.Fields = map[string]any{"payload": strings.Repeat("x", 1<<20)}
		write(IngestWALAccepted, walIngestEnvelope{RecordID: id, TenantID: "tenant-a", Request: request, AcceptedAt: time.Now().UTC(), State: IngestStateAccepted})
		if i > 0 {
			write(IngestWALFinalized, walPendingStateEnvelope{RecordID: id, State: IngestStateCommitted})
		}
	}
	segKey := path.Join(config.WAL.streamPrefix(), "segments", formatObjectWALSegmentName(1, 1, 1))
	if err := config.WAL.Objects.Put(context.Background(), segKey, segBuf.Bytes()); err != nil {
		t.Fatal(err)
	}
	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)
	previousLimit := debug.SetMemoryLimit(int64(before.HeapAlloc) + 48<<20)
	defer debug.SetMemoryLimit(previousLimit)
	stop := make(chan struct{})
	peakResult := make(chan uint64, 1)
	go func() {
		var peak uint64
		ticker := time.NewTicker(time.Millisecond)
		defer ticker.Stop()
		for {
			var stats runtime.MemStats
			runtime.ReadMemStats(&stats)
			peak = max(peak, stats.HeapAlloc)
			select {
			case <-stop:
				peakResult <- peak
				return
			case <-ticker.C:
			}
		}
	}()
	store := NewTenantStore(NewMemoryStore(), "test")
	service, err := OpenIngestService(store, config)
	close(stop)
	peak := <-peakResult
	t.Logf("recovery peak heap growth=%d bytes for 128 MiB retained history", peak-before.HeapAlloc)
	if err != nil {
		t.Fatal(err)
	}
	defer closeIngestService(t, service)
	// GOMEMLIMIT is soft: retaining the raw 128 MiB history still exceeds this
	// allowance. Streaming recovery needs only live requests and one frame.
	if peak > before.HeapAlloc+96<<20 {
		t.Errorf("recovery retained terminal history: peak heap growth=%d", peak-before.HeapAlloc)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := service.FlushTenant(ctx, "tenant-a"); err != nil {
		t.Fatal(err)
	}
	g, manifest, err := store.Load(ctx, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	if manifest.Version != 1 || g.Entities.Len() != 1 {
		t.Fatalf("replayed completed history: version=%d entities=%d", manifest.Version, g.Entities.Len())
	}
}

func TestIngestSchedulerCollectsAcceptedWorkBeforeExpiredDispatch(t *testing.T) {
	for _, recovered := range []bool{false, true} {
		for range 32 {
			ctx, cancel := context.WithCancel(context.Background())
			service := &IngestService{
				config: IngestServiceConfig{FlushInterval: time.Second, FlushMaxRequests: 4, FlushMaxBytes: 1024},
				runCtx: ctx, enqueueCh: make(chan *ingestPending, 4), readyCh: make(chan ingestTenantFlush),
				forceCh: make(chan ingestForceRequest), completeCh: make(chan ingestWorkerCompletion),
				shutdownCh: make(chan struct{}), schedulerOK: make(chan struct{}),
			}
			order := []uint64{3, 1, 4, 2}
			if recovered {
				order = []uint64{1, 2, 3, 4, 5, 6, 7, 8}
			}
			var initial []*ingestPending
			for _, sequence := range order {
				pending := &ingestPending{acceptedLSN: sequence, acceptedSequence: sequence, bytes: 1,
					envelope: walIngestEnvelope{RecordID: fmt.Sprint(sequence), TenantID: "tenant-a", AcceptedAt: time.Now().Add(-time.Hour)}}
				if recovered {
					pending.acceptedSequence = 0
				}
				if recovered {
					initial = append(initial, pending)
				} else {
					service.enqueueCh <- pending
				}
			}
			go service.schedule(initial...)
			var flush ingestTenantFlush
			select {
			case flush = <-service.readyCh:
			case <-time.After(time.Second):
				cancel()
				<-service.schedulerOK
				t.Fatal("expired accepted work was not dispatched")
			}
			cancel()
			<-service.schedulerOK
			if len(flush.items) != len(order) {
				t.Fatalf("split already accepted work into another publication: got %d items, recovered=%v", len(flush.items), recovered)
			}
			for index, pending := range flush.items {
				if pending.envelope.RecordID != fmt.Sprint(index+1) {
					t.Fatal("dispatch changed WAL admission order")
				}
			}
		}
	}
}

func TestWaitCommittedJoinsInflightTenantAdmission(t *testing.T) {
	for _, tc := range []struct {
		name, peer string
		interval   time.Duration
		join, skip bool
	}{
		{"concurrent", "tenant-a", 100 * time.Millisecond, true, false},
		{"bulk interval", "tenant-a", 10 * time.Second, true, false},
		{"canceled peer", "tenant-a", 100 * time.Millisecond, true, true},
		{"other tenant", "tenant-b", 10 * time.Second, false, false},
		{"stalled peer", "tenant-a", 10 * time.Second, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				s := &IngestService{
					config: IngestServiceConfig{AdaptiveFlush: true, FlushInterval: tc.interval, FlushMaxRequests: 8, FlushMaxBytes: 1024},
					wal:    &IngestWAL{s3IngestOptimizations: true},
					runCtx: ctx, enqueueCh: make(chan *ingestPending), readyCh: make(chan ingestTenantFlush, 1),
					forceCh: make(chan ingestForceRequest), completeCh: make(chan ingestWorkerCompletion),
					shutdownCh: make(chan struct{}), schedulerOK: make(chan struct{}),
				}
				go s.schedule()
				newItem := func(seq uint64) *ingestPending {
					return &ingestPending{acceptedLSN: seq, acceptedSequence: seq, done: make(chan struct{}), bytes: 1,
						envelope: walIngestEnvelope{TenantID: "tenant-a", RecordID: fmt.Sprint(seq), AcceptedAt: time.Now()}}
				}
				first, peer := newItem(1), newItem(2)
				s.mu.Lock()
				s.accepting = map[string]*ingestAcceptFlight{"second": {tenantID: tc.peer}}
				s.mu.Unlock()
				s.enqueueCh <- first
				done := make(chan error, 1)
				go func() {
					_, err := s.WaitCommitted(ctx, acceptanceFromPending(first, "writer", IngestWALDurabilitySync))
					done <- err
				}()
				start := time.Now()
				synctest.Wait()
				if tc.join {
					select {
					case <-s.readyCh:
						t.Fatal("synchronous wait split concurrent admissions")
					default:
					}
					time.Sleep(17 * time.Millisecond)
					s.mu.Lock()
					delete(s.accepting, "second")
					s.mu.Unlock()
					peer.skipSequence = tc.skip
					s.enqueueCh <- peer
				}
				select {
				case f := <-s.readyCh:
					want := 1
					if tc.join && !tc.skip {
						want = 2
					}
					if len(f.items) != want || f.items[0] != first || want == 2 && f.items[1] != peer {
						t.Fatalf("group size %d, want %d in WAL order", len(f.items), want)
					}
					if tc.peer != "tenant-a" && time.Since(start) > 0 {
						t.Fatalf("unrelated admission delayed synchronous wait by %v", time.Since(start))
					}
				case <-time.After(60 * time.Millisecond):
					t.Fatalf("synchronous wait inherited the normal batching delay (%v)", time.Since(start))
				}
				close(first.done)
				if err := <-done; err != nil {
					t.Fatal(err)
				}
			})
		})
	}
}

func TestWaitCommittedDoesNotForceLaterBatches(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		service := &IngestService{
			config: IngestServiceConfig{FlushInterval: time.Hour, FlushMaxRequests: 4, FlushMaxBytes: 1024},
			runCtx: ctx, enqueueCh: make(chan *ingestPending), readyCh: make(chan ingestTenantFlush, 1),
			forceCh: make(chan ingestForceRequest), completeCh: make(chan ingestWorkerCompletion),
			shutdownCh: make(chan struct{}), schedulerOK: make(chan struct{}),
		}
		go service.schedule()
		first := &ingestPending{acceptedLSN: 1, done: make(chan struct{}), envelope: walIngestEnvelope{
			TenantID: "tenant-a", RecordID: "first", AcceptedAt: time.Now(), Request: IngestRequest{FullSync: true},
		}}
		service.enqueueCh <- first
		<-service.readyCh
		second := &ingestPending{acceptedLSN: 2, envelope: walIngestEnvelope{
			TenantID: "tenant-a", RecordID: "second", AcceptedAt: time.Now(),
		}}
		service.enqueueCh <- second
		// A late synchronous waiter for the in-flight batch must not turn
		// unrelated asynchronous writes into one-request publications.
		done := make(chan error, 1)
		go func() {
			_, err := service.WaitCommitted(ctx, acceptanceFromPending(first, "writer", IngestWALDurabilitySync))
			done <- err
		}()
		synctest.Wait()
		close(first.done)
		service.completeCh <- ingestWorkerCompletion{tenantID: "tenant-a", maxLSN: 1}
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		select {
		case <-service.readyCh:
			t.Fatal("waiting for the in-flight batch bypassed the next batch's flush interval")
		default:
		}
	})
}

func TestWALBurstDrainsPartialGroupsWithoutAdvancingOtherTenants(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		service := &IngestService{
			config: IngestServiceConfig{AdaptiveFlush: true, FlushInterval: 10 * time.Second, FlushMaxRequests: 256, FlushMaxBytes: 1024},
			runCtx: ctx, enqueueCh: make(chan *ingestPending), readyCh: make(chan ingestTenantFlush, 2),
			forceCh: make(chan ingestForceRequest), completeCh: make(chan ingestWorkerCompletion),
			shutdownCh: make(chan struct{}), schedulerOK: make(chan struct{}),
		}
		go service.schedule()
		send := func(tenant string, lsn uint64) {
			service.enqueueCh <- &ingestPending{acceptedLSN: lsn, envelope: walIngestEnvelope{TenantID: tenant, AcceptedAt: time.Now()}}
		}
		receive := func(first uint64, size int) {
			t.Helper()
			select {
			case group := <-service.readyCh:
				if group.tenantID != "hot" || len(group.items) != size || group.items[0].acceptedLSN != first {
					t.Fatalf("unexpected group: tenant=%s size=%d first=%d", group.tenantID, len(group.items), group.items[0].acceptedLSN)
				}
			case <-time.After(100 * time.Millisecond):
				t.Fatal("a burst fell back to the full batching interval")
			}
		}
		send("cold", 1)
		for i := uint64(2); i < 2+walBurstRequests; i++ {
			send("hot", i)
		}
		receive(2, walBurstRequests)
		// A small group following another small group used to wait a
		// full interval even if the tenant was continuously busy.
		for i := uint64(2 + walBurstRequests); i < 4+walBurstRequests; i++ {
			send("hot", i)
			service.completeCh <- ingestWorkerCompletion{tenantID: "hot", maxLSN: i - 1}
			receive(i, 1)
		}
		service.completeCh <- ingestWorkerCompletion{tenantID: "hot", maxLSN: 3 + walBurstRequests}
		send("hot", 4+walBurstRequests)
		select {
		case group := <-service.readyCh:
			t.Fatalf("idle tenant %s inherited burst mode", group.tenantID)
		case <-time.After(time.Second):
		}
	})
}

// Simulate an occupied worker. New admissions must not move an already
// runnable tenant behind every other tenant whose timer expires in turn.
func TestIngestSchedulerPreservesReadyOrderDuringContinuousInput(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		s := &IngestService{
			config: IngestServiceConfig{AdaptiveFlush: true, FlushInterval: 100 * time.Millisecond, FlushMaxRequests: 256, FlushMaxBytes: 1024},
			wal:    &IngestWAL{s3IngestOptimizations: true},
			runCtx: ctx, enqueueCh: make(chan *ingestPending), readyCh: make(chan ingestTenantFlush),
			forceCh: make(chan ingestForceRequest), completeCh: make(chan ingestWorkerCompletion),
			shutdownCh: make(chan struct{}), schedulerOK: make(chan struct{}),
		}
		go s.schedule()
		var seq uint64
		submit := func(tenant string) {
			seq++
			s.enqueueCh <- &ingestPending{acceptedLSN: seq, acceptedSequence: seq, bytes: 1, envelope: walIngestEnvelope{TenantID: tenant, AcceptedAt: time.Now()}}
		}
		for range 4 {
			submit("busy")
		}
		submit("quiet")
		time.Sleep(125 * time.Millisecond)
		submit("busy")
		synctest.Wait()
		first := <-s.readyCh
		if first.tenantID != "busy" || len(first.items) != 5 || first.items[4].acceptedLSN != 6 {
			t.Fatalf("dispatched %q (%d requests) before the earliest ready cohort", first.tenantID, len(first.items))
		}
		submit("busy")
		s.completeCh <- ingestWorkerCompletion{tenantID: "busy", maxLSN: 6}
		time.Sleep(time.Second)
		if next := <-s.readyCh; next.tenantID != "quiet" || len(next.items) != 1 {
			t.Fatalf("follow-up overtook waiting tenant: %q (%d requests)", next.tenantID, len(next.items))
		}
	})
}

func TestS3RecoverySharesWorkerWithoutSplittingPreparedCohorts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		s := &IngestService{
			config: IngestServiceConfig{FlushInterval: time.Second, FlushMaxRequests: 2, FlushMaxBytes: 1024},
			wal:    &IngestWAL{s3IngestOptimizations: true},
			runCtx: ctx, enqueueCh: make(chan *ingestPending), readyCh: make(chan ingestTenantFlush),
			completeCh: make(chan ingestWorkerCompletion), schedulerOK: make(chan struct{}),
		}
		var initial []*ingestPending
		for n := uint64(1); n <= 6; n++ {
			p := &ingestPending{acceptedLSN: n, bytes: 1, envelope: walIngestEnvelope{TenantID: "backlog", AcceptedAt: time.Now().Add(-2 * time.Minute)}}
			if n <= 3 {
				p.envelope.Prepared = &IngestPreparedRequest{FlushID: "prepared"}
			}
			if n == 6 {
				p.envelope.TenantID = "other"
				p.envelope.AcceptedAt = time.Now().Add(-time.Minute)
			}
			initial = append(initial, p)
		}
		go s.schedule(initial...)
		check := func(tenant string, expected ...uint64) {
			t.Helper()
			select {
			case g := <-s.readyCh:
				if g.tenantID != tenant || len(g.items) != len(expected) {
					t.Fatalf("got %s (%d requests), want %s %v", g.tenantID, len(g.items), tenant, expected)
				}
				for i, item := range g.items {
					if item.acceptedLSN != expected[i] {
						t.Fatalf("got LSN %d, want %d", item.acceptedLSN, expected[i])
					}
				}
			case <-time.After(100 * time.Millisecond):
				t.Fatalf("ready work stalled for %s", tenant)
			}
		}
		check("backlog", 1, 2, 3)
		// New work cannot overtake the original remainder.
		s.enqueueCh <- &ingestPending{acceptedLSN: 7, bytes: 1, envelope: walIngestEnvelope{TenantID: "backlog", AcceptedAt: time.Now()}}
		s.completeCh <- ingestWorkerCompletion{tenantID: "backlog", maxLSN: 3}
		check("other", 6)
		check("backlog", 4, 5)
		s.completeCh <- ingestWorkerCompletion{tenantID: "backlog", maxLSN: 5}
		check("backlog", 7)
	})
}

func TestIngestSchedulerPreservesForceDuringFailedFlush(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	service := &IngestService{
		config:      IngestServiceConfig{AdaptiveFlush: true, FlushInterval: time.Hour, FlushMaxRequests: 1, FlushMaxBytes: 1024, RetryInterval: time.Hour},
		runCtx:      ctx,
		enqueueCh:   make(chan *ingestPending),
		readyCh:     make(chan ingestTenantFlush),
		forceCh:     make(chan ingestForceRequest),
		completeCh:  make(chan ingestWorkerCompletion),
		shutdownCh:  make(chan struct{}),
		schedulerOK: make(chan struct{}),
	}
	go service.schedule()
	defer func() { cancel(); <-service.schedulerOK }()
	pending := &ingestPending{acceptedLSN: 1, envelope: walIngestEnvelope{TenantID: "tenant-a", AcceptedAt: time.Now()}}
	service.enqueueCh <- pending
	select {
	case <-service.readyCh:
	case <-time.After(time.Second):
		t.Fatal("initial flush did not start")
	}
	// The unbuffered handoff fixes the ordering that recovery can encounter:
	// a barrier is accepted while the worker is still returning its failure.
	service.forceCh <- ingestForceRequest{tenantID: "tenant-a", throughLSN: 1}
	completion := ingestWorkerCompletion{tenantID: "tenant-a", retry: []*ingestPending{pending}}
	service.completeCh <- completion
	select {
	case <-service.readyCh:
	case <-time.After(time.Second):
		t.Fatal("forced flush was lost behind retry backoff")
	}
	service.completeCh <- completion
	service.forceCh <- ingestForceRequest{tenantID: "tenant-a", throughLSN: 1, pending: pending}
	for seq := uint64(2); seq <= walBurstRequests+1; seq++ {
		service.enqueueCh <- &ingestPending{acceptedLSN: seq, envelope: walIngestEnvelope{TenantID: "tenant-a", AcceptedAt: time.Now()}}
	}
	select {
	case <-service.readyCh:
		t.Fatal("a committed wait or a burst disabled retry backoff")
	case <-time.After(20 * time.Millisecond):
	}
	service.forceCh <- ingestForceRequest{tenantID: "tenant-a", throughLSN: 1}
	select {
	case <-service.readyCh:
	case <-time.After(time.Second):
		t.Fatal("subsequent force did not wake the queued retry")
	}
}

func TestIngestServicePreservesTenantFIFOWithOneWriteWorker(t *testing.T) {
	store := NewTenantStore(NewMemoryStore(), "test")
	config := testIngestServiceConfig(t)
	config.FlushInterval = time.Hour
	config.FlushMaxRequests = 2
	service, err := OpenIngestService(store, config)
	if err != nil {
		t.Fatal(err)
	}
	defer closeIngestService(t, service)

	upsert := IngestRequest{
		Source:      "agent",
		CollectorID: "collector-a",
		BatchID:     "batch-1",
		Items: []IngestItem{{
			ExternalID: "host-1",
			Entity:     &graph.Entity{ID: "host:1", Kind: "host"},
		}},
	}
	deleteRequest := IngestRequest{
		Source:      "agent",
		CollectorID: "collector-a",
		BatchID:     "batch-2",
		Items: []IngestItem{{
			ExternalID:   "host-1",
			DeleteEntity: &graph.EntityDeleteRequest{ID: "host:1", Source: "agent"},
		}},
	}
	first, err := service.Accept(context.Background(), "tenant-a", upsert)
	if err != nil {
		t.Fatal(err)
	}
	second, err := service.Accept(context.Background(), "tenant-a", deleteRequest)
	if err != nil {
		t.Fatal(err)
	}
	firstResult, err := service.Wait(context.Background(), first)
	if err != nil {
		t.Fatal(err)
	}
	secondResult, err := service.Wait(context.Background(), second)
	if err != nil {
		t.Fatal(err)
	}
	if firstResult.Version != 1 || secondResult.Version != 2 {
		t.Fatalf("versions = %d, %d; want 1, 2", firstResult.Version, secondResult.Version)
	}
	loaded, manifest, err := store.Load(context.Background(), "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	if manifest.Version != 2 {
		t.Fatalf("manifest version = %d, want 2", manifest.Version)
	}
	if _, ok := loaded.GetEntity("host:1"); ok {
		t.Fatal("upsert then delete was reordered")
	}
}

func TestIngestServiceTerminalBatchPublishesAndFinalizesInWALOrder(t *testing.T) {
	observer := &ingestWALTestObserver{}
	config := testIngestServiceConfig(t)
	config.WAL.BufferBytes = 16 * 1024
	config.WAL.Observer = observer
	config.Observer = observer
	wal, initial, err := openIngestWALRecords(config.WAL)
	if err != nil {
		t.Fatal(err)
	}
	if len(initial) != 0 {
		t.Fatalf("initial WAL records = %d, want 0", len(initial))
	}
	ctx, cancel := context.WithCancel(context.Background())
	service := &IngestService{
		store:          NewTenantStore(NewMemoryStore(), "test"),
		wal:            wal,
		config:         config,
		active:         map[string]*ingestPending{},
		activeByStatus: map[string]*ingestPending{},
		runCtx:         ctx,
		cancel:         cancel,
	}
	closed := false
	t.Cleanup(func() {
		cancel()
		if !closed {
			_ = wal.Close()
		}
	})

	items := make([]*ingestPending, 0, 2)
	for index := range 2 {
		request, err := PrepareIngestRequest(
			"tenant-a",
			ingestEntityRequest(fmt.Sprintf("batch-terminal-%d", index), fmt.Sprintf("host:terminal-%d", index)),
		)
		if err != nil {
			t.Fatalf("prepare request %d: %v", index, err)
		}
		acceptedAt := time.Now().UTC()
		envelope := walIngestEnvelope{
			RecordID:   ingestRecordID(ingestRequestIdentity("tenant-a", request)),
			TenantID:   "tenant-a",
			Request:    request,
			AcceptedAt: acceptedAt,
			State:      IngestStateAccepted,
		}
		payload, err := json.Marshal(envelope)
		if err != nil {
			t.Fatalf("marshal accepted envelope %d: %v", index, err)
		}
		appendResult, err := wal.Append(ctx, IngestWALAccepted, payload)
		if err != nil {
			t.Fatalf("append accepted envelope %d: %v", index, err)
		}
		pending := &ingestPending{
			envelope:    envelope,
			acceptedLSN: appendResult.LSN,
			estimated:   acceptedAt,
			bytes:       int64(len(payload) + ingestWALHeaderBytes + ingestWALChecksumBytes),
			state:       IngestStateAccepted,
			done:        make(chan struct{}),
		}
		identity := ingestRequestIdentity("tenant-a", request)
		service.active[identity] = pending
		service.activeByStatus[ingestStatusKey("tenant-a", request.Source, request.CollectorID, request.BatchID)] = pending
		service.pendingBytes += pending.bytes
		items = append(items, pending)
	}

	before := len(observer.syncSnapshot())
	results := []IngestResult{
		{BatchID: items[0].envelope.Request.BatchID, Version: 1, Applied: 1},
		{BatchID: items[1].envelope.Request.BatchID, Version: 2, Applied: 1},
	}
	if retryIndex, err := service.appendTerminalBatch(items, results); err != nil || retryIndex != len(items) {
		t.Fatalf("append terminal batch retryIndex=%d err=%v, want %d and nil", retryIndex, err, len(items))
	}
	for index, pending := range items {
		got, err := service.Wait(context.Background(), IngestAcceptance{
			pending:     pending,
			recordID:    pending.envelope.RecordID,
			completion:  pending.done,
			BatchID:     pending.envelope.Request.BatchID,
			Source:      pending.envelope.Request.Source,
			CollectorID: pending.envelope.Request.CollectorID,
		})
		if err != nil {
			t.Fatalf("wait terminal item %d: %v", index, err)
		}
		if got.BatchID != results[index].BatchID || got.Version != results[index].Version ||
			got.Applied != results[index].Applied || got.Failed != results[index].Failed {
			t.Fatalf("terminal result %d = %#v, want %#v", index, got, results[index])
		}
		if pending.state != IngestStateCommitted {
			t.Fatalf("terminal state %d = %q, want committed", index, pending.state)
		}
	}
	service.mu.Lock()
	active := len(service.active)
	service.mu.Unlock()
	if active != 0 {
		t.Fatalf("active terminal requests = %d, want 0", active)
	}
	syncs := observer.syncSnapshot()
	if len(syncs)-before != 1 || syncs[before].status != "ok" || syncs[before].records != 2 {
		t.Fatalf("terminal WAL sync observations = %#v, want one ok group of 2 records", syncs[before:])
	}

	if err := wal.Close(); err != nil {
		t.Fatal(err)
	}
	closed = true
	reopened, recovered, err := openIngestWALRecords(config.WAL)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if len(recovered) != 4 {
		t.Fatalf("recovered WAL records = %d, want 4 accepted/finalized records", len(recovered))
	}
	wantTypes := []IngestWALRecordType{
		IngestWALAccepted, IngestWALAccepted,
		IngestWALFinalized, IngestWALFinalized,
	}
	for index, record := range recovered {
		if record.LSN != uint64(index+1) || record.Type != wantTypes[index] {
			t.Fatalf("recovered record %d = %#v, want LSN/type %d/%d", index, record, index+1, wantTypes[index])
		}
		if index < 2 {
			continue
		}
		if strings.Contains(string(record.Payload), `"result"`) || strings.Contains(string(record.Payload), `"request"`) {
			t.Fatalf("terminal WAL record %d retained request/result payload: %s", index, record.Payload)
		}
		var envelope walIngestEnvelope
		if err := json.Unmarshal(record.Payload, &envelope); err != nil {
			t.Fatalf("decode terminal envelope %d: %v", index, err)
		}
		if envelope.State != IngestStateCommitted {
			t.Fatalf("terminal envelope %d state=%q, want %q", index, envelope.State, IngestStateCommitted)
		}
	}
	recovery := &IngestService{
		config:         config,
		active:         map[string]*ingestPending{},
		activeByStatus: map[string]*ingestPending{},
	}
	pending, err := recovery.recover(recovered)
	if err != nil {
		t.Fatalf("recover compact terminal records: %v", err)
	}
	if len(pending) != 0 {
		t.Fatalf("pending after compact terminal recovery = %d, want 0", len(pending))
	}

	legacyAccepted := items[0].envelope
	legacyAccepted.State = IngestStateAccepted
	legacyAccepted.Prepared = nil
	legacyAccepted.Result = nil
	legacyAccepted.Error = ""
	acceptedPayload, err := json.Marshal(legacyAccepted)
	if err != nil {
		t.Fatalf("marshal legacy accepted envelope: %v", err)
	}
	publishedPayload, err := pendingStatePayload(
		items[0], IngestWALPublished, IngestStatePublished, &results[0], "",
	)
	if err != nil {
		t.Fatalf("marshal legacy published state: %v", err)
	}
	legacyRecovery := &IngestService{
		config:         config,
		active:         map[string]*ingestPending{},
		activeByStatus: map[string]*ingestPending{},
	}
	legacyPending, err := legacyRecovery.recover([]IngestWALRecord{
		{LSN: 1, Type: IngestWALAccepted, Payload: acceptedPayload},
		{LSN: 2, Type: IngestWALPublished, Payload: publishedPayload},
	})
	if err != nil {
		t.Fatalf("recover legacy published terminal state: %v", err)
	}
	if len(legacyPending) != 1 || legacyPending[0].state != IngestStatePublished {
		t.Fatalf("legacy published recovery = %#v, want one published pending request", legacyPending)
	}
}

func TestIngestServiceSharesActiveIdempotencyAndRejectsDifferentPayload(t *testing.T) {
	store := NewTenantStore(NewMemoryStore(), "test")
	config := testIngestServiceConfig(t)
	config.FlushInterval = time.Hour
	service, err := OpenIngestService(store, config)
	if err != nil {
		t.Fatal(err)
	}
	defer closeIngestService(t, service)

	request := IngestRequest{
		Source:         "agent",
		CollectorID:    "collector-a",
		BatchID:        "batch-1",
		IdempotencyKey: "idem-1",
		Items: []IngestItem{{
			Entity: &graph.Entity{ID: "host:1", Kind: "host"},
		}},
	}
	first, err := service.Accept(context.Background(), "tenant-a", request)
	if err != nil {
		t.Fatal(err)
	}
	shared := request
	shared.BatchID = "batch-2"
	second, err := service.Accept(context.Background(), "tenant-a", shared)
	if err != nil {
		t.Fatal(err)
	}
	if first.acceptedLSN != second.acceptedLSN {
		t.Fatalf("shared request LSNs = %d and %d", first.acceptedLSN, second.acceptedLSN)
	}
	batchConflict := request
	batchConflict.IdempotencyKey = "idem-2"
	if _, err := service.Accept(context.Background(), "tenant-a", batchConflict); !errors.Is(err, ErrIngestIdentityConflict) {
		t.Fatalf("same batch with different idempotency err = %v, want ErrIngestIdentityConflict", err)
	}
	conflict := request
	conflict.Items = []IngestItem{{Entity: &graph.Entity{ID: "host:2", Kind: "host"}}}
	if _, err := service.Accept(context.Background(), "tenant-a", conflict); !errors.Is(err, ErrIngestIdentityConflict) {
		t.Fatalf("different payload err = %v, want ErrIngestIdentityConflict", err)
	}
}

func TestIngestServiceRecoversDurableAcceptedRequest(t *testing.T) {
	recorder := installStorageSpanRecorder(t)
	store := NewTenantStore(NewMemoryStore(), "test")
	config := testIngestServiceConfig(t)
	config.OwnerID = "writer-a"
	traceCtx, acceptedSpan := otel.Tracer("graphdb/test").Start(context.Background(), "test.accepted_request")
	acceptedSpanID := acceptedSpan.SpanContext().SpanID()
	request, err := PrepareIngestRequest("tenant-a", IngestRequest{
		Source:      "agent",
		CollectorID: "collector-a",
		BatchID:     "batch-recovered",
		Items: []IngestItem{{
			Entity: &graph.Entity{ID: "host:1", Kind: "host"},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	requestJSON, err := json.Marshal(request)
	if err != nil {
		t.Fatal(err)
	}
	digestSum := sha256Sum(requestJSON)
	identity := ingestRequestIdentity("tenant-a", request)
	envelope := walIngestEnvelope{
		RecordID:   ingestRecordID(identity),
		TenantID:   "tenant-a",
		Request:    request,
		Digest:     digestSum,
		AcceptedAt: time.Now().UTC(),
		State:      IngestStateAccepted,
		Trace:      captureWALTraceContext(traceCtx),
	}
	acceptedSpan.End()
	payload, err := json.Marshal(envelope)
	if err != nil {
		t.Fatal(err)
	}
	wal, _, err := openIngestWALRecords(config.WAL)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := wal.Append(context.Background(), IngestWALAccepted, payload); err != nil {
		t.Fatal(err)
	}
	if err := wal.Close(); err != nil {
		t.Fatal(err)
	}

	config.FlushInterval = 5 * time.Millisecond
	service, err := OpenIngestService(store, config)
	if err != nil {
		t.Fatal(err)
	}
	serviceClosed := false
	defer func() {
		if !serviceClosed {
			closeIngestService(t, service)
		}
	}()
	accepted, err := service.Accept(context.Background(), "tenant-a", request)
	if err != nil {
		t.Fatal(err)
	}
	if accepted.WriterID != config.OwnerID {
		t.Fatalf("recovered acceptance writer ID = %q, want %q", accepted.WriterID, config.OwnerID)
	}
	result, err := service.Wait(context.Background(), accepted)
	if err != nil {
		t.Fatal(err)
	}
	if result.Version != 1 || result.BatchID != "batch-recovered" {
		t.Fatalf("recovered result = %#v", result)
	}
	closeIngestService(t, service)
	serviceClosed = true
	flushSpan := requireStorageSpan(t, recorder.Ended(), "graphdb.storage.ingest.flush")
	for _, link := range flushSpan.Links() {
		if link.SpanContext.SpanID() == acceptedSpanID {
			return
		}
	}
	t.Fatalf("recovered flush does not link persisted accepted span %s", acceptedSpanID)
}

func TestIngestServiceRejectsPendingWALOwnedByAnotherWriter(t *testing.T) {
	store := NewTenantStore(NewMemoryStore(), "test")
	config := testIngestServiceConfig(t)
	config.OwnerID = "writer-a"
	request, err := PrepareIngestRequest("tenant-a", ingestEntityRequest("batch-owned-by-b", "host:1"))
	if err != nil {
		t.Fatal(err)
	}
	requestJSON, err := json.Marshal(request)
	if err != nil {
		t.Fatal(err)
	}
	envelope := walIngestEnvelope{
		RecordID:   ingestRecordID(ingestRequestIdentity("tenant-a", request)),
		WriterID:   "writer-b",
		TenantID:   "tenant-a",
		Request:    request,
		Digest:     sha256Sum(requestJSON),
		AcceptedAt: time.Now().UTC(),
		State:      IngestStateAccepted,
	}
	payload, err := json.Marshal(envelope)
	if err != nil {
		t.Fatal(err)
	}
	wal, _, err := openIngestWALRecords(config.WAL)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := wal.Append(context.Background(), IngestWALAccepted, payload); err != nil {
		_ = wal.Close()
		t.Fatal(err)
	}
	if err := wal.Close(); err != nil {
		t.Fatal(err)
	}

	if _, err := OpenIngestService(store, config); err == nil || !strings.Contains(err.Error(), "owner mismatch") {
		t.Fatalf("open with another writer's pending WAL err = %v, want owner mismatch", err)
	}
}

func TestIngestServiceClearsWALFullAfterShortCompletion(t *testing.T) {
	store := NewTenantStore(NewMemoryStore(), "test")
	config := testIngestServiceConfig(t)
	config.FlushInterval = time.Hour
	config.WAL.MaxBytes = 4096
	config.QueueMemoryBytes = config.WAL.MaxBytes / 4
	config.WAL.SegmentBytes = config.WAL.MaxBytes
	config.WAL.ControlReserveBytes = 512
	service, err := OpenIngestService(store, config)
	if err != nil {
		t.Fatal(err)
	}
	serviceClosed := false
	defer func() {
		if !serviceClosed {
			crashIngestService(t, service)
		}
	}()

	pending := make([]*ingestPending, 0)
	for index := range 128 {
		acceptance, acceptErr := service.Accept(context.Background(), "tenant-a", ingestEntityRequest(
			fmt.Sprintf("batch-full-%d", index), fmt.Sprintf("host:%d", index),
		))
		if errors.Is(acceptErr, ErrIngestWALFull) || errors.Is(acceptErr, ErrIngestQueueFull) {
			break
		}
		if acceptErr != nil {
			t.Fatalf("accept %d: %v", index, acceptErr)
		}
		pending = append(pending, acceptance.pending)
	}
	// A queue larger than WAL payload capacity is now rejected at startup.
	// Preserve the completion/readiness regression with the full signal already
	// observed by an appender, without requiring an invalid configuration.
	service.mu.Lock()
	service.walFull = true
	service.mu.Unlock()
	if len(pending) == 0 || len(pending) >= 128 || service.Readiness().Writable {
		t.Fatalf("WAL did not enter full state with a short pending queue: pending=%d readiness=%#v", len(pending), service.Readiness())
	}

	for index, item := range pending {
		// Completion must have a durable terminal record before history can
		// be folded; an in-memory notification alone cannot release WAL data.
		if _, err := service.appendTerminalBatch([]*ingestPending{item}, []IngestResult{{
			BatchID: item.envelope.Request.BatchID,
			Version: int64(index + 1),
			Applied: 1,
		}}); err != nil {
			t.Fatal(err)
		}
	}
	if readiness := service.Readiness(); !readiness.Writable {
		t.Fatalf("readiness after %d completions = %#v, want writable after WAL prune", len(pending), readiness)
	}

	acceptance, err := service.Accept(context.Background(), "tenant-a", ingestEntityRequest("batch-after-prune", "host:after-prune"))
	if err != nil {
		t.Fatalf("accept after short completion = %v, want WAL capacity reclaimed", err)
	}
	if _, err := service.appendTerminalBatch([]*ingestPending{acceptance.pending}, []IngestResult{{
		BatchID: acceptance.BatchID,
		Version: int64(len(pending) + 1),
		Applied: 1,
	}}); err != nil {
		t.Fatal(err)
	}
	crashIngestService(t, service)
	serviceClosed = true
}

func TestIngestServiceExactDuplicateDoesNotAdvanceVersion(t *testing.T) {
	store := NewTenantStore(NewMemoryStore(), "test")
	config := testIngestServiceConfig(t)
	config.FlushMaxRequests = 1
	service, err := OpenIngestService(store, config)
	if err != nil {
		t.Fatal(err)
	}
	defer closeIngestService(t, service)
	request := IngestRequest{
		Source:      "agent",
		CollectorID: "collector-a",
		BatchID:     "batch-1",
		Items: []IngestItem{{
			Entity: &graph.Entity{ID: "host:1", Kind: "host", Fields: graph.Fields{"name": "app"}},
		}},
	}
	first, err := service.Accept(context.Background(), "tenant-a", request)
	if err != nil {
		t.Fatal(err)
	}
	firstResult, err := service.Wait(context.Background(), first)
	if err != nil {
		t.Fatal(err)
	}
	request.BatchID = "batch-2"
	second, err := service.Accept(context.Background(), "tenant-a", request)
	if err != nil {
		t.Fatal(err)
	}
	secondResult, err := service.Wait(context.Background(), second)
	if err != nil {
		t.Fatal(err)
	}
	if firstResult.Version != 1 || secondResult.Version != 1 || !secondResult.Skipped || secondResult.SkipReason != IngestSkipReasonLogicalNoop {
		t.Fatalf("results = first %#v, second %#v", firstResult, secondResult)
	}
}

func TestIngestServiceExactReplayAfterIdentityAttemptFailureStatusCommitted(t *testing.T) {
	tests := []struct {
		name      string
		object    ObjectStore
		canDelete bool
	}{
		{name: "conditional_delete_unsupported", object: conditionalDeleteUnsupportedStore{ObjectStore: NewMemoryStore()}},
		{name: "conditional_delete_supported", object: NewMemoryStore(), canDelete: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			store := NewTenantStore(test.object, "test")
			config := testIngestServiceConfig(t)
			config.FlushInterval = time.Hour
			config.FlushMaxRequests = 8
			service, err := OpenIngestService(store, config)
			if err != nil {
				t.Fatal(err)
			}
			defer closeIngestService(t, service)

			flushTenant := func() {
				t.Helper()
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				if err := service.FlushTenant(ctx, "tenant-a"); err != nil {
					t.Fatalf("flush tenant: %v", err)
				}
			}

			payloadA := ingestEntityRequest("batch-attempt-marker", "host:a")
			first, err := service.Accept(context.Background(), "tenant-a", payloadA)
			if err != nil {
				t.Fatalf("accept payload A: %v", err)
			}
			flushTenant()
			firstResult, err := service.Wait(context.Background(), first)
			if err != nil {
				t.Fatalf("wait payload A: %v", err)
			}
			if firstResult.Version != 1 || firstResult.Applied != 1 || firstResult.Failed != 0 {
				t.Fatalf("payload A result = %#v, want committed version 1", firstResult)
			}

			payloadB := payloadA
			payloadB.Items = []IngestItem{{
				ExternalID: "host:b",
				Entity:     &graph.Entity{ID: "host:b", Kind: "host"},
			}}
			conflict, err := service.Accept(context.Background(), "tenant-a", payloadB)
			if err != nil {
				t.Fatalf("accept payload B: %v", err)
			}
			flushTenant()
			conflictResult, err := service.Wait(context.Background(), conflict)
			if err != nil {
				t.Fatalf("wait payload B: %v", err)
			}
			if conflictResult.Applied != 0 || conflictResult.Failed != 1 {
				t.Fatalf("payload B result = %#v, want one failed identity attempt", conflictResult)
			}

			replay, err := service.Accept(context.Background(), "tenant-a", payloadA)
			if err != nil {
				t.Fatalf("accept exact replay A: %v", err)
			}
			flushTenant()
			replayResult, err := service.Wait(context.Background(), replay)
			if err != nil {
				t.Fatalf("wait exact replay A: %v", err)
			}
			if replayResult.Version != 1 || replayResult.Applied != 1 || replayResult.Failed != 0 ||
				!replayResult.Skipped || replayResult.SkipReason != IngestSkipReasonIdempotentReplay {
				t.Fatalf("exact replay A result = %#v, want successful idempotent replay", replayResult)
			}

			status, err := service.Status(
				context.Background(), "tenant-a", payloadA.Source, payloadA.CollectorID, payloadA.BatchID,
			)
			if err != nil {
				t.Fatalf("status after exact replay A: %v", err)
			}
			if status.State != IngestStateCommitted || status.Result == nil ||
				status.Result.Version != 1 || status.Result.Applied != 1 || status.Result.Failed != 0 {
				t.Fatalf("status after exact replay A = %#v, want committed replay result", status)
			}
			if _, err := store.GetIngestAttemptFailure(
				context.Background(), config.OwnerID, "tenant-a", payloadA.Source, payloadA.CollectorID, payloadA.BatchID,
			); !errors.Is(err, ErrNotFound) {
				t.Fatalf("attempt failure marker after exact replay = %v, want ErrNotFound", err)
			}
			// A delayed failure, even with the same acceptance time and a later
			// completion, cannot restore a resolved failure. Older binaries read
			// this key directly and reject any successful result stored there.
			if err := store.PersistIngestAttemptFailure(
				t.Context(), config.OwnerID, "tenant-a", payloadB, conflictResult, replay.AcceptedAt, time.Now().UTC(),
			); err != nil {
				t.Fatal(err)
			}
			key := store.ingestAttemptFailureKey("tenant-a", config.OwnerID, payloadA.Source, payloadA.CollectorID, payloadA.BatchID)
			legacy, _, err := store.loadIngestRecordWithMeta(t.Context(), key)
			if test.canDelete {
				if !errors.Is(err, ErrNotFound) {
					t.Fatalf("legacy failure key after resolution: %+v, %v", legacy, err)
				}
			} else if err != nil || legacy.Result.Failed != 1 || legacy.Result.Applied != 0 || !legacy.StartedAt.Equal(conflict.AcceptedAt) {
				t.Fatalf("legacy failure changed without conditional deletion: %+v, %v", legacy, err)
			}
		})
	}
}

type interleavedAttemptStore struct {
	ObjectStore
	key       string
	afterRead func()
}

func (s *interleavedAttemptStore) GetWithMeta(ctx context.Context, key string) ([]byte, ObjectMeta, error) {
	data, meta, err := s.ObjectStore.GetWithMeta(ctx, key)
	if key == s.key && s.afterRead != nil {
		afterRead := s.afterRead
		s.afterRead = nil
		afterRead()
	}
	return data, meta, err
}

func TestIngestAttemptResolutionPreservesConcurrentFailure(t *testing.T) {
	ctx := t.Context()
	objects := &interleavedAttemptStore{ObjectStore: conditionalDeleteUnsupportedStore{ObjectStore: NewMemoryStore()}}
	store := NewTenantStore(objects, "test")
	defer store.StopBackground()
	const tenant, owner = "tenant-a", "writer"
	req := ingestEntityRequest("batch-a", "host:a")
	failure := failedIngestResult(req, ErrIngestIdentityConflict)
	replay := IngestResult{BatchID: req.BatchID, Applied: 1, Version: 1, Skipped: true, SkipReason: IngestSkipReasonIdempotentReplay}
	accepted := time.Now().UTC()
	newer := accepted.Add(time.Second)
	// A legacy failure with no acceptance time is ordered by its completion.
	if err := store.PersistIngestAttemptFailure(ctx, owner, tenant, req, failure, time.Time{}, accepted.Add(-time.Second)); err != nil {
		t.Fatal(err)
	}
	objects.key = store.ingestAttemptFailureKey(tenant, owner, req.Source, req.CollectorID, req.BatchID)
	objects.afterRead = func() {
		// Another flush publishes a failure after takeover read the old one.
		if err := store.PersistIngestAttemptFailure(ctx, owner, tenant, req, failure, newer, newer); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.ResolveIngestAttemptFailure(ctx, owner, tenant, req, replay, accepted, newer.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	got, err := store.GetIngestAttemptFailure(ctx, owner, tenant, req.Source, req.CollectorID, req.BatchID)
	if err != nil || !got.StartedAt.Equal(newer) {
		t.Fatalf("concurrent failure lost: %+v, %v", got, err)
	}
}

func TestIngestServiceRetriesAllPendingAfterAttemptFailure(t *testing.T) {
	tests := []struct {
		name    string
		resolve bool
	}{
		{name: "persist"},
		{name: "resolve", resolve: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			objects := &failIngestRecordOnceStore{ObjectStore: NewMemoryStore()}
			store := NewTenantStore(objects, "test")
			config := testIngestServiceConfig(t)
			config.FlushInterval = time.Hour
			config.FlushMaxRequests = 8
			config.RetryInterval = time.Millisecond
			service, err := OpenIngestService(store, config)
			if err != nil {
				t.Fatal(err)
			}
			closed := false
			defer func() {
				if !closed {
					closeIngestService(t, service)
				}
			}()

			flushAndWait := func(acceptances ...IngestAcceptance) []IngestResult {
				t.Helper()
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				if err := service.FlushTenant(ctx, "tenant-a"); err != nil {
					t.Fatalf("flush tenant: %v", err)
				}
				results := make([]IngestResult, len(acceptances))
				for index, acceptance := range acceptances {
					result, err := service.Wait(ctx, acceptance)
					if err != nil {
						t.Fatalf("wait acceptance %d: %v", index, err)
					}
					results[index] = result
				}
				return results
			}

			seed := ingestEntityRequest("batch-attempt-seed-"+test.name, "host:seed")
			seedAccepted, err := service.Accept(context.Background(), "tenant-a", seed)
			if err != nil {
				t.Fatalf("accept seed: %v", err)
			}
			seedResults := flushAndWait(seedAccepted)
			if seedResults[0].Version != 1 || seedResults[0].Applied != 1 || seedResults[0].Failed != 0 {
				t.Fatalf("seed result = %#v, want committed version 1", seedResults[0])
			}

			conflict := seed
			conflict.Items = []IngestItem{{
				ExternalID: "host:conflict",
				Entity:     &graph.Entity{ID: "host:conflict", Kind: "host"},
			}}
			prefix := ingestEntityRequest("batch-attempt-prefix-"+test.name, "host:prefix")
			var tail IngestRequest
			if test.resolve {
				attemptAccepted, err := service.Accept(context.Background(), "tenant-a", conflict)
				if err != nil {
					t.Fatalf("accept attempt failure seed: %v", err)
				}
				attemptResults := flushAndWait(attemptAccepted)
				if attemptResults[0].Applied != 0 || attemptResults[0].Failed != 1 || len(attemptResults[0].Failures) != 1 {
					t.Fatalf("attempt failure result = %#v, want one durable failure", attemptResults[0])
				}
				if _, err := store.GetIngestAttemptFailure(
					context.Background(), config.OwnerID, "tenant-a", conflict.Source, conflict.CollectorID, conflict.BatchID,
				); err != nil {
					t.Fatalf("load attempt failure marker: %v", err)
				}
				tail = seed
			} else {
				tail = conflict
			}
			objects.mu.Lock()
			objects.failKey = store.ingestAttemptFailureKey(
				"tenant-a", config.OwnerID, tail.Source, tail.CollectorID, tail.BatchID,
			)
			if test.resolve {
				objects.failKey = store.ingestAttemptResolutionKey(
					"tenant-a", config.OwnerID, tail.Source, tail.CollectorID, tail.BatchID,
				)
			}
			objects.mu.Unlock()

			prefixAccepted, err := service.Accept(context.Background(), "tenant-a", prefix)
			if err != nil {
				t.Fatalf("accept prefix: %v", err)
			}
			tailAccepted, err := service.Accept(context.Background(), "tenant-a", tail)
			if err != nil {
				t.Fatalf("accept trailing request: %v", err)
			}
			results := flushAndWait(prefixAccepted, tailAccepted)

			objects.mu.Lock()
			persistFailed := objects.failed
			objects.mu.Unlock()
			if !persistFailed {
				t.Fatal("attempt write failure was not injected")
			}

			if results[0].Version != 2 || results[0].Applied != 1 || results[0].Failed != 0 {
				t.Fatalf("prefix result = %#v, want committed version 2 after retry", results[0])
			}
			if test.resolve {
				if results[1].Version != 1 || results[1].Applied != 1 || results[1].Failed != 0 ||
					!results[1].Skipped || results[1].SkipReason != IngestSkipReasonIdempotentReplay {
					t.Fatalf("replay result = %#v, want successful idempotent replay", results[1])
				}
			} else if results[1].Applied != 0 || results[1].Failed != 1 || len(results[1].Failures) != 1 {
				t.Fatalf("failed result = %#v, want one terminal failure", results[1])
			}

			loaded, manifest, err := store.Load(context.Background(), "tenant-a")
			if err != nil {
				t.Fatalf("load graph after retry: %v", err)
			}
			if manifest.Version != 2 {
				t.Fatalf("manifest version after retry = %d, want 2", manifest.Version)
			}
			if _, ok := loaded.GetEntity("host:prefix"); !ok {
				t.Fatal("prefix request was lost while retrying trailing request")
			}
			if _, ok := loaded.GetEntity("host:conflict"); ok {
				t.Fatal("conflicting request changed the graph")
			}

			prefixStatus, err := service.Status(
				context.Background(), "tenant-a", prefix.Source, prefix.CollectorID, prefix.BatchID,
			)
			if err != nil {
				t.Fatalf("prefix status: %v", err)
			}
			if prefixStatus.State != IngestStateCommitted || prefixStatus.Result == nil ||
				prefixStatus.Result.Version != 2 || prefixStatus.Result.Applied != 1 {
				t.Fatalf("prefix status = %#v, want committed version 2", prefixStatus)
			}
			tailStatus, err := service.Status(
				context.Background(), "tenant-a", tail.Source, tail.CollectorID, tail.BatchID,
			)
			if err != nil {
				t.Fatalf("tail status: %v", err)
			}
			if test.resolve {
				if tailStatus.State != IngestStateCommitted || tailStatus.Result == nil ||
					tailStatus.Result.Version != 1 || tailStatus.Result.Applied != 1 {
					t.Fatalf("replay status = %#v, want committed version 1", tailStatus)
				}
				if _, err := store.GetIngestAttemptFailure(
					context.Background(), config.OwnerID, "tenant-a", tail.Source, tail.CollectorID, tail.BatchID,
				); !errors.Is(err, ErrNotFound) {
					t.Fatalf("resolved attempt failure marker = %v, want ErrNotFound", err)
				}
			} else if tailStatus.State != IngestStateFailed || tailStatus.Result == nil ||
				tailStatus.Result.Applied != 0 || tailStatus.Result.Failed != 1 {
				t.Fatalf("failed status = %#v, want terminal failure", tailStatus)
			}

			crashIngestService(t, service)
			closed = true
			recoveredWAL, recoveredRecords, err := openIngestWALRecords(config.WAL)
			if err != nil {
				t.Fatalf("open WAL before recovery: %v", err)
			}
			if err := recoveredWAL.Close(); err != nil {
				t.Fatalf("close WAL before recovery: %v", err)
			}
			acceptedRecords, terminalRecords := 0, 0
			for _, record := range recoveredRecords {
				switch record.Type {
				case IngestWALAccepted:
					acceptedRecords++
				case IngestWALFinalized, IngestWALFailed:
					terminalRecords++
				}
			}
			if acceptedRecords < 3 || terminalRecords < 3 {
				t.Fatalf("WAL before recovery has %d accepted and %d terminal records, want at least 3 each: %#v", acceptedRecords, terminalRecords, recoveredRecords)
			}

			recovered, err := OpenIngestService(store, config)
			if err != nil {
				t.Fatalf("reopen ingest service: %v", err)
			}
			recoveredClosed := false
			defer func() {
				if !recoveredClosed {
					closeIngestService(t, recovered)
				}
			}()
			for _, request := range []IngestRequest{prefix, tail} {
				status, err := recovered.Status(
					context.Background(), "tenant-a", request.Source, request.CollectorID, request.BatchID,
				)
				if err != nil {
					t.Fatalf("recovered status for %s: %v", request.BatchID, err)
				}
				if status.Result == nil {
					t.Fatalf("recovered status for %s has no result: %#v", request.BatchID, status)
				}
			}
			if err := recovered.Close(context.Background()); err != nil {
				t.Fatalf("close recovered service: %v", err)
			}
			recoveredClosed = true
			prunedWAL, prunedRecords, err := openIngestWALRecords(config.WAL)
			if err != nil {
				t.Fatalf("open WAL after recovery prune: %v", err)
			}
			if err := prunedWAL.Close(); err != nil {
				t.Fatalf("close WAL after recovery prune: %v", err)
			}
			if len(prunedRecords) != 0 {
				t.Fatalf("WAL records after recovery prune = %d, want 0", len(prunedRecords))
			}
		})
	}
}

func TestIngestServiceTerminalizesDurableIdentityConflictWithoutBlockingTenant(t *testing.T) {
	tests := []struct {
		name          string
		request       func() IngestRequest
		conflict      func(IngestRequest) IngestRequest
		statusBatchID func(IngestRequest) string
	}{
		{
			name: "batch",
			request: func() IngestRequest {
				return ingestEntityRequest("batch-durable-conflict", "host:first")
			},
			conflict: func(request IngestRequest) IngestRequest {
				request.Items = []IngestItem{{
					ExternalID: "host:conflict",
					Entity:     &graph.Entity{ID: "host:conflict", Kind: "host"},
				}}
				return request
			},
			statusBatchID: func(request IngestRequest) string { return request.BatchID },
		},
		{
			name: "idempotency",
			request: func() IngestRequest {
				request := ingestEntityRequest("batch-durable-idempotency", "host:first")
				request.IdempotencyKey = "idem-durable-conflict"
				return request
			},
			conflict: func(request IngestRequest) IngestRequest {
				request.BatchID = "batch-durable-idempotency-replay"
				request.Items = []IngestItem{{
					ExternalID: "host:conflict",
					Entity:     &graph.Entity{ID: "host:conflict", Kind: "host"},
				}}
				return request
			},
			statusBatchID: func(request IngestRequest) string { return request.BatchID },
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			store := NewTenantStore(NewMemoryStore(), "test")
			config := testIngestServiceConfig(t)
			config.FlushInterval = time.Hour
			config.FlushMaxRequests = 8
			service, err := OpenIngestService(store, config)
			if err != nil {
				t.Fatal(err)
			}
			defer closeIngestService(t, service)

			flushTenant := func() {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				if err := service.FlushTenant(ctx, "tenant-a"); err != nil {
					t.Fatalf("flush tenant: %v", err)
				}
			}

			request := test.request()
			first, err := service.Accept(context.Background(), "tenant-a", request)
			if err != nil {
				t.Fatal(err)
			}
			flushTenant()
			firstResult, err := service.Wait(context.Background(), first)
			if err != nil {
				t.Fatalf("wait first request: %v", err)
			}
			if firstResult.Version != 1 || firstResult.Applied != 1 || firstResult.Failed != 0 {
				t.Fatalf("first result = %#v, want one applied mutation at version 1", firstResult)
			}

			conflictRequest := test.conflict(request)
			conflict, err := service.Accept(context.Background(), "tenant-a", conflictRequest)
			if err != nil {
				t.Fatalf("accept durable identity conflict: %v", err)
			}
			if conflict.State != IngestStateAccepted {
				t.Fatalf("conflict acceptance state = %q, want accepted WAL state", conflict.State)
			}
			next, err := service.Accept(
				context.Background(),
				"tenant-a",
				ingestEntityRequest("batch-after-durable-conflict", "host:next"),
			)
			if err != nil {
				t.Fatalf("accept request after durable identity conflict: %v", err)
			}
			// Keep the conflict and the valid request in one tenant flush. A
			// request-local identity failure must not poison its FIFO neighbors.
			flushTenant()
			conflictResult, err := service.Wait(context.Background(), conflict)
			if err != nil {
				t.Fatalf("wait durable identity conflict: %v", err)
			}
			if conflictResult.Applied != 0 || conflictResult.Failed != 1 ||
				conflictResult.ErrorCode != IngestErrorIdempotencyConflict || len(conflictResult.Failures) != 1 {
				t.Fatalf("conflict result = %#v, want one failed item and no applied items", conflictResult)
			}
			status, err := service.Status(
				context.Background(),
				"tenant-a",
				conflictRequest.Source,
				conflictRequest.CollectorID,
				test.statusBatchID(conflictRequest),
			)
			if err != nil {
				t.Fatalf("status after durable identity conflict: %v", err)
			}
			if status.State != IngestStateFailed || status.Result == nil || status.Result.Failed != 1 ||
				status.Result.ErrorCode != IngestErrorIdempotencyConflict {
				t.Fatalf("status after durable identity conflict = %#v, want failed terminal state", status)
			}
			nextResult, err := service.Wait(context.Background(), next)
			if err != nil {
				t.Fatalf("wait request after durable identity conflict: %v", err)
			}
			if nextResult.Version != 2 || nextResult.Applied != 1 || nextResult.Failed != 0 {
				t.Fatalf("next result = %#v, want version 2 with one applied mutation", nextResult)
			}
			loaded, _, err := store.Load(context.Background(), "tenant-a")
			if err != nil {
				t.Fatalf("load graph after durable identity conflict: %v", err)
			}
			if _, ok := loaded.GetEntity("host:next"); !ok {
				t.Fatal("valid request after durable identity conflict was not committed")
			}
		})
	}
}

func TestIngestServiceTerminalizesNonFullSyncEmptyItemsIdentityConflict(t *testing.T) {
	store := NewTenantStore(NewMemoryStore(), "test")
	config := testIngestServiceConfig(t)
	config.FlushInterval = time.Hour
	config.FlushMaxRequests = 8
	service, err := OpenIngestService(store, config)
	if err != nil {
		t.Fatal(err)
	}
	defer closeIngestService(t, service)

	flushTenant := func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := service.FlushTenant(ctx, "tenant-a"); err != nil {
			t.Fatalf("flush tenant: %v", err)
		}
	}

	request := ingestEntityRequest("batch-empty-items-conflict", "host:first")
	request.FullSync = false
	first, err := service.Accept(context.Background(), "tenant-a", request)
	if err != nil {
		t.Fatal(err)
	}
	flushTenant()
	firstResult, err := service.Wait(context.Background(), first)
	if err != nil {
		t.Fatalf("wait first request: %v", err)
	}
	if firstResult.Version != 1 || firstResult.Applied != 1 || firstResult.Failed != 0 {
		t.Fatalf("first result = %#v, want one applied mutation at version 1", firstResult)
	}

	conflictRequest := request
	conflictRequest.Items = []IngestItem{}
	conflictRequest.FullSync = false
	conflict, err := service.Accept(context.Background(), "tenant-a", conflictRequest)
	if err != nil {
		t.Fatalf("accept empty-items identity conflict: %v", err)
	}
	flushTenant()
	conflictResult, err := service.Wait(context.Background(), conflict)
	if err != nil {
		t.Fatalf("wait empty-items identity conflict: %v", err)
	}
	if conflictResult.Applied != 0 || conflictResult.Failed < 1 {
		t.Fatalf("conflict result = %#v, want no applied items and at least one failure", conflictResult)
	}

	status, err := service.Status(
		context.Background(),
		"tenant-a",
		conflictRequest.Source,
		conflictRequest.CollectorID,
		conflictRequest.BatchID,
	)
	if err != nil {
		t.Fatalf("status after empty-items identity conflict: %v", err)
	}
	if status.State != IngestStateFailed || status.Result == nil || status.Result.Failed < 1 {
		t.Fatalf("status after empty-items identity conflict = %#v, want failed terminal state", status)
	}
}

func TestIngestServicePersistsIdentityConflictStatusAcrossRestart(t *testing.T) {
	tests := []struct {
		name     string
		request  func() IngestRequest
		conflict func(IngestRequest) IngestRequest
	}{
		{
			name: "batch",
			request: func() IngestRequest {
				return ingestEntityRequest("batch-restart-conflict", "host:first")
			},
			conflict: func(request IngestRequest) IngestRequest {
				request.Items = []IngestItem{{
					ExternalID: "host:conflict",
					Entity:     &graph.Entity{ID: "host:conflict", Kind: "host"},
				}}
				return request
			},
		},
		{
			name: "idempotency",
			request: func() IngestRequest {
				request := ingestEntityRequest("batch-restart-idempotency", "host:first")
				request.IdempotencyKey = "idem-restart-conflict"
				return request
			},
			conflict: func(request IngestRequest) IngestRequest {
				request.BatchID = "batch-restart-idempotency-replay"
				request.Items = []IngestItem{{
					ExternalID: "host:conflict",
					Entity:     &graph.Entity{ID: "host:conflict", Kind: "host"},
				}}
				return request
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			store := NewTenantStore(NewMemoryStore(), "test")
			config := testIngestServiceConfig(t)
			config.FlushInterval = time.Hour
			config.FlushMaxRequests = 8
			service, err := OpenIngestService(store, config)
			if err != nil {
				t.Fatal(err)
			}
			closed := false
			defer func() {
				if !closed {
					closeIngestService(t, service)
				}
			}()

			flushTenant := func() {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				if err := service.FlushTenant(ctx, "tenant-a"); err != nil {
					t.Fatalf("flush tenant: %v", err)
				}
			}

			request := test.request()
			first, err := service.Accept(context.Background(), "tenant-a", request)
			if err != nil {
				t.Fatal(err)
			}
			flushTenant()
			firstResult, err := service.Wait(context.Background(), first)
			if err != nil {
				t.Fatalf("wait first request: %v", err)
			}
			if firstResult.Version != 1 || firstResult.Applied != 1 || firstResult.Failed != 0 {
				t.Fatalf("first result = %#v, want one applied mutation at version 1", firstResult)
			}

			conflictRequest := test.conflict(request)
			conflict, err := service.Accept(context.Background(), "tenant-a", conflictRequest)
			if err != nil {
				t.Fatalf("accept identity conflict: %v", err)
			}
			flushTenant()
			conflictResult, err := service.Wait(context.Background(), conflict)
			if err != nil {
				t.Fatalf("wait identity conflict: %v", err)
			}
			if conflictResult.Applied != 0 || conflictResult.Failed < 1 {
				t.Fatalf("conflict result = %#v, want no applied items and at least one failure", conflictResult)
			}

			status, err := service.Status(
				context.Background(),
				"tenant-a",
				conflictRequest.Source,
				conflictRequest.CollectorID,
				conflictRequest.BatchID,
			)
			if err != nil {
				t.Fatalf("status before restart: %v", err)
			}
			if status.State != IngestStateFailed || status.Result == nil || status.Result.Failed < 1 {
				t.Fatalf("status before restart = %#v, want failed terminal state", status)
			}

			closeIngestService(t, service)
			closed = true
			reopened, err := OpenIngestService(store, config)
			if err != nil {
				t.Fatal(err)
			}
			defer closeIngestService(t, reopened)
			status, err = reopened.Status(
				context.Background(),
				"tenant-a",
				conflictRequest.Source,
				conflictRequest.CollectorID,
				conflictRequest.BatchID,
			)
			if err != nil {
				t.Fatalf("status after restart: %v", err)
			}
			if status.State != IngestStateFailed || status.Result == nil ||
				status.Result.Failed < 1 || status.Result.Applied != 0 {
				t.Fatalf("status after restart = %#v, want persisted failed terminal state", status)
			}
		})
	}
}

func TestIngestServiceFailsClosedWhenFlushRequiresRepair(t *testing.T) {
	store := &repairRequiredIngestStore{
		TenantStore: NewTenantStore(NewMemoryStore(), "test"),
		called:      make(chan struct{}),
	}
	config := testIngestServiceConfig(t)
	config.FlushInterval = time.Hour
	config.FlushMaxRequests = 1
	service, err := OpenIngestService(store, config)
	if err != nil {
		t.Fatal(err)
	}
	defer closeIngestService(t, service)

	accepted, err := service.Accept(
		context.Background(),
		"tenant-a",
		ingestEntityRequest("batch-repair", "host:repair"),
	)
	if err != nil {
		t.Fatalf("accept repair-triggering request: %v", err)
	}
	select {
	case <-store.called:
	case <-time.After(time.Second):
		t.Fatal("repair-triggering flush was not called")
	}
	select {
	case <-service.runCtx.Done():
	case <-time.After(time.Second):
		t.Fatal("ingest service did not fail closed after repair-required error")
	}
	waitCtx, stopWait := context.WithTimeout(context.Background(), time.Second)
	_, waitErr := service.Wait(waitCtx, accepted)
	stopWait()
	if !errors.Is(waitErr, ErrIngestRepairRequired) {
		t.Errorf("wait after repair-required error = %v, want ErrIngestRepairRequired", waitErr)
	}

	readiness := service.Readiness()
	if readiness.Ready || readiness.Writable || !strings.Contains(readiness.LastError, ErrIngestRepairRequired.Error()) {
		t.Fatalf("readiness after repair-required error = %#v, want failed closed", readiness)
	}
	if _, err := service.Accept(
		context.Background(),
		"tenant-a",
		ingestEntityRequest("batch-after-repair", "host:after-repair"),
	); !errors.Is(err, ErrIngestRepairRequired) {
		t.Fatalf("post-repair acceptance err = %v, want ErrIngestRepairRequired", err)
	}
}

func TestIngestServiceDirectCommitBarrierFlushesAcceptedTenantQueue(t *testing.T) {
	store := NewTenantStore(NewMemoryStore(), "test")
	config := testIngestServiceConfig(t)
	config.FlushInterval = time.Hour
	service, err := OpenIngestService(store, config)
	if err != nil {
		t.Fatal(err)
	}
	defer closeIngestService(t, service)
	accepted, err := service.Accept(context.Background(), "tenant-a", ingestEntityRequest("batch-1", "host:ingest"))
	if err != nil {
		t.Fatal(err)
	}
	commit, err := store.CommitWithReport(context.Background(), "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:direct", Kind: "host"}},
	}, CommitOptions{})
	if err != nil {
		t.Fatal(err)
	}
	ingestResult, err := service.Wait(context.Background(), accepted)
	if err != nil {
		t.Fatal(err)
	}
	if ingestResult.Version != 1 || commit.Version != 2 {
		t.Fatalf("ingest/direct versions = %d/%d, want 1/2", ingestResult.Version, commit.Version)
	}
}

func TestIngestSchedulerCancellationUnblocksFullDispatchQueue(t *testing.T) {
	runCtx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	service := &IngestService{
		config: IngestServiceConfig{
			FlushInterval: time.Hour,
		},
		enqueueCh:   make(chan *ingestPending, 2),
		forceCh:     make(chan ingestForceRequest),
		completeCh:  make(chan ingestWorkerCompletion),
		shutdownCh:  make(chan struct{}),
		schedulerOK: make(chan struct{}),
		readyCh:     make(chan ingestTenantFlush, 1),
		runCtx:      runCtx,
		cancel:      cancel,
	}
	go service.schedule()

	service.enqueueCh <- &ingestPending{
		envelope: walIngestEnvelope{
			TenantID:   "tenant-a",
			AcceptedAt: time.Now().UTC(),
			Request:    IngestRequest{FullSync: true},
		},
	}
	deadline := time.Now().Add(time.Second)
	for len(service.readyCh) != 1 {
		if time.Now().After(deadline) {
			t.Fatal("first tenant was not dispatched")
		}
		time.Sleep(time.Millisecond)
	}

	service.enqueueCh <- &ingestPending{
		envelope: walIngestEnvelope{
			TenantID:   "tenant-b",
			AcceptedAt: time.Now().UTC(),
			Request:    IngestRequest{FullSync: true},
		},
	}
	deadline = time.Now().Add(time.Second)
	for len(service.enqueueCh) != 0 {
		if time.Now().After(deadline) {
			t.Fatal("second tenant was not accepted by the scheduler")
		}
		time.Sleep(time.Millisecond)
	}

	cancel()
	select {
	case <-service.schedulerOK:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("scheduler did not stop after cancellation with a full dispatch queue")
	}
}

func TestIngestDurableRetriesMetadataFailureWithoutDuplicateVersion(t *testing.T) {
	objects := &failIngestRecordOnceStore{ObjectStore: NewMemoryStore()}
	store := NewTenantStore(objects, "test")
	request := IngestRequest{
		Source:      "agent",
		CollectorID: "collector-a",
		BatchID:     "batch-1",
		Items: []IngestItem{{
			Entity: &graph.Entity{ID: "host:1", Kind: "host"},
		}},
	}
	objects.failKey = store.ingestBatchKey("tenant-a", request.Source, request.CollectorID, request.BatchID)
	first, err := store.IngestDurable(context.Background(), "tenant-a", request)
	if err == nil || first.Version != 1 {
		t.Fatalf("first result/err = %#v / %v, want published version and metadata error", first, err)
	}
	second, err := store.IngestDurable(context.Background(), "tenant-a", request)
	if err != nil {
		t.Fatal(err)
	}
	if second.Version != 1 || !second.Skipped {
		t.Fatalf("retry result = %#v, want replay of version 1", second)
	}
	manifest, err := store.CurrentManifest(context.Background(), "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	if manifest.Version != 1 {
		t.Fatalf("manifest version = %d, want 1", manifest.Version)
	}
}

func TestIngestServiceRepairsPartialReceiptBeforeFinalizing(t *testing.T) {
	for _, missing := range []string{"batch", "idempotency", "s3-batch", "s3-idempotency"} {
		t.Run(missing, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			const tenant = "tenant-a"
			objects := &failIngestRecordOnceStore{ObjectStore: NewMemoryStore()}
			var store *TenantStore
			if strings.HasPrefix(missing, "s3-") {
				store = newS3IngestTestWriter(t, objects)
			} else {
				store = NewTenantStore(objects, "test")
			}
			request := ingestEntityRequest("batch-1", "host:1")
			request.IdempotencyKey = "idem-1"
			if strings.HasSuffix(missing, "batch") {
				objects.failKey = store.ingestBatchKey(tenant, request.Source, request.CollectorID, request.BatchID)
			} else {
				objects.failKey = store.ingestIdempotencyKey(tenant, request.Source, request.CollectorID, request.IdempotencyKey)
			}
			service, err := OpenIngestService(store, testIngestServiceConfig(t))
			if err != nil {
				t.Fatal(err)
			}
			defer closeIngestService(t, service)
			submit := func(req IngestRequest) IngestResult {
				t.Helper()
				accepted, err := service.Accept(ctx, tenant, req)
				if err != nil {
					t.Fatal(err)
				}
				result, err := service.WaitCommitted(ctx, accepted)
				if err != nil {
					t.Fatal(err)
				}
				return result
			}
			if result := submit(request); result.Version != 1 || result.Applied != 1 {
				t.Fatalf("original batch = %+v", result)
			}
			status, err := service.Status(ctx, tenant, request.Source, request.CollectorID, request.BatchID)
			if err != nil || status.State != IngestStateCommitted || status.Result == nil || status.Result.Version != 1 {
				t.Fatalf("batch status after WAL retry = %+v, err = %v", status, err)
			}
			conflict := ingestEntityRequest("batch-2", "host:2")
			conflict.IdempotencyKey = request.IdempotencyKey
			if result := submit(conflict); result.ErrorCode != IngestErrorIdempotencyConflict || result.Applied != 0 {
				t.Fatalf("reused idempotency key with changed payload = %+v", result)
			}
			if version, err := store.CurrentVersion(ctx, tenant); err != nil || version != 1 {
				t.Fatalf("graph version after conflict = %d, err = %v", version, err)
			}
		})
	}
}

func TestIngestServiceRecoversPreparedCASCohortWithoutDuplicateVersion(t *testing.T) {
	objects := &failIngestRecordOnceStore{ObjectStore: NewMemoryStore()}
	store := NewTenantStore(objects, "test")
	config := testIngestServiceConfig(t)
	config.FlushInterval = time.Hour
	config.RetryInterval = time.Hour
	service, err := OpenIngestService(store, config)
	if err != nil {
		t.Fatal(err)
	}
	first := ingestEntityRequest("batch-1", "host:1")
	second := ingestEntityRequest("batch-2", "host:2")
	expected := int64(0)
	first.ExpectedVersion = &expected
	second.ExpectedVersion = &expected
	objects.failKey = store.ingestBatchKey("tenant-a", first.Source, first.CollectorID, first.BatchID)
	firstAccepted, err := service.Accept(context.Background(), "tenant-a", first)
	if err != nil {
		t.Fatal(err)
	}
	secondAccepted, err := service.Accept(context.Background(), "tenant-a", second)
	if err != nil {
		t.Fatal(err)
	}
	service.forceCh <- ingestForceRequest{
		tenantID:   "tenant-a",
		throughLSN: max(firstAccepted.acceptedLSN, secondAccepted.acceptedLSN),
	}

	deadline := time.Now().Add(5 * time.Second)
	for {
		manifest, manifestErr := store.CurrentManifest(context.Background(), "tenant-a")
		status, statusErr := service.Status(
			context.Background(),
			"tenant-a",
			first.Source,
			first.CollectorID,
			first.BatchID,
		)
		if manifestErr == nil && manifest.Version == 2 &&
			statusErr == nil && status.State == IngestStateRetrying {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("prepared publish was not reached: manifest=%#v status=%#v manifestErr=%v statusErr=%v", manifest, status, manifestErr, statusErr)
		}
		time.Sleep(5 * time.Millisecond)
	}

	crashIngestService(t, service)
	recoveryConfig := config
	recoveryConfig.FlushInterval = 10 * time.Millisecond
	recovered, err := OpenIngestService(store, recoveryConfig)
	if err != nil {
		t.Fatal(err)
	}
	defer closeIngestService(t, recovered)

	deadline = time.Now().Add(5 * time.Second)
	var firstStatus, secondStatus IngestBatchStatus
	for {
		var firstStatusErr, secondStatusErr error
		firstStatus, firstStatusErr = recovered.Status(
			context.Background(),
			"tenant-a",
			first.Source,
			first.CollectorID,
			first.BatchID,
		)
		secondStatus, secondStatusErr = recovered.Status(
			context.Background(),
			"tenant-a",
			second.Source,
			second.CollectorID,
			second.BatchID,
		)
		if firstStatusErr == nil && secondStatusErr == nil &&
			firstStatus.State == IngestStateCommitted && secondStatus.State == IngestStateCommitted {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("recovered cohort did not commit: first=%#v second=%#v errors=%v/%v", firstStatus, secondStatus, firstStatusErr, secondStatusErr)
		}
		time.Sleep(5 * time.Millisecond)
	}
	manifest, err := store.CurrentManifest(context.Background(), "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	if manifest.Version != 2 || len(manifest.CommitSegments) != 1 {
		t.Fatalf("manifest after recovery = %#v", manifest)
	}
	if firstStatus.Result == nil || firstStatus.Result.Version != 1 || firstStatus.Result.Applied != 1 || firstStatus.Result.Failed != 0 {
		t.Fatalf("recovered first result = %#v, want version 1", firstStatus.Result)
	}
	if secondStatus.Result == nil || secondStatus.Result.Version != 2 || secondStatus.Result.Applied != 1 || secondStatus.Result.Failed != 0 {
		t.Fatalf("recovered second result = %#v, want version 2", secondStatus.Result)
	}
}

func TestIngestServicePreparedWALDoesNotDuplicateAcceptedRequest(t *testing.T) {
	const (
		requestLimit = 32 << 20
		sampleBytes  = 2 << 20
	)
	empty := ingestEntityRequest("batch-large", "host:large")
	empty.Items[0].Entity.Fields = graph.Fields{"payload": ""}
	preparedEmpty, err := PrepareIngestRequest("tenant-a", empty)
	if err != nil {
		t.Fatal(err)
	}
	emptyJSON, err := json.Marshal(preparedEmpty)
	if err != nil {
		t.Fatal(err)
	}
	large := ingestEntityRequest("batch-large", "host:large")
	large.Items[0].Entity.Fields = graph.Fields{
		"payload": strings.Repeat("x", sampleBytes),
	}
	request, err := PrepareIngestRequest("tenant-a", large)
	if err != nil {
		t.Fatal(err)
	}
	requestJSON, err := json.Marshal(request)
	if err != nil {
		t.Fatal(err)
	}
	if got := len(requestJSON) - len(emptyJSON); got != sampleBytes {
		t.Fatalf("encoded payload growth = %d, want %d", got, sampleBytes)
	}

	plan := &IngestPreparedRequest{
		FlushID:      "flush-large",
		FinalVersion: 1,
		Result:       IngestResult{BatchID: request.BatchID, Version: 1, Applied: 1},
		Commit: &graph.Commit{
			LayoutVersion: CurrentObjectLayoutVersion,
			ID:            "commit-large",
			TenantID:      "tenant-a",
			Version:       1,
			Mutations: graph.Mutations{
				UpsertEntities: []graph.Entity{*request.Items[0].Entity},
			},
		},
	}
	oldPayload, err := json.Marshal(walIngestEnvelope{
		RecordID: "record-large",
		TenantID: "tenant-a",
		Request:  request,
		State:    IngestStatePrepared,
		Prepared: plan,
	})
	if err != nil {
		t.Fatal(err)
	}
	compactPayload, err := json.Marshal(walPreparedBatchEnvelope{Items: []walPreparedEnvelope{{
		RecordID: "record-large",
		Prepared: plan,
	}}})
	if err != nil {
		t.Fatal(err)
	}
	maxFieldBytes := requestLimit - len(emptyJSON)
	legacyAtRequestLimit := len(oldPayload) + 2*(maxFieldBytes-sampleBytes)
	compactAtRequestLimit := len(compactPayload) + maxFieldBytes - sampleBytes
	if legacyAtRequestLimit <= ingestWALMaxPayload {
		t.Fatalf("projected legacy prepared payload bytes = %d, want > %d", legacyAtRequestLimit, ingestWALMaxPayload)
	}
	if compactAtRequestLimit > ingestWALMaxPayload {
		t.Fatalf("projected compact prepared payload bytes = %d, want <= %d", compactAtRequestLimit, ingestWALMaxPayload)
	}
	if strings.Contains(string(compactPayload[:min(len(compactPayload), 4096)]), `"request"`) {
		t.Fatal("compact prepared payload contains the accepted request")
	}
}

func TestIngestServiceRecoversLegacyPreparedBatchEnvelope(t *testing.T) {
	request, err := PrepareIngestRequest(
		"tenant-a", ingestEntityRequest("batch-legacy-prepared", "host:legacy"),
	)
	if err != nil {
		t.Fatal(err)
	}
	recordID := ingestRecordID(ingestRequestIdentity("tenant-a", request))
	accepted := walIngestEnvelope{
		RecordID: recordID, WriterID: "writer-a", TenantID: "tenant-a",
		Request: request, State: IngestStateAccepted, AcceptedAt: time.Now().UTC(),
	}
	acceptedPayload, err := json.Marshal(accepted)
	if err != nil {
		t.Fatal(err)
	}
	plan := &IngestPreparedRequest{
		FlushID: "flush-legacy", FinalVersion: 1,
		Result: IngestResult{BatchID: request.BatchID, Version: 1, Applied: 1},
		Commit: &graph.Commit{
			ID: "commit-legacy", TenantID: "tenant-a", Version: 1,
			Mutations: graph.Mutations{UpsertEntities: []graph.Entity{*request.Items[0].Entity}},
		},
	}
	legacyPrepared := accepted
	legacyPrepared.State = IngestStatePrepared
	legacyPrepared.Prepared = plan
	legacyPrepared.Result = &plan.Result
	legacyPayload, err := json.Marshal(struct {
		Items []walIngestEnvelope `json:"items"`
	}{Items: []walIngestEnvelope{legacyPrepared}})
	if err != nil {
		t.Fatal(err)
	}
	service := &IngestService{
		config: IngestServiceConfig{OwnerID: "writer-a"},
		active: map[string]*ingestPending{}, activeByStatus: map[string]*ingestPending{},
	}
	pending, err := service.recover([]IngestWALRecord{
		{LSN: 1, Type: IngestWALAccepted, Payload: acceptedPayload},
		{LSN: 2, Type: IngestWALPrepared, Payload: legacyPayload},
	})
	if err != nil {
		t.Fatalf("recover legacy prepared batch: %v", err)
	}
	if len(pending) != 1 || pending[0].state != IngestStatePrepared ||
		pending[0].envelope.Prepared == nil || pending[0].envelope.Prepared.FlushID != plan.FlushID ||
		pending[0].envelope.Request.BatchID != request.BatchID {
		t.Fatalf("legacy prepared recovery = %#v", pending)
	}
}

type failIngestRecordOnceStore struct {
	ObjectStore
	mu      sync.Mutex
	failKey string
	failed  bool
}

type repairRequiredIngestStore struct {
	*TenantStore
	called chan struct{}
	once   sync.Once
}

func (s *repairRequiredIngestStore) IngestDurableBatchWithHooks(
	context.Context,
	string,
	[]IngestBatchEntry,
	IngestBatchHooks,
) ([]IngestResult, error) {
	s.once.Do(func() { close(s.called) })
	return nil, fmt.Errorf("%w: injected prepared WAL mismatch", ErrIngestRepairRequired)
}

func (s *failIngestRecordOnceStore) PutConditional(ctx context.Context, key string, data []byte, condition PutCondition) (ObjectMeta, error) {
	s.mu.Lock()
	if key == s.failKey && !s.failed {
		s.failed = true
		s.mu.Unlock()
		return ObjectMeta{Key: key}, errors.New("injected ingest metadata failure")
	}
	s.mu.Unlock()
	return s.ObjectStore.PutConditional(ctx, key, data, condition)
}

func testIngestServiceConfig(t *testing.T) IngestServiceConfig {
	t.Helper()
	config := DefaultIngestServiceConfig(t.TempDir())
	config.WAL.Objects = NewMemoryStore()
	config.WAL.Prefix = "test"
	config.WAL.FsyncInterval = time.Millisecond
	config.WAL.BufferBytes = 1024
	config.WAL.MaxBytes = 16 * 1024 * 1024
	config.QueueMemoryBytes = config.WAL.MaxBytes / 4
	config.WAL.SegmentBytes = 1024 * 1024
	config.FlushInterval = 10 * time.Millisecond
	config.FlushTimeout = 5 * time.Second
	config.RetryInterval = 5 * time.Millisecond
	return config
}

func TestIngestServiceConfigRejectsDotOwnerID(t *testing.T) {
	config := DefaultIngestServiceConfig(t.TempDir())
	config.OwnerID = ".."
	if err := config.Validate(); err == nil || !strings.Contains(err.Error(), "owner ID") {
		t.Fatalf("Validate error = %v, want owner path validation", err)
	}
}

func closeIngestService(t *testing.T, service *IngestService) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := service.Close(ctx); err != nil {
		t.Fatalf("close ingest service: %v", err)
	}
}

func crashIngestService(t *testing.T, service *IngestService) {
	t.Helper()
	service.cancel()
	select {
	case <-service.schedulerOK:
	case <-time.After(5 * time.Second):
		t.Fatal("scheduler did not stop")
	}
	service.workers.Wait()
	if err := service.wal.Close(); err != nil {
		t.Fatalf("close crashed WAL: %v", err)
	}
}

func sha256Sum(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func (s *IngestService) recover(records []IngestWALRecord) ([]*ingestPending, error) {
	var recovery ingestRecovery
	for _, record := range records {
		if err := recovery.apply(record); err != nil {
			return nil, err
		}
	}
	return recovery.finish(s)
}

func TestIngestWALPressureIsolatedUntilSharedBudgetFills(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	store := NewTenantStore(NewMemoryStore(), "test")
	defer store.StopBackground()
	if _, err := store.Commit(ctx, "hot", indexMutations(), CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	cfg := testIngestServiceConfig(t)
	cfg.FlushInterval = time.Hour
	cfg.FlushMaxRequests = 256
	svc, err := OpenIngestService(store, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer closeIngestService(t, svc)
	for i := 0; i < 32; i++ {
		id := fmt.Sprintf("host:load%d", i)
		if _, err := svc.Accept(ctx, "hot", ingestEntityRequest(id, id)); err != nil {
			t.Fatal(err)
		}
		if i == 3 && svc.walIndexDrain("hot", 1) != nil {
			t.Fatal("a small group of overlapping requests must not delay indexing")
		}
	}
	drained := svc.walIndexDrain("hot", 1)
	if drained == nil || svc.walIndexDrain("cold", 1) != nil {
		t.Fatal("only the busy tenant has queued index successors")
	}
	if !svc.WALUnderPressure("hot") || svc.WALUnderPressure("cold") {
		t.Fatal("only the tenant with an outstanding backlog should narrow its window")
	}
	if err := svc.FlushTenant(ctx, "hot"); err != nil {
		t.Fatal(err)
	}
	if svc.WALUnderPressure("hot") {
		t.Fatal("tenant admission did not reopen after all batches committed")
	}
	select {
	case <-drained:
	default:
		t.Fatal("terminal WAL records did not release the waiting index")
	}
}

func TestIngestSharedShardBudgetAcrossTenants(t *testing.T) {
	ctx := context.Background()
	store := NewTenantStore(NewMemoryStore(), "prod")
	defer store.StopBackground()
	cfg := DefaultIngestServiceConfig("shards")
	cfg.WAL.Objects = store.Objects
	cfg.WAL.Prefix = "prod"
	cfg.OwnerID = "writer"
	cfg.WALShards = 2
	cfg.QueueMemoryBytes = 64 << 10
	cfg.FlushInterval = time.Hour
	for _, tenant := range []string{"tenant-a", "tenant-b"} {
		if _, err := store.Commit(ctx, tenant, graph.Mutations{UpsertCITypes: []graph.CIType{{Name: "host"}}}, CommitOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	svc, err := OpenShardedIngestService(store, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer svc.Close(ctx)
	req := ingestEntityRequest("budget", "host:1")
	req.Items[0].Entity.Fields["name"] = strings.Repeat("x", 52<<10)
	if _, err := svc.Accept(ctx, "tenant-a", req); err != nil {
		t.Fatal(err)
	}
	if !svc.WALUnderPressure("tenant-b") {
		t.Fatal("the second shard did not narrow admission at high shared queue usage")
	}
	if _, err := svc.Accept(ctx, "tenant-b", req); !errors.Is(err, ErrIngestQueueFull) {
		t.Fatalf("cross shard quota: %v", err)
	}
	if err := svc.FlushTenant(ctx, "tenant-a"); err != nil {
		t.Fatal(err)
	}
	if svc.WALUnderPressure("tenant-b") {
		t.Fatal("the second shard did not reopen after the shared queue drained")
	}
	if _, err := svc.Accept(ctx, "tenant-b", req); err != nil {
		t.Fatal(err)
	}
}
