package storage

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

func TestIngestBarrierTracesCommitPhasesAndBackgroundFlush(t *testing.T) {
	for _, mode := range []string{IngestMetadataModeLegacy, IngestMetadataModeSegment} {
		t.Run(mode, func(t *testing.T) {
			recorder := installStorageSpanRecorder(t)
			store := NewTenantStore(NewMemoryStore(), "test")
			config := testIngestServiceConfig(t)
			config.FlushInterval = time.Hour
			config.Metadata.Mode = mode
			config.Metadata.FlushInterval = time.Hour
			service, err := OpenIngestService(store, config)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { closeIngestService(t, service) })
			accepted, err := service.Accept(context.Background(), "tenant-a", ingestEntityRequest("batch-1", "host:ingest"))
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			result, err := store.CommitWithReport(ctx, "tenant-a", graph.Mutations{
				UpsertEntities: []graph.Entity{{ID: "host:direct", Kind: "host"}},
			}, CommitOptions{})
			if err != nil {
				t.Fatal(err)
			}
			ingested, err := service.Wait(ctx, accepted)
			if err != nil || ingested.Version != 1 || result.Version != 2 {
				t.Fatalf("ingest/direct versions = %d/%d, err=%v", ingested.Version, result.Version, err)
			}
			closeIngestService(t, service)

			spans := recorder.Ended()
			commit := requireStorageSpan(t, spans, "graphdb.storage.commit")
			barrier := requireStorageSpan(t, spans, "graphdb.storage.commit.ingest_barrier")
			flush := requireStorageSpan(t, spans, "graphdb.storage.ingest.flush_tenant")
			if barrier.Parent().SpanID() != commit.SpanContext().SpanID() || flush.Parent().SpanID() != barrier.SpanContext().SpanID() {
				t.Fatal("ingest barrier spans do not retain the commit parent chain")
			}
			assertStorageSpanAttribute(t, commit, "graphdb.commit.ingest_barrier_enabled", true)
			assertStorageSpanAttribute(t, flush, "graphdb.ingest.barrier.phase", "completed")
			assertStorageSpanAttribute(t, flush, "graphdb.ingest.barrier.pending_at_start", int64(1))
			assertStorageSpanAttribute(t, flush, "graphdb.ingest.barrier.through_lsn", int64(accepted.acceptedLSN))
			assertStorageSpanAttribute(t, flush, "graphdb.ingest.barrier.completed", int64(1))
			assertStorageSpanAttribute(t, flush, "graphdb.ingest.barrier.remaining", int64(0))
			assertStorageSpanAttribute(t, flush, "graphdb.ingest.barrier.flush_timeout_ms", config.FlushTimeout.Milliseconds())
			for _, phase := range []string{"lock_queue", "snapshot_pending", "force_flush", "force_metadata", "wait_pending"} {
				child := requireStorageSpan(t, spans, "graphdb.storage.ingest.flush_tenant."+phase)
				if child.Parent().SpanID() != flush.SpanContext().SpanID() || child.Status().Code == codes.Error {
					t.Fatalf("invalid parent or error status for phase %s", phase)
				}
			}
			metadata := requireStorageSpan(t, spans, "graphdb.storage.ingest.flush_tenant.force_metadata")
			assertStorageSpanAttribute(t, metadata, "graphdb.ingest.barrier.metadata_enabled", mode == IngestMetadataModeSegment)
			backgroundName := "graphdb.storage.ingest.flush"
			if mode == IngestMetadataModeSegment {
				backgroundName = "graphdb.storage.ingest.metadata_flush"
			}
			background := requireStorageSpan(t, spans, backgroundName)
			wait := requireStorageSpan(t, spans, "graphdb.storage.ingest.flush_tenant.wait_pending")
			if len(wait.Links()) != 1 || wait.Links()[0].SpanContext.SpanID() != background.SpanContext().SpanID() {
				t.Fatalf("wait links = %#v, want latest background flush", wait.Links())
			}
			if background.SpanContext().TraceID() == commit.SpanContext().TraceID() {
				t.Fatal("background flush was incorrectly reparented to the synchronous commit")
			}
		})
	}
}

func TestIngestBarrierTimeoutReportsPendingRetryWithoutStartingCommit(t *testing.T) {
	recorder := installStorageSpanRecorder(t)
	service, items := newBarrierTraceTestService(1)
	_, background := otel.Tracer("graphdb/test").Start(context.Background(), "test.background_flush")
	service.recordIngestFlushSpan(items, background, "metadata")
	background.End()
	lastErr := &BackpressureError{Reasons: []BackpressureReason{{Code: "object_store_errors_high"}}}
	service.setPendingRetry(items[0], lastErr)
	store := NewTenantStore(NewMemoryStore(), "test")
	store.IngestBarrier = service.FlushTenant
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, err := store.CommitWithReport(ctx, "tenant-a", graph.Mutations{}, CommitOptions{})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("commit error = %v, want deadline exceeded", err)
	}
	spans := recorder.Ended()
	for _, name := range []string{"graphdb.storage.commit", "graphdb.storage.commit.ingest_barrier", "graphdb.storage.ingest.flush_tenant", "graphdb.storage.ingest.flush_tenant.wait_pending"} {
		span := requireStorageSpan(t, spans, name)
		if span.Status().Code != codes.Error || len(span.Events()) == 0 {
			t.Fatalf("span %s missing timeout error", name)
		}
	}
	flush := requireStorageSpan(t, spans, "graphdb.storage.ingest.flush_tenant")
	assertStorageSpanAttribute(t, flush, "graphdb.ingest.barrier.phase", "wait_pending")
	assertStorageSpanAttribute(t, flush, "graphdb.ingest.barrier.timed_out", true)
	wait := requireStorageSpan(t, spans, "graphdb.storage.ingest.flush_tenant.wait_pending")
	assertStorageSpanAttribute(t, wait, "graphdb.ingest.barrier.remaining", int64(1))
	assertStorageSpanAttribute(t, wait, "graphdb.ingest.barrier.completed", int64(0))
	assertStorageSpanAttribute(t, wait, "graphdb.ingest.barrier.retrying", int64(1))
	assertStorageSpanAttribute(t, wait, "graphdb.ingest.barrier.waiting_lsn", int64(1))
	assertStorageSpanAttribute(t, wait, "graphdb.ingest.barrier.waiting_state", IngestStateRetrying)
	assertStorageSpanAttribute(t, wait, "graphdb.ingest.barrier.waiting_error", lastErr.Error())
	assertStorageSpanAttribute(t, wait, "graphdb.ingest.barrier.sample_error", lastErr.Error())
	assertStorageSpanAttribute(t, wait, "graphdb.ingest.barrier.waiting_flush_phase", "metadata")
	assertStorageSpanAttribute(t, wait, "graphdb.ingest.barrier.waiting_flush_trace_id", background.SpanContext().TraceID().String())
	if storageSpanInt64(t, wait, "graphdb.ingest.barrier.oldest_pending_ms") < 1000 {
		t.Fatal("oldest pending age not reported")
	}
	for _, span := range spans {
		if span.Name() == "graphdb.storage.commit.lock_tenant" || span.Name() == "graphdb.storage.commit.ensure_tenant_writable" {
			t.Fatalf("commit advanced past timed-out barrier: %s", span.Name())
		}
	}
	if len(service.active) != 1 || items[0].state != IngestStateRetrying {
		t.Fatal("barrier timeout modified pending work")
	}
}

func TestIngestBarrierTracesEarlyExits(t *testing.T) {
	for _, phase := range []string{"empty", "lock_queue", "force_flush", "force_metadata", "shutdown"} {
		t.Run(phase, func(t *testing.T) {
			recorder := installStorageSpanRecorder(t)
			service, _ := newBarrierTraceTestService(1)
			ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
			defer cancel()
			var wantErr error
			wantPhase := phase
			switch phase {
			case "empty":
				service.active = nil
			case "lock_queue":
				service.closed = true
				wantErr = ErrIngestWALClosed
			case "force_flush":
				service.forceCh = nil
				cancel()
				wantErr = context.Canceled
			case "force_metadata":
				service.config.Metadata.Mode = IngestMetadataModeSegment
				service.metadataForceCh = nil
				wantErr = context.DeadlineExceeded
			case "shutdown":
				service.forceCh = nil
				runCtx, stop := context.WithCancel(context.Background())
				stop()
				service.runCtx = runCtx
				wantErr, wantPhase = ErrIngestWALClosed, "force_flush"
			}
			if err := service.FlushTenant(ctx, "tenant-a"); !errors.Is(err, wantErr) {
				t.Fatalf("FlushTenant error = %v, want %v", err, wantErr)
			}
			span := requireStorageSpan(t, recorder.Ended(), "graphdb.storage.ingest.flush_tenant")
			assertStorageSpanAttribute(t, span, "graphdb.ingest.barrier.phase", wantPhase)
			assertStorageSpanAttribute(t, span, "graphdb.ingest.barrier.canceled", errors.Is(wantErr, context.Canceled))
			if (span.Status().Code == codes.Error) != (wantErr != nil) {
				t.Fatalf("unexpected span status: %#v", span.Status())
			}
			if len(recorder.Started()) != len(recorder.Ended()) {
				t.Fatal("early return leaked an unfinished span")
			}
		})
	}
}

func TestIngestBarrierBoundsSpansAndLinksForLargeQueue(t *testing.T) {
	recorder := installStorageSpanRecorder(t)
	service, items := newBarrierTraceTestService(1024)
	for index, item := range items {
		if index%64 == 0 {
			_, background := otel.Tracer("graphdb/test").Start(context.Background(), "test.background_flush")
			service.recordIngestFlushSpan(items[index:index+64], background, "data")
			background.End()
		}
		close(item.done)
	}
	service.active["other-tenant"] = &ingestPending{envelope: walIngestEnvelope{TenantID: "tenant-b"}, done: make(chan struct{})}
	if err := service.FlushTenant(context.Background(), "tenant-a"); err != nil {
		t.Fatal(err)
	}
	flush := requireStorageSpan(t, recorder.Ended(), "graphdb.storage.ingest.flush_tenant")
	assertStorageSpanAttribute(t, flush, "graphdb.ingest.barrier.active_requests_total", int64(1025))
	assertStorageSpanAttribute(t, flush, "graphdb.ingest.barrier.pending_at_start", int64(1024))
	assertStorageSpanAttribute(t, flush, "graphdb.ingest.barrier.completed", int64(1024))
	assertStorageSpanAttribute(t, flush, "graphdb.ingest.barrier.through_lsn", int64(1024))
	if len(flush.Links()) != ingestBarrierMaxTraceLinks {
		t.Fatalf("flush links = %d, want %d", len(flush.Links()), ingestBarrierMaxTraceLinks)
	}
	count := 0
	for _, span := range recorder.Ended() {
		if strings.HasPrefix(span.Name(), "graphdb.storage.ingest.flush_tenant") {
			count++
		}
	}
	if count != 6 {
		t.Fatalf("barrier span count = %d, want 6 independent of queue length", count)
	}
}

func TestWaitCommittedTraceReportsTimeoutAndPendingState(t *testing.T) {
	recorder := installStorageSpanRecorder(t)
	service, items := newBarrierTraceTestService(1)
	lastErr := &BackpressureError{Reasons: []BackpressureReason{{Code: "object_store_errors_high"}}}
	service.setPendingRetry(items[0], lastErr)
	acceptance := acceptanceFromPending(items[0], IngestWALDurabilitySync)
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
	defer cancel()
	_, err := service.WaitCommitted(ctx, acceptance)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("WaitCommitted error = %v, want deadline exceeded", err)
	}

	spans := recorder.Ended()
	wait := requireStorageSpan(t, spans, "graphdb.storage.ingest.wait_committed")
	force := requireStorageSpan(t, spans, "graphdb.storage.ingest.wait_committed.force_flush")
	metadata := requireStorageSpan(t, spans, "graphdb.storage.ingest.wait_committed.force_metadata")
	completion := requireStorageSpan(t, spans, "graphdb.storage.ingest.wait_committed.wait_completion")
	for _, child := range []sdktrace.ReadOnlySpan{force, metadata, completion} {
		if child.Parent().SpanID() != wait.SpanContext().SpanID() {
			t.Fatalf("wait child %q has wrong parent", child.Name())
		}
	}
	if wait.Status().Code != codes.Error || completion.Status().Code != codes.Error {
		t.Fatal("wait timeout spans are not marked as errors")
	}
	assertStorageSpanAttribute(t, wait, "graphdb.ingest.wait.phase", "wait_completion")
	assertStorageSpanAttribute(t, wait, "graphdb.ingest.wait.timed_out", true)
	assertStorageSpanAttribute(t, wait, "graphdb.ingest.wait.completed", false)
	assertStorageSpanAttribute(t, wait, "graphdb.ingest.wait.pending_state", IngestStateRetrying)
	assertStorageSpanAttribute(t, wait, "graphdb.ingest.wait.pending_error", lastErr.Error())
	assertStorageSpanAttribute(t, metadata, "graphdb.ingest.wait.metadata_enabled", false)
	if len(recorder.Started()) != len(recorder.Ended()) {
		t.Fatal("WaitCommitted timeout leaked an unfinished span")
	}
}

func newBarrierTraceTestService(count int) (*IngestService, []*ingestPending) {
	service := &IngestService{
		config:          DefaultIngestServiceConfig("unused"),
		active:          make(map[string]*ingestPending, count),
		forceCh:         make(chan ingestForceRequest, 1),
		metadataForceCh: make(chan ingestForceRequest, 1),
		runCtx:          context.Background(),
	}
	items := make([]*ingestPending, count)
	for index := range items {
		item := &ingestPending{
			envelope:    walIngestEnvelope{TenantID: "tenant-a", AcceptedAt: time.Now().Add(-time.Second)},
			acceptedLSN: uint64(index + 1),
			bytes:       128,
			state:       IngestStateAccepted,
			done:        make(chan struct{}),
		}
		items[index] = item
		service.active[fmt.Sprint(index)] = item
	}
	return service, items
}
