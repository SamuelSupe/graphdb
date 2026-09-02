package storage

import (
	"context"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

const ingestBarrierMaxTraceLinks = 8

func (s *IngestService) ingestWaitCommittedProgress(pending *ingestPending) ([]attribute.KeyValue, []trace.Link) {
	if pending == nil {
		return []attribute.KeyValue{attribute.Bool("graphdb.ingest.wait.pending_valid", false)}, nil
	}
	s.mu.RLock()
	state := pending.state
	pendingErr := pending.err
	acceptedAt := pending.envelope.AcceptedAt
	bytes := pending.bytes
	lastFlush := pending.lastFlushSpan
	lastFlushPhase := pending.lastFlushPhase
	completed := false
	select {
	case <-pending.done:
		completed = true
	default:
	}
	s.mu.RUnlock()

	attrs := []attribute.KeyValue{
		attribute.Bool("graphdb.ingest.wait.pending_valid", true),
		attribute.Bool("graphdb.ingest.wait.completed", completed),
		attribute.String("graphdb.ingest.wait.pending_state", state),
		attribute.String("graphdb.ingest.wait.pending_error", ingestBarrierErrorText(pendingErr)),
		attribute.Int64("graphdb.ingest.wait.pending_bytes", bytes),
		attribute.Int64("graphdb.ingest.wait.pending_age_ms", max(int64(0), time.Since(acceptedAt).Milliseconds())),
		attribute.String("graphdb.ingest.wait.last_flush_phase", lastFlushPhase),
	}
	if !lastFlush.IsValid() {
		return attrs, nil
	}
	attrs = append(attrs,
		attribute.String("graphdb.ingest.wait.last_flush_trace_id", lastFlush.TraceID().String()),
		attribute.String("graphdb.ingest.wait.last_flush_span_id", lastFlush.SpanID().String()),
	)
	return attrs, []trace.Link{{
		SpanContext: lastFlush,
		Attributes:  []attribute.KeyValue{attribute.String("graphdb.ingest.flush.phase", lastFlushPhase)},
	}}
}

func (s *IngestService) recordIngestFlushSpan(items []*ingestPending, span trace.Span, phase string) {
	if !span.IsRecording() {
		return
	}
	s.mu.Lock()
	for _, item := range items {
		item.lastFlushSpan = span.SpanContext()
		item.lastFlushPhase = phase
	}
	s.mu.Unlock()
}

// Keep barrier diagnostics bounded even when thousands of requests are pending.
// Only the latest recorded flush context is retained, never the span itself.
func (s *IngestService) ingestBarrierProgress(items []*ingestPending, waiting *ingestPending) ([]attribute.KeyValue, []trace.Link) {
	links := make([]trace.Link, 0, ingestBarrierMaxTraceLinks)
	addLink := func(item *ingestPending) {
		if item == nil || !item.lastFlushSpan.IsValid() || len(links) >= ingestBarrierMaxTraceLinks {
			return
		}
		for _, link := range links {
			if link.SpanContext.TraceID() == item.lastFlushSpan.TraceID() && link.SpanContext.SpanID() == item.lastFlushSpan.SpanID() {
				return
			}
		}
		links = append(links, trace.Link{
			SpanContext: item.lastFlushSpan,
			Attributes:  []attribute.KeyValue{attribute.String("graphdb.ingest.flush.phase", item.lastFlushPhase)},
		})
	}
	var completed, remaining, pendingErrors int
	var remainingBytes int64
	var oldest time.Time
	var sampleErr, waitingErr error
	var sampleErrorLSN uint64
	var waitingState, waitingPhase string
	var waitingFlush trace.SpanContext
	states := make(map[string]int, 4)
	s.mu.RLock()
	if waiting != nil {
		waitingState, waitingErr = waiting.state, waiting.err
		waitingFlush, waitingPhase = waiting.lastFlushSpan, waiting.lastFlushPhase
		addLink(waiting)
	}
	for _, item := range items {
		addLink(item)
		select {
		case <-item.done:
			completed++
			continue
		default:
		}
		remaining++
		remainingBytes += item.bytes
		states[item.state]++
		if oldest.IsZero() || item.envelope.AcceptedAt.Before(oldest) {
			oldest = item.envelope.AcceptedAt
		}
		if item.err != nil {
			pendingErrors++
			if sampleErr == nil || item.acceptedLSN < sampleErrorLSN {
				sampleErr, sampleErrorLSN = item.err, item.acceptedLSN
			}
		}
	}
	s.mu.RUnlock()
	var oldestMS int64
	if !oldest.IsZero() {
		oldestMS = max(0, time.Since(oldest).Milliseconds())
	}
	attrs := []attribute.KeyValue{
		attribute.Int("graphdb.ingest.barrier.completed", completed),
		attribute.Int("graphdb.ingest.barrier.remaining", remaining),
		attribute.Int64("graphdb.ingest.barrier.remaining_bytes", remainingBytes),
		attribute.Int64("graphdb.ingest.barrier.oldest_pending_ms", oldestMS),
		attribute.Int("graphdb.ingest.barrier.accepted", states[IngestStateAccepted]),
		attribute.Int("graphdb.ingest.barrier.prepared", states[IngestStatePrepared]),
		attribute.Int("graphdb.ingest.barrier.published", states[IngestStatePublished]),
		attribute.Int("graphdb.ingest.barrier.retrying", states[IngestStateRetrying]),
		attribute.Int("graphdb.ingest.barrier.pending_errors", pendingErrors),
		attribute.Int("graphdb.ingest.barrier.flush_links", len(links)),
	}
	if sampleErr != nil {
		attrs = append(attrs,
			attribute.Int64("graphdb.ingest.barrier.sample_error_lsn", int64(sampleErrorLSN)),
			attribute.String("graphdb.ingest.barrier.sample_error", ingestBarrierErrorText(sampleErr)),
		)
	}
	if waiting != nil {
		attrs = append(attrs,
			attribute.Int64("graphdb.ingest.barrier.waiting_lsn", int64(waiting.acceptedLSN)),
			attribute.String("graphdb.ingest.barrier.waiting_state", waitingState),
			attribute.String("graphdb.ingest.barrier.waiting_error", ingestBarrierErrorText(waitingErr)),
			attribute.String("graphdb.ingest.barrier.waiting_flush_phase", waitingPhase),
		)
		if waitingFlush.IsValid() {
			attrs = append(attrs,
				attribute.String("graphdb.ingest.barrier.waiting_flush_trace_id", waitingFlush.TraceID().String()),
				attribute.String("graphdb.ingest.barrier.waiting_flush_span_id", waitingFlush.SpanID().String()),
			)
		}
	}
	return attrs, links
}

func ingestBarrierErrorText(err error) string {
	if err == nil {
		return ""
	}
	message := err.Error()
	if len(message) > 1024 {
		return message[:1024] + "..."
	}
	return message
}

type walTraceContext struct {
	TraceID    string `json:"trace_id,omitempty"`
	SpanID     string `json:"span_id,omitempty"`
	TraceFlags byte   `json:"trace_flags,omitempty"`
	TraceState string `json:"trace_state,omitempty"`
}

func captureWALTraceContext(ctx context.Context) walTraceContext {
	spanContext := trace.SpanContextFromContext(ctx)
	if !spanContext.IsValid() {
		return walTraceContext{}
	}
	return walTraceContext{
		TraceID:    spanContext.TraceID().String(),
		SpanID:     spanContext.SpanID().String(),
		TraceFlags: byte(spanContext.TraceFlags()),
		TraceState: spanContext.TraceState().String(),
	}
}

func (c walTraceContext) spanContext() trace.SpanContext {
	traceID, traceErr := trace.TraceIDFromHex(c.TraceID)
	spanID, spanErr := trace.SpanIDFromHex(c.SpanID)
	traceState, stateErr := trace.ParseTraceState(c.TraceState)
	if traceErr != nil || spanErr != nil || stateErr != nil {
		return trace.SpanContext{}
	}
	return trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    traceID,
		SpanID:     spanID,
		TraceFlags: trace.TraceFlags(c.TraceFlags),
		TraceState: traceState,
		Remote:     true,
	})
}

func startIngestFlushSpan(
	ctx context.Context,
	tenantID string,
	items []*ingestPending,
) (context.Context, trace.Span) {
	firstLSN, lastLSN := ingestPendingLSNRange(items)
	links := make([]trace.Link, 0, len(items))
	for _, item := range items {
		spanContext := item.envelope.Trace.spanContext()
		if spanContext.IsValid() {
			links = append(links, trace.Link{SpanContext: spanContext})
		}
	}
	return otel.Tracer("graphdb/storage").Start(
		ctx,
		"graphdb.storage.ingest.flush",
		trace.WithLinks(links...),
		trace.WithAttributes(
			tenantTraceAttr(tenantID),
			attribute.Int("graphdb.ingest.flush.requests", len(items)),
			attribute.Int64("graphdb.ingest.flush.first_lsn", int64(firstLSN)),
			attribute.Int64("graphdb.ingest.flush.last_lsn", int64(lastLSN)),
		),
	)
}

func startIngestMetadataFlushSpan(
	ctx context.Context,
	tenantID string,
	items []*ingestPending,
) (context.Context, trace.Span) {
	firstLSN, lastLSN := ingestPendingLSNRange(items)
	links := make([]trace.Link, 0, len(items))
	for _, item := range items {
		spanContext := item.envelope.Trace.spanContext()
		if spanContext.IsValid() {
			links = append(links, trace.Link{SpanContext: spanContext})
		}
	}
	return otel.Tracer("graphdb/storage").Start(
		ctx,
		"graphdb.storage.ingest.metadata_flush",
		trace.WithLinks(links...),
		trace.WithAttributes(
			tenantTraceAttr(tenantID),
			attribute.Int("graphdb.ingest.metadata.requests", len(items)),
			attribute.Int64("graphdb.ingest.metadata.first_lsn", int64(firstLSN)),
			attribute.Int64("graphdb.ingest.metadata.last_lsn", int64(lastLSN)),
		),
	)
}

func ingestPendingLSNRange(items []*ingestPending) (uint64, uint64) {
	if len(items) == 0 {
		return 0, 0
	}
	first := items[0].acceptedLSN
	last := first
	for _, item := range items[1:] {
		first = min(first, item.acceptedLSN)
		last = max(last, item.acceptedLSN)
	}
	return first, last
}

func startIngestWALGroupSpan(
	requests []ingestWALAppendRequest,
	bytes int,
	durability string,
) trace.Span {
	links := make([]trace.Link, 0, len(requests))
	for _, request := range requests {
		spanContext := trace.SpanContextFromContext(request.ctx)
		if spanContext.IsValid() {
			links = append(links, trace.Link{SpanContext: spanContext})
		}
	}
	_, span := otel.Tracer("graphdb/storage").Start(
		context.Background(),
		"graphdb.storage.ingest_wal.write_group",
		trace.WithLinks(links...),
		trace.WithAttributes(
			attribute.Int("graphdb.ingest.wal.group_records", len(requests)),
			attribute.Int("graphdb.ingest.wal.group_bytes", bytes),
			attribute.String("graphdb.ingest.wal.durability", durability),
		),
	)
	return span
}

func ingestTraceLogFields(envelope walIngestEnvelope) map[string]any {
	fields := map[string]any{}
	if envelope.Trace.TraceID != "" {
		fields["trace_id"] = envelope.Trace.TraceID
	}
	if envelope.Trace.SpanID != "" {
		fields["span_id"] = envelope.Trace.SpanID
	}
	return fields
}
