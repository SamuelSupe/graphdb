package httpapi

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/storage"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

func (s *Server) enterWrite(w http.ResponseWriter, r *http.Request, tenantID string, override ...*time.Duration) (func(), bool) {
	lease, ok := s.enterWriteLease(w, r, tenantID, override...)
	return lease.release, ok
}

// acquireWriteSlot bounds request decoding and execution without imposing graph
// publication pressure on durable WAL acceptance.
func (s *Server) acquireWriteSlot(w http.ResponseWriter, r *http.Request, tenantID string, override ...*time.Duration) (func(), time.Duration, error) {
	lease, waited, err := s.acquireWriteLease(w, r, tenantID, override...)
	return lease.release, waited, err
}

func (s *Server) enterMaintenanceContext(w http.ResponseWriter, ctx context.Context, tenantID string) (context.Context, func(), bool) {
	ctx, release, err := s.Store.TryAcquireMaintenanceContext(ctx, tenantID)
	if err == nil {
		return ctx, release, true
	}
	if errors.Is(err, storage.ErrMaintenanceBusy) {
		w.Header().Set("Retry-After", strconv.FormatInt(retryAfterSeconds(retryAfterFromStore(s.Store)), 10))
	}
	writeStorageError(w, err)
	return ctx, nil, false
}

func (s *Server) writeBackpressureIfNeeded(ctx context.Context, w http.ResponseWriter, tenantID string, err error) bool {
	var pressure *storage.BackpressureError
	if !errors.As(err, &pressure) {
		return false
	}
	s.writeBackpressure(ctx, w, tenantID, pressure)
	return true
}

func (s *Server) writeBackpressure(ctx context.Context, w http.ResponseWriter, tenantID string, pressure *storage.BackpressureError) {
	retryAfter := pressure.RetryAfter
	if retryAfter <= 0 {
		retryAfter = retryAfterFromStore(s.Store)
	}
	code, retryable := backpressureErrorContract(pressure.Reasons)
	for _, reason := range pressure.Reasons {
		s.obs().Metrics.RecordWriteBackpressure(tenantID, reason.Code)
	}
	s.auditInfo(ctx, "write_backpressure", tenantID, map[string]any{
		"retry_after_ms": retryAfter.Milliseconds(),
		"reasons":        pressure.Reasons,
	})
	w.Header().Set("Retry-After", strconv.FormatInt(retryAfterSeconds(retryAfter), 10))
	writeJSON(w, http.StatusTooManyRequests, map[string]any{
		"error":          "write backpressure",
		"code":           code,
		"message":        "write backpressure",
		"retryable":      retryable,
		"retry_after_ms": retryAfter.Milliseconds(),
		"reasons":        pressure.Reasons,
		"detail": map[string]any{
			"retry_after_ms": retryAfter.Milliseconds(),
			"reasons":        pressure.Reasons,
		},
	})
}

func backpressureErrorContract(reasons []storage.BackpressureReason) (ErrorCode, bool) {
	code := ErrorCodeWriteBackpressure
	for _, reason := range reasons {
		switch reason.Code {
		case "tenant_entity_quota_exceeded", "tenant_edge_quota_exceeded":
			code = ErrorCodeQuotaExceeded
		case "object_store_latency_high", "object_store_errors_high", "object_store_unavailable":
			code = ErrorCodeObjectStoreUnavailable
		case "manifest_cas_conflicts_high":
			code = ErrorCodeManifestCASConflict
		case "index_rebuild_running":
			code = ErrorCodeIndexRebuildRunning
		case "gc_running":
			code = ErrorCodeMaintenanceTaskRunning
		case "commit_tail_too_long":
			code = ErrorCodeCommitTailTooLong
		case "tenant_object_count_high", "tenant_bytes_high":
			code = ErrorCodeWriteBackpressure
		case "write_admission_queue_timeout":
			code = ErrorCodeWriteAdmissionTimeout
		case "ingest_wal_queue_full":
			code = ErrorCodeIngestQueueFull
		default:
			continue
		}
		break
	}
	if contract, ok := errorCodeContracts[code]; ok {
		return code, contract.Retryable
	}
	return code, true
}

func retryAfterFromStore(store *storage.TenantStore) time.Duration {
	if store != nil && store.Backpressure != nil {
		if retry := store.Backpressure.Config().RetryAfter; retry > 0 {
			return retry
		}
	}
	return 2 * time.Second
}

func retryAfterSeconds(duration time.Duration) int64 {
	if duration <= 0 {
		return 1
	}
	return int64((duration + time.Second - 1) / time.Second)
}

func (s *Server) enterWriteLease(w http.ResponseWriter, r *http.Request, tenantID string, override ...*time.Duration) (writeAdmissionLease, bool) {
	enterCtx, enterSpan := startAPIPhase(r.Context(), "enter_write", attribute.String("graphdb.tenant", tenantID))
	r = r.WithContext(enterCtx)
	var enterErr error
	defer func() { endHTTPSpan(enterSpan, enterErr) }()

	lease, waited, err := s.acquireWriteLease(w, r, tenantID, override...)
	if err != nil {
		enterErr = err
		return writeAdmissionLease{}, false
	}
	checkCtx := r.Context()
	var checkSpan trace.Span
	if isAPITracing(checkCtx) || trace.SpanFromContext(checkCtx).IsRecording() {
		tracer := otel.Tracer("graphdb/http")
		prefix := apiTracePrefix(checkCtx, "graphdb.commit")
		checkCtx, checkSpan = tracer.Start(checkCtx, prefix+".check_backpressure", trace.WithAttributes(
			attribute.String("graphdb.tenant", tenantID),
			attribute.Int64("graphdb.write_admission.wait_ms", waited.Milliseconds()),
		))
	}
	if err := s.Store.CheckWriteBackpressure(checkCtx, tenantID); err != nil {
		enterErr = err
		endHTTPSpan(checkSpan, err)
		lease.release()
		if s.writeBackpressureIfNeeded(checkCtx, w, tenantID, err) {
			return writeAdmissionLease{}, false
		}
		writeStorageError(w, err)
		return writeAdmissionLease{}, false
	}
	endHTTPSpan(checkSpan, nil)
	return lease, true
}

func (s *Server) acquireWriteLease(w http.ResponseWriter, r *http.Request, tenantID string, override ...*time.Duration) (writeAdmissionLease, time.Duration, error) {
	return s.acquireWriteLeaseFor(w, r, tenantID, nil, override...)
}

func (s *Server) acquireWriteLeaseFor(w http.ResponseWriter, r *http.Request, tenantID string, walPressure func(string) bool, override ...*time.Duration) (writeAdmissionLease, time.Duration, error) {
	acquireCtx := r.Context()
	var acquireSpan trace.Span
	queueTimeout := s.WriteAdmission.QueueTimeout()
	if len(override) > 0 && override[0] != nil {
		queueTimeout = *override[0]
	}
	if isAPITracing(acquireCtx) || trace.SpanFromContext(acquireCtx).IsRecording() {
		tracer := otel.Tracer("graphdb/http")
		prefix := apiTracePrefix(acquireCtx, "graphdb.commit")
		acquireCtx, acquireSpan = tracer.Start(acquireCtx, prefix+".write_admission.acquire", trace.WithAttributes(
			attribute.String("graphdb.tenant", tenantID),
			attribute.Int64("graphdb.write_admission.queue_timeout_ms", queueTimeout.Milliseconds()),
			attribute.Bool("graphdb.write_admission.queue_timeout_overridden", len(override) > 0 && override[0] != nil),
		))
	}
	lease, waited, err := s.WriteAdmission.acquireFor(acquireCtx, tenantID, queueTimeout, walPressure)
	if acquireSpan != nil {
		acquireSpan.SetAttributes(attribute.Int64("graphdb.write_admission.wait_ms", waited.Milliseconds()))
	}
	if err != nil {
		if r.Context().Err() != nil {
			if acquireSpan != nil {
				acquireSpan.SetAttributes(attribute.String("graphdb.write_admission.result", "canceled"))
			}
			endHTTPSpan(acquireSpan, r.Context().Err())
			s.obs().Metrics.RecordWriteAdmissionQueue(tenantID, "canceled", waited)
			writeRequestError(w, r.Context().Err())
			return writeAdmissionLease{}, waited, r.Context().Err()
		}
		if acquireSpan != nil {
			acquireSpan.SetAttributes(attribute.String("graphdb.write_admission.result", "rejected"))
		}
		endHTTPSpan(acquireSpan, err)
		s.obs().Metrics.RecordWriteAdmissionQueue(tenantID, "rejected", waited)
		s.writeBackpressure(acquireCtx, w, tenantID, &storage.BackpressureError{
			Reasons: []storage.BackpressureReason{{
				Code:    "write_admission_queue_timeout",
				Current: float64(waited.Milliseconds()), Threshold: float64(queueTimeout.Milliseconds()),
				Message: "write admission queue timeout",
			}},
			RetryAfter: retryAfterFromStore(s.Store),
		})
		return writeAdmissionLease{}, waited, err
	}
	if acquireSpan != nil {
		acquireSpan.SetAttributes(attribute.String("graphdb.write_admission.result", "accepted"))
	}
	endHTTPSpan(acquireSpan, nil)
	s.obs().Metrics.RecordWriteAdmissionQueue(tenantID, "accepted", waited)

	return lease, waited, nil
}

const writeQueueTimeoutParameter = "write_queue_timeout_ms"

func writeQueueTimeoutFromRequest(r *http.Request) (*time.Duration, error) {
	return optionalMillisecondsDurationFromRequest(r, writeQueueTimeoutParameter)
}
