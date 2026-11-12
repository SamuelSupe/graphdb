package httpapi

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/storage"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

func (s *Server) enterWrite(w http.ResponseWriter, r *http.Request, tenantID string, override ...*time.Duration) (func(), bool) {
	lease, ok := s.enterWriteLease(w, r, tenantID, override...)
	return lease.release, ok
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
	tracer := otel.Tracer("graphdb/http")
	prefix := apiTracePrefix(r.Context(), "graphdb.commit")

	checkCtx, checkSpan := tracer.Start(r.Context(), prefix+".check_backpressure", trace.WithAttributes(
		attribute.String("graphdb.tenant", tenantID),
		attribute.Int64("graphdb.write_admission.wait_ms", waited.Milliseconds()),
	))
	if err := s.Store.CheckWriteBackpressure(checkCtx, tenantID); err != nil {
		enterErr = err
		endHTTPSpan(checkSpan, err)
		lease.release()
		if s.writeBackpressureIfNeeded(checkCtx, w, tenantID, err) {
			return writeAdmissionLease{}, false
		}
		writeError(w, http.StatusBadRequest, err.Error())
		return writeAdmissionLease{}, false
	}
	endHTTPSpan(checkSpan, nil)
	return lease, true
}

// acquireWriteSlot bounds request decoding and execution without imposing graph
// publication pressure on durable WAL acceptance.
func (s *Server) acquireWriteSlot(w http.ResponseWriter, r *http.Request, tenantID string, override ...*time.Duration) (func(), time.Duration, error) {
	lease, waited, err := s.acquireWriteLease(w, r, tenantID, override...)
	return lease.release, waited, err
}

func (s *Server) acquireWriteLease(w http.ResponseWriter, r *http.Request, tenantID string, override ...*time.Duration) (writeAdmissionLease, time.Duration, error) {
	tracer := otel.Tracer("graphdb/http")
	prefix := apiTracePrefix(r.Context(), "graphdb.commit")
	acquireCtx, acquireSpan := tracer.Start(r.Context(), prefix+".write_admission.acquire", trace.WithAttributes(attribute.String("graphdb.tenant", tenantID)))
	queueTimeout := s.WriteAdmission.QueueTimeout()
	if len(override) > 0 && override[0] != nil {
		queueTimeout = *override[0]
	}
	acquireSpan.SetAttributes(attribute.Int64("graphdb.write_admission.queue_timeout_ms", queueTimeout.Milliseconds()), attribute.Bool("graphdb.write_admission.queue_timeout_overridden", len(override) > 0 && override[0] != nil))
	lease, waited, err := s.WriteAdmission.acquireLease(acquireCtx, tenantID, queueTimeout)
	acquireSpan.SetAttributes(attribute.Int64("graphdb.write_admission.wait_ms", waited.Milliseconds()))
	if err != nil {
		acquireSpan.SetAttributes(attribute.String("graphdb.write_admission.result", "rejected"))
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
	acquireSpan.SetAttributes(attribute.String("graphdb.write_admission.result", "accepted"))
	endHTTPSpan(acquireSpan, nil)
	s.obs().Metrics.RecordWriteAdmissionQueue(tenantID, "accepted", waited)

	return lease, waited, nil
}

func (s *Server) enterMaintenance(w http.ResponseWriter, tenantID string) (func(), bool) {
	_, release, ok := s.enterMaintenanceContext(w, context.Background(), tenantID)
	return release, ok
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
	for _, reason := range reasons {
		switch reason.Code {
		case "tenant_entity_quota_exceeded", "tenant_edge_quota_exceeded":
			return ErrorCodeQuotaExceeded, false
		case "object_store_latency_high", "object_store_errors_high", "object_store_unavailable":
			return ErrorCodeObjectStoreUnavailable, true
		case "manifest_cas_conflicts_high":
			return ErrorCodeManifestCASConflict, true
		case "index_rebuild_running":
			return ErrorCodeIndexRebuildRunning, true
		case "gc_running":
			return ErrorCodeMaintenanceTaskRunning, true
		case "commit_tail_too_long":
			return ErrorCodeCommitTailTooLong, false
		case "tenant_object_count_high", "tenant_bytes_high":
			return ErrorCodeWriteBackpressure, true
		case "write_admission_queue_timeout":
			return ErrorCodeWriteAdmissionTimeout, true
		}
	}
	return ErrorCodeWriteBackpressure, true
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

const writeQueueTimeoutParameter = "write_queue_timeout_ms"

func writeQueueTimeoutFromRequest(r *http.Request) (*time.Duration, error) {
	return optionalMillisecondsDurationFromRequest(r, writeQueueTimeoutParameter)
}
