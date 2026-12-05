package httpapi

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"strings"

	"github.com/SamuelSupe/graphdb/v2/internal/storage"
)

func (s *Server) ingest(w http.ResponseWriter, r *http.Request) {
	if !s.writeAllowed() {
		writeError(w, http.StatusMethodNotAllowed, "ingest is disabled in reader mode")
		return
	}
	tenantID, ok := tenantFromRequest(w, r)
	if !ok {
		return
	}
	var release func()
	if s.IngestService != nil {
		var err error
		release, _, err = s.acquireWriteSlot(w, r, tenantID)
		if err != nil {
			return
		}
	} else {
		release, ok = s.enterWrite(w, r, tenantID)
		if !ok {
			return
		}
	}
	released := false
	releaseOnce := func() {
		if !released {
			released = true
			release()
		}
	}
	defer releaseOnce()
	var request storage.IngestRequest
	if !decodeJSONBody(w, r, &request, maxWriteRequestBytes) {
		return
	}
	if s.IngestService != nil {
		// The WAL owns publication admission. Release the HTTP slot before
		// an optional wait=committed response holds the connection open.
		s.acceptWALIngest(w, r, tenantID, request, releaseOnce)
		return
	}
	writeCtx, cancel := s.writeExecutionContext(r.Context())
	defer cancel()
	result, err := s.Store.Ingest(writeCtx, tenantID, request)
	if err != nil {
		if s.writeBackpressureIfNeeded(w, tenantID, err) {
			return
		}
		requestErr := writeCtx.Err()
		if requestErr == nil && errors.Is(err, context.DeadlineExceeded) {
			requestErr = err
		}
		if requestErr != nil {
			if ingestMayHaveChangedData(result) {
				s.invalidate(tenantID)
			}
			s.auditError("ingest_timeout", tenantID, err, map[string]any{
				"source": request.Source, "collector_id": request.CollectorID, "batch_id": result.BatchID,
			})
			if ingestMayHaveChangedData(result) &&
				strings.TrimSpace(request.IdempotencyKey) == "" &&
				strings.TrimSpace(request.BatchID) == "" {
				writeErrorDetail(w, http.StatusServiceUnavailable, ErrorCodeWriteOutcomeUnknown, "ingest timed out after data may have changed; check batch or tenant state before retrying", false, map[string]any{
					"batch_id": result.BatchID,
				})
				return
			}
			writeRequestError(w, requestErr)
			return
		}
		if ingestMayHaveChangedData(result) {
			s.invalidate(tenantID)
			s.auditError("ingest_metadata_failed", tenantID, err, map[string]any{
				"source": request.Source, "collector_id": request.CollectorID, "batch_id": result.BatchID,
			})
			writeError(w, http.StatusInternalServerError, "internal storage error")
			return
		}
		s.auditError("ingest_failed", tenantID, err, map[string]any{
			"source": request.Source, "collector_id": request.CollectorID, "batch_id": request.BatchID,
		})
		writeStorageError(w, err)
		return
	}
	s.writeCompletedIngest(w, tenantID, request, result)
}

func (s *Server) acceptWALIngest(w http.ResponseWriter, r *http.Request, tenantID string, request storage.IngestRequest, release func()) {
	accepted, err := s.IngestService.Accept(r.Context(), tenantID, request)
	release()
	if err != nil {
		if s.writeBackpressureIfNeeded(w, tenantID, err) {
			return
		}
		switch {
		case errors.Is(err, storage.ErrIngestQueueFull), errors.Is(err, storage.ErrIngestWALFull):
			s.writeBackpressure(w, tenantID, &storage.BackpressureError{
				Reasons: []storage.BackpressureReason{{
					Code:    "ingest_wal_queue_full",
					Message: "ingest WAL queue is full",
				}},
				RetryAfter: retryAfterFromStore(s.Store),
			})
		default:
			writeStorageError(w, err)
		}
		return
	}
	statusPath := ingestBatchStatusPath(accepted.Source, accepted.CollectorID, accepted.BatchID)
	w.Header().Set("Location", statusPath)
	if preferCommitted(r.Header.Get("Prefer")) {
		w.Header().Set("Preference-Applied", "wait=committed")
		waitCtx, cancel := s.writeExecutionContext(r.Context())
		defer cancel()
		result, waitErr := s.IngestService.WaitCommitted(waitCtx, accepted)
		if waitErr != nil {
			if waitCtx.Err() != nil {
				writeRequestError(w, waitCtx.Err())
				return
			}
			writeStorageError(w, waitErr)
			return
		}
		s.writeCompletedIngest(w, tenantID, request, result)
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]any{
		"writer_id":          accepted.WriterID,
		"batch_id":           accepted.BatchID,
		"source":             accepted.Source,
		"collector_id":       accepted.CollectorID,
		"state":              accepted.State,
		"durability":         accepted.Durability,
		"accepted_at":        accepted.AcceptedAt,
		"estimated_flush_at": accepted.EstimatedFlush,
		"status_url":         statusPath,
	})
}

func (s *Server) writeCompletedIngest(w http.ResponseWriter, tenantID string, request storage.IngestRequest, result storage.IngestResult) {
	if result.Version > 0 {
		s.obs().RegisterTenant(tenantID)
	}
	if result.Skipped {
		s.obs().Metrics.RecordIngestSkipped(tenantID, request.Source, result.SkipReason)
	}
	if result.Suppressed > 0 {
		s.obs().Metrics.RecordIngestSuppressed(tenantID, request.Source, result.Suppressed)
		s.recordIngestConflictResources(tenantID, result.Conflicts)
	}
	s.auditInfo("ingest_completed", tenantID, map[string]any{
		"source": request.Source, "collector_id": request.CollectorID, "batch_id": result.BatchID,
		"applied": result.Applied, "failed": result.Failed, "suppressed": result.Suppressed, "skipped": result.Skipped, "skip_reason": result.SkipReason,
	})
	WriteIngestResult(w, result)
}

// WriteIngestResult preserves the terminal ingest HTTP status and error detail
// contract for both local and replicated acceptance queues.
func WriteIngestResult(w http.ResponseWriter, result storage.IngestResult) {
	if result.Failed == 0 {
		writeJSON(w, http.StatusOK, result)
		return
	}
	status := http.StatusMultiStatus
	code := ErrorCode("")
	switch result.ErrorCode {
	case storage.IngestErrorVersionConflict:
		status = http.StatusConflict
		code = ErrorCodeVersionConflict
	case storage.IngestErrorPreconditionFailed:
		status = http.StatusPreconditionFailed
		code = ErrorCodePreconditionFailed
	case storage.IngestErrorAtomicValidation:
		status = http.StatusUnprocessableEntity
		code = ErrorCodeAtomicValidationFailed
	case storage.IngestErrorMutationBudget:
		status = http.StatusUnprocessableEntity
		code = ErrorCodeMutationBudget
	case storage.IngestErrorAtomicSuppressed:
		status = http.StatusConflict
		code = ErrorCodeAtomicSuppressed
	case storage.IngestErrorIdempotencyConflict:
		status = http.StatusConflict
		code = ErrorCodeIdempotencyConflict
	}
	if code == "" {
		writeJSON(w, status, result)
		return
	}
	message := "ingest request failed"
	if len(result.Conflicts) > 0 && result.Conflicts[len(result.Conflicts)-1].Message != "" {
		message = result.Conflicts[len(result.Conflicts)-1].Message
	} else if len(result.Failures) > 0 && result.Failures[0].Error != "" {
		message = result.Failures[0].Error
	}
	writeErrorDetail(w, status, code, message, false, result)
}

func (s *Server) ingestBatchStatus(w http.ResponseWriter, r *http.Request) {
	tenantID, ok := tenantFromRequest(w, r)
	if !ok {
		return
	}
	release, ok := s.enterRead(w, r, tenantID)
	if !ok {
		return
	}
	defer release()
	if strings.HasPrefix(r.URL.EscapedPath(), "/v1/ingest/writers/") {
		writeError(w, http.StatusNotImplemented, "writer-routed status is unsupported; use /v1/ingest/batches/{source}/{collector_id}/{batch_id}")
		return
	}
	prefix := "/v1/ingest/batches/"
	partCount := 3
	parts, err := escapedPathParts(r, prefix, partCount)
	if err != nil || len(parts) != partCount {
		writeError(w, http.StatusBadRequest, "batch status path must include source, collector_id, and batch_id")
		return
	}
	if parts[0] == "" || parts[1] == "" || parts[2] == "" {
		writeError(w, http.StatusBadRequest, "batch status path contains an empty identifier")
		return
	}
	if s.IngestService != nil {
		status, statusErr := s.IngestService.Status(r.Context(), tenantID, parts[0], parts[1], parts[2])
		if statusErr != nil {
			writeStorageError(w, statusErr)
			return
		}
		writeJSON(w, http.StatusOK, status)
		return
	}
	record, recordErr := s.Store.GetIngestBatch(r.Context(), tenantID, parts[0], parts[1], parts[2])
	if recordErr != nil {
		writeStorageError(w, recordErr)
		return
	}
	writeJSON(w, http.StatusOK, record)
}

func ingestBatchStatusPath(source string, collectorID string, batchID string) string {
	return "/v1/ingest/batches/" + url.PathEscape(source) + "/" + url.PathEscape(collectorID) + "/" + url.PathEscape(batchID)
}

func preferCommitted(value string) bool {
	for _, preference := range strings.Split(value, ",") {
		if strings.EqualFold(strings.TrimSpace(preference), "wait=committed") {
			return true
		}
	}
	return false
}

func (s *Server) recordIngestConflictResources(tenantID string, conflicts []storage.IngestConflict) {
	counts := map[string]int{}
	for _, conflict := range conflicts {
		resource := conflict.ResourceType
		if resource == "" {
			resource = "entity"
		}
		counts[resource]++
	}
	for resource, count := range counts {
		s.obs().Metrics.RecordSuppressed(tenantID, resource, count)
	}
}

func ingestMayHaveChangedData(result storage.IngestResult) bool {
	return result.BatchID != "" || result.Version > 0 || result.Applied > 0 || result.Failed > 0
}

func (s *Server) collectorStatus(w http.ResponseWriter, r *http.Request) {
	tenantID, ok := tenantFromRequest(w, r)
	if !ok {
		return
	}
	parts, err := escapedPathParts(r, "/v1/ingest/collectors/", 2)
	if err != nil || len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		writeError(w, http.StatusBadRequest, "collector status path must be /v1/ingest/collectors/{source}/{collector_id}")
		return
	}
	status, err := s.Store.GetCollectorStatus(r.Context(), tenantID, parts[0], parts[1])
	if err != nil {
		writeStorageError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, status)
}
