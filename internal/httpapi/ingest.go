package httpapi

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"strings"

	"go.opentelemetry.io/otel/attribute"

	"gitlab.jiagouyun.com/guance/graphdb/internal/storage"
)

func (s *Server) ingest(w http.ResponseWriter, r *http.Request) {
	if s.ingestNoopRequest(r) {
		setAPITraceAttributes(r.Context(),
			attribute.Bool("graphdb.ingest.noop", true),
			attribute.String("graphdb.ingest.result", "noop"),
		)
		writeJSON(w, http.StatusOK, storage.IngestResult{
			Skipped:    true,
			SkipReason: storage.IngestSkipReasonNoop,
		})
		return
	}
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
	mode := "direct"
	if s.IngestService != nil {
		mode = "wal"
	}
	setAPITraceAttributes(r.Context(), append(ingestRequestTraceAttributes(request), attribute.String("graphdb.ingest.mode", mode), attribute.Bool("graphdb.ingest.wait_committed_requested", preferCommitted(r.Header.Get("Prefer"))))...)
	if s.IngestService != nil {
		// The WAL owns publication admission. Release the HTTP slot before
		// an optional wait=committed response holds the connection open.
		s.acceptWALIngest(w, r, tenantID, request, releaseOnce)
		return
	}
	writeMetrics := s.startWriteRequestMetrics(tenantID, "ingest")
	defer writeMetrics.finish()
	writeMetrics.setPayload(ingestMutationCount(request), len(request.Items))
	writeCtx, cancel := s.writeExecutionContext(r.Context())
	defer cancel()
	directCtx, directSpan := startAPIPhase(writeCtx, "direct_commit", attribute.String("graphdb.tenant", tenantID), attribute.Int("graphdb.ingest.items", len(request.Items)))
	result, err := s.Store.Ingest(directCtx, tenantID, request)
	if directSpan != nil {
		directSpan.SetAttributes(ingestResultTraceAttributes(result)...)
	}
	endHTTPSpan(directSpan, err)
	if err != nil {
		if s.writeBackpressureIfNeeded(r.Context(), w, tenantID, err) {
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
			s.auditError(r.Context(), "ingest_timeout", tenantID, err, map[string]any{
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
			s.auditError(r.Context(), "ingest_metadata_failed", tenantID, err, map[string]any{
				"source": request.Source, "collector_id": request.CollectorID, "batch_id": result.BatchID,
			})
			writeError(w, http.StatusInternalServerError, "internal storage error")
			return
		}
		s.auditError(r.Context(), "ingest_failed", tenantID, err, map[string]any{
			"source": request.Source, "collector_id": request.CollectorID, "batch_id": request.BatchID,
		})
		writeStorageError(w, err)
		return
	}
	writeMetrics.succeed()
	s.writeCompletedIngest(w, r, tenantID, request, result)
}

func (s *Server) acceptWALIngest(w http.ResponseWriter, r *http.Request, tenantID string, request storage.IngestRequest, release func()) {
	acceptCtx, acceptSpan := startAPIPhase(r.Context(), "accept_wal")
	accepted, err := s.IngestService.Accept(acceptCtx, tenantID, request)
	if acceptSpan != nil {
		acceptSpan.SetAttributes(attribute.String("graphdb.ingest.accepted_state", accepted.State), attribute.String("graphdb.ingest.durability", accepted.Durability))
	}
	endHTTPSpan(acceptSpan, err)
	release()
	if err != nil {
		if s.writeBackpressureIfNeeded(r.Context(), w, tenantID, err) {
			return
		}
		switch {
		case errors.Is(err, storage.ErrIngestQueueFull), errors.Is(err, storage.ErrIngestWALFull):
			s.writeBackpressure(r.Context(), w, tenantID, &storage.BackpressureError{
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
	setAPITraceAttributes(r.Context(), attribute.String("graphdb.ingest.accepted_state", accepted.State), attribute.String("graphdb.ingest.durability", accepted.Durability))
	if preferCommitted(r.Header.Get("Prefer")) {
		w.Header().Set("Preference-Applied", "wait=committed")
		waitCtx, cancel := s.writeExecutionContext(r.Context())
		defer cancel()
		waitCtx, waitSpan := startAPIPhase(waitCtx, "wait_committed")
		result, waitErr := s.IngestService.WaitCommitted(waitCtx, accepted)
		if waitSpan != nil {
			waitSpan.SetAttributes(ingestResultTraceAttributes(result)...)
		}
		endHTTPSpan(waitSpan, waitErr)
		if waitErr != nil {
			if waitCtx.Err() != nil {
				writeRequestError(w, waitCtx.Err())
				return
			}
			writeStorageError(w, waitErr)
			return
		}
		s.writeCompletedIngest(w, r, tenantID, request, result)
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

func (s *Server) writeCompletedIngest(w http.ResponseWriter, r *http.Request, tenantID string, request storage.IngestRequest, result storage.IngestResult) {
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
	s.auditInfo(r.Context(), "ingest_completed", tenantID, map[string]any{
		"source": request.Source, "collector_id": request.CollectorID, "batch_id": result.BatchID,
		"applied": result.Applied, "failed": result.Failed, "suppressed": result.Suppressed, "skipped": result.Skipped, "skip_reason": result.SkipReason,
	})
	setAPITraceAttributes(r.Context(), ingestResultTraceAttributes(result)...)
	setAPITraceAttributes(r.Context(), attribute.String("graphdb.ingest.response_mode", "committed"))
	writeTracedIngestResult(w, r, result)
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

func writeTracedIngestResult(w http.ResponseWriter, r *http.Request, result storage.IngestResult) {
	_, span := startAPIPhase(r.Context(), "encode_response")
	recorder := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
	WriteIngestResult(recorder, result)
	if span != nil {
		span.SetAttributes(attribute.Int("http.response.status_code", recorder.status))
	}
	endHTTPSpan(span, nil)
}

func (s *Server) ingestNoopRequest(r *http.Request) bool {
	return s.CommitNoop && r.Method == http.MethodPost && r.URL.Path == "/v1/ingest/batches"
}

func ingestRequestTraceAttributes(request storage.IngestRequest) []attribute.KeyValue {
	attrs := []attribute.KeyValue{
		attribute.String("graphdb.ingest.source", request.Source),
		attribute.Int("graphdb.ingest.items", len(request.Items)),
		attribute.Bool("graphdb.ingest.full_sync", request.FullSync),
		attribute.Bool("graphdb.ingest.batch_id_present", request.BatchID != ""),
		attribute.Bool("graphdb.ingest.idempotency_key_present", request.IdempotencyKey != ""),
	}
	var entities, edges, deleteEntities, deleteEdges, relationTypes, ciTypes int
	for _, item := range request.Items {
		switch {
		case item.Entity != nil:
			entities++
		case item.Edge != nil:
			edges++
		case item.DeleteEntity != nil:
			deleteEntities++
		case item.DeleteEdge != nil:
			deleteEdges++
		case item.Relation != nil:
			relationTypes++
		case item.CIType != nil:
			ciTypes++
		}
	}
	return append(attrs,
		attribute.Int("graphdb.ingest.entities", entities),
		attribute.Int("graphdb.ingest.edges", edges),
		attribute.Int("graphdb.ingest.delete_entities", deleteEntities),
		attribute.Int("graphdb.ingest.delete_edges", deleteEdges),
		attribute.Int("graphdb.ingest.relation_types", relationTypes),
		attribute.Int("graphdb.ingest.ci_types", ciTypes),
	)
}

func ingestResultTraceAttributes(result storage.IngestResult) []attribute.KeyValue {
	return []attribute.KeyValue{
		attribute.Int64("graphdb.ingest.result.version", result.Version),
		attribute.Int("graphdb.ingest.result.applied", result.Applied),
		attribute.Int("graphdb.ingest.result.failed", result.Failed),
		attribute.Int("graphdb.ingest.result.suppressed", result.Suppressed),
		attribute.Bool("graphdb.ingest.result.skipped", result.Skipped),
		attribute.String("graphdb.ingest.result.skip_reason", result.SkipReason),
	}
}
