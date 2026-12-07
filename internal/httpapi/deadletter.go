package httpapi

import (
	"net/http"
	"strconv"

	"gitlab.jiagouyun.com/guance/graphdb/internal/storage"
)

func (s *Server) listDeadLetters(w http.ResponseWriter, r *http.Request) {
	tenantID, source, ok := deadLetterPath(w, r, false)
	if !ok {
		return
	}
	limit, ok := replayLimitFromRequest(w, r)
	if !ok {
		return
	}
	release, ok := s.enterRead(w, r, tenantID)
	if !ok {
		return
	}
	defer release()
	items, err := s.Store.ListDeadLetters(r.Context(), tenantID, source)
	if err != nil {
		writeStorageError(w, err)
		return
	}
	if limit > 0 && len(items) > limit {
		items = items[:limit]
	}
	writeJSON(w, http.StatusOK, map[string]any{"deadletters": items})
}

func (s *Server) replayDeadLetters(w http.ResponseWriter, r *http.Request) {
	if !s.writeAllowed() {
		writeError(w, http.StatusMethodNotAllowed, "deadletter replay is disabled in reader mode")
		return
	}
	tenantID, source, ok := deadLetterPath(w, r, true)
	if !ok {
		return
	}
	writeMetrics := s.startWriteRequestMetrics(tenantID, "deadletter_replay")
	defer writeMetrics.finish()
	limit, ok := replayLimitFromRequest(w, r)
	if !ok {
		return
	}
	release, ok := s.enterWrite(w, r, tenantID)
	if !ok {
		return
	}
	defer release()
	writeCtx, cancel := s.writeExecutionContext(r.Context())
	defer cancel()
	report, err := s.Store.ReplayDeadLetters(writeCtx, tenantID, source, limit)
	writeMetrics.setPayload(deadLetterReplayMutationCount(report), report.Replayed)
	if err != nil {
		if replayReportChangedData(report) {
			s.invalidate(tenantID)
		}
		s.auditError(r.Context(), "deadletter_replay_failed", tenantID, err, map[string]any{"source": source, "limit": limit})
		writeStorageError(w, err)
		return
	}
	if replayReportChangedData(report) {
		s.invalidate(tenantID)
	}
	s.auditInfo(r.Context(), "deadletter_replay_completed", tenantID, map[string]any{
		"source": source, "limit": limit, "replayed": report.Replayed, "resolved": report.Resolved, "failed": report.Failed,
	})
	writeMetrics.succeed()
	writeJSON(w, http.StatusOK, report)
}

func replayReportChangedData(report storage.ReplayReport) bool {
	for _, result := range report.Results {
		if result.Version > 0 && result.Applied > 0 && !result.Skipped {
			return true
		}
	}
	return false
}

func replayLimitFromRequest(w http.ResponseWriter, r *http.Request) (int, bool) {
	raw := r.URL.Query().Get("limit")
	if raw == "" {
		return 0, true
	}
	limit, err := strconv.Atoi(raw)
	if err != nil || limit < 0 {
		writeError(w, http.StatusBadRequest, "limit must be a non-negative integer")
		return 0, false
	}
	return limit, true
}

func deadLetterPath(w http.ResponseWriter, r *http.Request, replay bool) (string, string, bool) {
	tenantID, ok := tenantFromRequest(w, r)
	if !ok {
		return "", "", false
	}
	if replay {
		parts, err := escapedPathParts(r, "/v1/ingest/deadletters/", 2)
		if err != nil || len(parts) != 2 || parts[0] == "" || parts[1] != "replay" {
			writeError(w, http.StatusBadRequest, "deadletter replay path must be /v1/ingest/deadletters/{source}/replay")
			return "", "", false
		}
		return tenantID, parts[0], true
	}
	parts, err := escapedPathParts(r, "/v1/ingest/deadletters/", 1)
	if err != nil || len(parts) != 1 || parts[0] == "" {
		writeError(w, http.StatusBadRequest, "deadletter path must be /v1/ingest/deadletters/{source}")
		return "", "", false
	}
	return tenantID, parts[0], true
}
