package httpapi

import (
	"bytes"
	"io"
	"mime"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"gitlab.jiagouyun.com/guance/graphdb/internal/storage"
)

func (s *Server) startImport(w http.ResponseWriter, r *http.Request) {
	if !s.writeAllowed() {
		writeError(w, http.StatusMethodNotAllowed, "imports are disabled in reader mode")
		return
	}
	tenantID, ok := tenantFromRequest(w, r)
	if !ok {
		return
	}
	release, ok := s.enterWrite(w, r, tenantID, nil)
	if !ok {
		return
	}
	defer release()
	query := r.URL.Query()
	format, err := importFormat(r, query)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	batchSize, err := importBatchSize(query.Get("batch_size"))
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	body := r.Body
	if body == nil {
		body = http.NoBody
	}
	r.Body = http.MaxBytesReader(w, body, maxWriteRequestBytes)
	var buf bytes.Buffer
	if r.ContentLength > 0 {
		const maxImportPreallocBytes = 1 << 20
		buf.Grow(int(min(r.ContentLength, maxImportPreallocBytes)))
	}
	_, err = io.Copy(&buf, r.Body)
	if err != nil {
		writeDecodeError(w, r, err)
		return
	}
	data := buf.Bytes()
	writeCtx, cancel := s.writeExecutionContext(r.Context())
	defer cancel()
	task, err := s.Store.StartImport(writeCtx, tenantID, data, storage.ImportOptions{
		Format: format, Source: query.Get("source"), CollectorID: query.Get("collector_id"),
		BatchSize: batchSize, OnError: query.Get("on_error"),
	})
	if err != nil {
		if s.writeBackpressureIfNeeded(r.Context(), w, tenantID, err) {
			return
		}
		s.auditError(r.Context(), "import_start_failed", tenantID, err, map[string]any{"format": format})
		writeStorageError(w, err)
		return
	}
	s.auditInfo(r.Context(), "import_started", tenantID, map[string]any{"task_id": task.ID, "format": format})
	w.Header().Set("Location", "/v1/tasks/"+task.ID)
	writeJSON(w, http.StatusAccepted, task)
}

func importFormat(r *http.Request, query url.Values) (string, error) {
	if format := strings.TrimSpace(query.Get("format")); format != "" {
		return format, nil
	}
	mediaType, _, _ := mime.ParseMediaType(r.Header.Get("Content-Type"))
	switch strings.ToLower(mediaType) {
	case "application/x-ndjson", "application/ndjson", "application/jsonl":
		return "jsonl", nil
	case "text/csv", "application/csv":
		return "csv", nil
	default:
		return "", traceError("import format is required when Content-Type is not JSONL or CSV")
	}
}

func importBatchSize(value string) (int, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0, nil
	}
	batchSize, err := strconv.Atoi(value)
	if err != nil || batchSize < 1 {
		return 0, traceError("batch_size must be a positive integer")
	}
	return batchSize, nil
}
