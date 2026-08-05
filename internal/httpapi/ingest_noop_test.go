package httpapi

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"gitlab.jiagouyun.com/guance/graphdb/internal/storage"
)

func TestHTTPDirectIngestNoopSkipsBusinessLogic(t *testing.T) {
	recorder := installSpanRecorder(t)
	server := &Server{
		Mode: "reader",
		AsyncCommitConfig: AsyncCommitConfig{
			Noop: true,
		},
	}
	request := httptest.NewRequest(http.MethodPost, "/v1/ingest/batches", strings.NewReader("{not-json"))
	response := httptest.NewRecorder()

	server.Handler().ServeHTTP(response, request)

	if response.Code != http.StatusOK {
		t.Fatalf("no-op direct ingest = %d body=%s", response.Code, response.Body.String())
	}
	var result storage.IngestResult
	if err := json.Unmarshal(response.Body.Bytes(), &result); err != nil {
		t.Fatalf("decode no-op response: %v", err)
	}
	if !result.Skipped || result.SkipReason != storage.IngestSkipReasonNoop || result.Applied != 0 || result.Failed != 0 {
		t.Fatalf("no-op result = %#v", result)
	}

	top := requireRecordedSpan(t, recorder.Ended(), "graphdb.ingest.http")
	assertSpanAttribute(t, top, "graphdb.ingest.noop", true)
	assertSpanAttribute(t, top, "graphdb.ingest.result", "noop")
}

func TestHTTPIngestNoopAlsoBypassesWALMode(t *testing.T) {
	server := &Server{
		Mode:          "reader",
		IngestService: &storage.IngestService{},
		AsyncCommitConfig: AsyncCommitConfig{
			Noop: true,
		},
	}
	request := httptest.NewRequest(http.MethodPost, "/v1/ingest/batches", strings.NewReader("{not-json"))
	response := httptest.NewRecorder()

	server.Handler().ServeHTTP(response, request)

	if response.Code != http.StatusOK {
		t.Fatalf("WAL ingest with no-op enabled = %d body=%s", response.Code, response.Body.String())
	}
	var result storage.IngestResult
	if err := json.Unmarshal(response.Body.Bytes(), &result); err != nil {
		t.Fatalf("decode WAL no-op response: %v", err)
	}
	if !result.Skipped || result.SkipReason != storage.IngestSkipReasonNoop {
		t.Fatalf("WAL no-op result = %#v", result)
	}
}
