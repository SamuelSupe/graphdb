package graphdb

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestClientIngestIncludesLastErrorWhenResultNil(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodPost && r.URL.Path == "/v1/ingest/batches" {
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(IngestAcceptance{
				BatchID:     "b1",
				Source:      "src",
				CollectorID: "col",
				State:       "accepted",
				StatusURL:   "/v1/ingest/batches/src/col/b1",
			})
			return
		}
		_ = json.NewEncoder(w).Encode(IngestBatchStatus{
			BatchID:   "b1",
			State:     "failed",
			LastError: "backend disk full",
		})
	}))
	defer srv.Close()

	client, err := NewClient(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	_, err = client.Ingest(context.Background(), IngestRequest{Source: "src", CollectorID: "col", BatchID: "b1"})
	if err == nil || !strings.Contains(err.Error(), "backend disk full") {
		t.Fatalf("expected error containing LastError, got %v", err)
	}
}
