package graphdb

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestQueryStreamCloseDoesNotWaitForResponseEOF(t *testing.T) {
	handlerDone := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(handlerDone)
		w.Header().Set("Content-Type", "application/x-ndjson")
		fmt.Fprintln(w, `{"done":true}`)
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	}))
	defer server.Close()
	client, err := NewClient(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	stream, err := client.QueryStream(ctx, QueryRequest{Op: "match"})
	if err != nil {
		t.Fatal(err)
	}
	var terminal struct {
		Done bool `json:"done"`
	}
	if !stream.Next(&terminal) || !terminal.Done {
		t.Fatalf("missing terminal record: %v", stream.Err())
	}
	if err := stream.Close(); err != nil {
		t.Fatal(err)
	}
	if ctx.Err() != nil {
		t.Fatalf("Close waited for the request deadline: %v", ctx.Err())
	}
	select {
	case <-handlerDone:
	case <-ctx.Done():
		t.Fatal("closing the stream did not release the HTTP response")
	}
}

func TestWaitIngestDoesNotDeadlockOnConcurrentTimerAndCancel(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(IngestBatchStatus{
			BatchID: "b1",
			State:   "accepted",
		})
	}))
	defer srv.Close()

	client, err := NewClient(srv.URL)
	if err != nil {
		t.Fatal(err)
	}

	// Repeatedly race microsecond poll timers against immediate cancellation.
	// With Go 1.23+ timer semantics, `if !timer.Stop() { <-timer.C }` deadlocks.
	for range 25 {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Millisecond)
		_, err := client.WaitIngest(ctx, "/v1/ingest/batches/src/col/b1", &IngestWaitOptions{
			PollInterval: time.Microsecond,
		})
		cancel()
		if err == nil {
			t.Fatal("expected context error from WaitIngest")
		}
	}
}
