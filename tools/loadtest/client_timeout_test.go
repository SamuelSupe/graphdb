package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestHTTPTimeoutAppliesEvenWhenParentContextHasLongerDeadline(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(200 * time.Millisecond):
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"status":"ok"}`))
		case <-r.Context().Done():
		}
	}))
	defer srv.Close()

	// Parent context has a long deadline (like loadtest's -timeout flag), while
	// client has a short per-request -http-timeout.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	client := newClient(srv.URL, "bench", 30*time.Millisecond)
	start := time.Now()
	_, err := client.request(ctx, http.MethodGet, "/v1/health", nil, nil)
	if err == nil {
		t.Fatal("expected per-request timeout error, got nil")
	}
	if elapsed := time.Since(start); elapsed >= time.Second {
		t.Fatalf("request waited %s instead of enforcing 30ms http timeout", elapsed)
	}

	// rebuildIndexes should honor its dedicated maintenance timeout even when
	// it exceeds client.timeout.
	metrics := newRegistry()
	if err := client.rebuildIndexes(ctx, metrics, time.Second); err != nil {
		t.Fatalf("rebuildIndexes with longer maintenance timeout failed: %v", err)
	}
}
