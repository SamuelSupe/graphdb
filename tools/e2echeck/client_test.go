package main

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

func TestMaintenanceRetriesAdmissionRejection(t *testing.T) {
	for _, test := range []struct {
		name      string
		firstCode int
		errorCode string
		wantCalls int32
	}{
		{"busy before execution", http.StatusTooManyRequests, "maintenance_task_running", 2},
		{"unrelated backpressure", http.StatusTooManyRequests, "write_backpressure", 1},
		{"uncertain outcome", http.StatusGatewayTimeout, "write_outcome_unknown", 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if calls.Add(1) == 1 {
					w.Header().Set("Retry-After", "1")
					w.WriteHeader(test.firstCode)
					fmt.Fprintf(w, `{"code":%q}`, test.errorCode)
					return
				}
				fmt.Fprint(w, `{"version":7}`)
			}))
			defer server.Close()
			response, err := newClient(server.URL, "tenant-a").runMaintenance(t.Context(), "/v1/indexes/rebuild", nil)
			if calls.Load() != test.wantCalls || (err == nil) != (test.wantCalls == 2) {
				t.Fatalf("calls=%d status=%d err=%v", calls.Load(), response.status, err)
			}
		})
	}
}
