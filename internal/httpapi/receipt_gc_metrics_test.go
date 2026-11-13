package httpapi

import (
	"net/http"
	"strings"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/storage"
)

func TestHTTPReceiptGCGlobalPolicyMetrics(t *testing.T) {
	disabled := false
	for _, tc := range []struct {
		enabled              *bool
		age                  time.Duration
		enabledLine, ageLine string
	}{
		{nil, 0, "graphdb_ingest_receipt_gc_enabled 1", "graphdb_ingest_receipt_gc_retention_seconds 129600"},
		{&disabled, 72 * time.Hour, "graphdb_ingest_receipt_gc_enabled 0", "graphdb_ingest_receipt_gc_retention_seconds 259200"},
	} {
		s := &Server{Store: storage.NewTenantStore(storage.NewMemoryStore(), "test"), Mode: "all", IngestReceiptGCEnabled: tc.enabled, IngestReceiptMaxAge: tc.age}
		response := serveJSON(s.Handler(), http.MethodGet, "/v1/metrics", "", nil)
		if response.Code != http.StatusOK || !strings.Contains(response.Body.String(), tc.enabledLine+"\n") || !strings.Contains(response.Body.String(), tc.ageLine+"\n") {
			t.Fatalf("policy metrics: %d %s", response.Code, response.Body)
		}
		// Runtime uses the same policy exposed by the endpoint.
		r := s.maintenanceRuntime()
		if r.IngestReceiptGCEnabled != tc.enabled || r.IngestReceiptMaxAge != tc.age {
			t.Fatal("runtime policy differs from exposed configuration")
		}
	}
}
