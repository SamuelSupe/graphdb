package observability

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
)

func TestIndexHealthCheckStopsQuietlyWhenContextIsCanceled(t *testing.T) {
	var out bytes.Buffer
	obs := New(&out, 0)
	obs.RegisterTenant("tenant-a")
	obs.RegisterTenant("tenant-b")
	obs.RegisterTenant("tenant-c")

	ctx, cancel := context.WithCancel(context.Background())
	calls := 0
	obs.checkKnownTenantIndexes(ctx, func(context.Context, string) (string, int, error) {
		calls++
		cancel()
		return "error", 1, context.Canceled
	})

	if calls != 1 {
		t.Fatalf("health checks = %d, want 1", calls)
	}
	if out.Len() != 0 {
		t.Fatalf("unexpected shutdown log: %s", out.String())
	}
	if metrics := string(obs.Metrics.SnapshotPrometheus()); strings.Contains(metrics, `graphdb_index_health_checks_total{tenant=`) {
		t.Fatalf("unexpected shutdown health metric:\n%s", metrics)
	}
}

func TestIndexHealthCheckStillReportsOperationalErrors(t *testing.T) {
	var out bytes.Buffer
	obs := New(&out, 0)
	obs.RegisterTenant("tenant-a")

	obs.checkKnownTenantIndexes(context.Background(), func(context.Context, string) (string, int, error) {
		return "error", 1, errors.New("object store unavailable")
	})

	if !strings.Contains(out.String(), `"event":"index_health_check_failed"`) {
		t.Fatalf("missing health check error log: %s", out.String())
	}
	metrics := string(obs.Metrics.SnapshotPrometheus())
	if !strings.Contains(metrics, `graphdb_index_health_checks_total{tenant="tenant-a",status="error"} 1`) {
		t.Fatalf("missing health check error metric:\n%s", metrics)
	}
}
