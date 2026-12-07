package observability

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"
)

func TestCheckKnownTenantIndexesIgnoresContextCancellation(t *testing.T) {
	var logs bytes.Buffer
	obs := New(&logs, time.Second)
	obs.RegisterTenant("tenant-a")
	ctx, cancel := context.WithCancel(context.Background())

	obs.checkKnownTenantIndexes(ctx, func(ctx context.Context, tenantID string) (string, int, error) {
		cancel()
		return "", 0, context.Canceled
	})

	if strings.Contains(logs.String(), "index_health_check_failed") {
		t.Fatalf("expected canceled index check not to log error, got: %s", logs.String())
	}
	metrics := string(obs.Metrics.SnapshotPrometheus())
	if strings.Contains(metrics, `status="error"`) {
		t.Fatalf("expected canceled index check not to record error status, got: %s", metrics)
	}
}
