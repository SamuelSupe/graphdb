package observability

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestTenantMetricCardinalityIsBoundedWithoutLosingCounts(t *testing.T) {
	m := NewMetrics()
	for i := range 2500 {
		m.RecordQuery(fmt.Sprintf("tenant-%d", i), "match", "error", time.Millisecond, false)
	}
	if len(m.queries) > 1025 {
		t.Fatalf("unbounded tenant series: %d", len(m.queries))
	}
	var count float64
	for _, n := range m.queries {
		count += n
	}
	if count != 2500 {
		t.Fatalf("lost operations during aggregation: %g", count)
	}
}

func TestWriteMetricsPrometheus(t *testing.T) {
	metrics := NewMetrics()
	metrics.RecordWriteRequest("tenant-a", "commit", "ok", 25*time.Millisecond)
	metrics.RecordWriteMutations("tenant-a", "commit", 200)
	metrics.RecordWriteBatchSize("tenant-a", "commit", 200)
	metrics.RecordObjectStoreWrite("tenant-a", "commit", "ok")

	body := string(metrics.SnapshotPrometheus())
	for _, want := range []string{
		`graphdb_write_requests_total{tenant="tenant-a",operation="commit",status="ok"} 1`,
		`graphdb_write_duration_seconds_count{tenant="tenant-a",operation="commit",status="ok"} 1`,
		`graphdb_write_mutations_total{tenant="tenant-a",operation="commit"} 200`,
		`graphdb_write_batch_size_sum{tenant="tenant-a",operation="commit"} 200`,
		`graphdb_write_batch_size_count{tenant="tenant-a",operation="commit"} 1`,
		`graphdb_object_writes_total{tenant="tenant-a",object_kind="commit",status="ok"} 1`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("metrics missing %q in:\n%s", want, body)
		}
	}
}

func TestWriteMetricsIgnoreUnknownPayloadSizes(t *testing.T) {
	metrics := NewMetrics()
	metrics.RecordWriteMutations("tenant-a", "ingest", -1)
	metrics.RecordWriteBatchSize("tenant-a", "ingest", -1)

	body := string(metrics.SnapshotPrometheus())
	if strings.Contains(body, `graphdb_write_mutations_total{tenant="tenant-a"`) {
		t.Fatalf("unexpected mutation sample in:\n%s", body)
	}
	if strings.Contains(body, `graphdb_write_batch_size_count{tenant="tenant-a"`) {
		t.Fatalf("unexpected batch sample in:\n%s", body)
	}
}

func TestQueryMetricsPreserveDistinctNeighborsAndWrapperOps(t *testing.T) {
	metrics := NewMetrics()
	for _, op := range []string{"neighbors_page", "neighbors_count", "explain", "profile"} {
		metrics.RecordQuery("tenant-a", op, "ok", time.Millisecond, false)
	}
	body := string(metrics.SnapshotPrometheus())
	for _, op := range []string{"neighbors_page", "neighbors_count", "explain", "profile"} {
		want := fmt.Sprintf(`graphdb_queries_total{tenant="tenant-a",op=%q,status="ok"} 1`, op)
		if !strings.Contains(body, want) {
			t.Fatalf("metrics missing %q in:\n%s", want, body)
		}
	}
	if strings.Contains(body, `op="invalid"`) {
		t.Fatalf("valid ops recorded as invalid in:\n%s", body)
	}
}
