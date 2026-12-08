package observability

import (
	"strings"
	"testing"
)

func TestWALStorageGrowthMetricsPrometheus(t *testing.T) {
	m := NewMetrics()
	m.RecordIngestWALState(0, 120, 20, 20)
	m.RecordIngestWALStorageState(3, 100, 20)
	m.RecordIngestWALPrune("error", 1, 50)
	m.RecordIngestWALPrune("ok", 2, 70)
	body := string(m.SnapshotPrometheus())
	for _, want := range []string{
		"graphdb_ingest_wal_disk_bytes 120\n",
		"graphdb_ingest_wal_segments 3\n",
		"graphdb_ingest_wal_segment_bytes 100\n",
		"graphdb_ingest_wal_checkpoint_bytes 20\n",
		`graphdb_ingest_wal_prune_total{status="error"} 1`,
		`graphdb_ingest_wal_prune_total{status="ok"} 1`,
		"graphdb_ingest_wal_pruned_bytes_total 120\n",
		"graphdb_ingest_wal_pruned_segments_total 3\n",
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("missing %q in metrics:\n%s", want, body)
		}
	}
}
