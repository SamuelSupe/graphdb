package httpapi

import (
	"io"
	"math"
	"net/http"
	"strconv"
	"strings"

	"github.com/SamuelSupe/graphdb/v3/internal/observability"
	"github.com/SamuelSupe/graphdb/v3/internal/storage"
)

func (s *Server) opsShadowDRProbe(w http.ResponseWriter, r *http.Request) {
	opts := storage.ShadowDRProbeOptions{}
	if raw := strings.TrimSpace(r.URL.Query().Get("ignore_coord_snapshots")); raw != "" {
		v, err := strconv.ParseBool(raw)
		if err != nil {
			writeError(w, http.StatusBadRequest, "ignore_coord_snapshots must be a boolean")
			return
		}
		opts.IgnoreCoordSnapshots = v
	}
	if raw := strings.TrimSpace(r.URL.Query().Get("max_version_lag")); raw != "" {
		v, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || v < 0 {
			writeError(w, http.StatusBadRequest, "max_version_lag must be a non-negative integer")
			return
		}
		opts.MaxVersionLag = v
	}
	if raw := strings.TrimSpace(r.URL.Query().Get("max_time_lag_seconds")); raw != "" {
		v, err := strconv.ParseFloat(raw, 64)
		if err != nil || math.IsNaN(v) || math.IsInf(v, 0) || v < 0 {
			writeError(w, http.StatusBadRequest, "max_time_lag_seconds must be a non-negative number")
			return
		}
		opts.MaxTimeLagSeconds = v
	}
	report, err := s.Store.RunShadowDRProbe(r.Context(), opts)
	if err != nil {
		writeStorageError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, report)
}

func (s *Server) opsCostAndLeaseReport(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.Store.CostAndLeaseReport())
}

func (s *Server) writeOpsObservabilityMetrics(w io.Writer) {
	if s.Store == nil {
		return
	}
	if dr := s.Store.LastShadowDRProbe(); dr != nil {
		healthy := 0.0
		if dr.Healthy {
			healthy = 1.0
		}
		observability.WriteScalar(w, "graphdb_dr_probe_healthy", "Latest Shadow DR probe reported all tenants recoverable within RPO.", "gauge", healthy)
		observability.WriteScalar(w, "graphdb_dr_probe_intact_ratio", "Fraction of active tenants recoverable in latest Shadow DR probe.", "gauge", dr.IntactRatio)
		observability.WriteScalar(w, "graphdb_dr_probe_rpo_version_lag_max", "Maximum version lag observed in latest Shadow DR probe.", "gauge", float64(dr.RPOVersionLagMax))
		observability.WriteScalar(w, "graphdb_dr_probe_rpo_time_lag_seconds", "Maximum timestamp RPO lag in seconds observed in latest Shadow DR probe.", "gauge", dr.RPOTimeLagSecondsMax)
	}
	cost := s.Store.CostAndLeaseReport()
	observability.WriteScalar(w, "graphdb_s3_cost_api_ops_total", "Total object-storage API operations tracked across tenants.", "counter", float64(cost.Totals.TotalAPIOps))
	observability.WriteScalar(w, "graphdb_s3_cost_bytes_read_total", "Total object-storage bytes read tracked across tenants.", "counter", float64(cost.Totals.BytesRead))
	observability.WriteScalar(w, "graphdb_s3_cost_bytes_written_total", "Total object-storage bytes written tracked across tenants.", "counter", float64(cost.Totals.BytesWritten))
	observability.WriteScalar(w, "graphdb_writer_lease_handovers_total", "Total writer lease ownership handovers observed.", "counter", float64(cost.Totals.LeaseHandovers))
	observability.WriteScalar(w, "graphdb_writer_lease_conflicts_total", "Total writer lease ErrLeaseHeld conflicts observed.", "counter", float64(cost.Totals.LeaseConflicts))
	observability.WriteScalar(w, "graphdb_writer_lease_thrashing_tenants", "Number of tenants currently flagged for writer lease thrashing.", "gauge", float64(len(cost.ThrashingTenants)))
	observability.WriteScalar(w, "graphdb_out_of_core_commits_total", "Total commits executed via out-of-core large-tenant write path.", "counter", float64(cost.WriteCache.OutOfCoreCommits))
	if cost.BlockCache != nil {
		observability.WriteScalar(w, "graphdb_block_cache_mem_hits_total", "Unified immutable block cache RAM hits.", "counter", float64(cost.BlockCache.MemHits))
		observability.WriteScalar(w, "graphdb_block_cache_disk_hits_total", "Unified immutable block cache local disk hits.", "counter", float64(cost.BlockCache.DiskHits))
		observability.WriteScalar(w, "graphdb_block_cache_misses_total", "Unified immutable block cache misses.", "counter", float64(cost.BlockCache.Misses))
	}
}
