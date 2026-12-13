package httpapi

import (
	"context"
	"io"
	"net/http"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/buildinfo"
	"github.com/SamuelSupe/graphdb/v3/internal/observability"
	"github.com/SamuelSupe/graphdb/v3/internal/storage"
)

// Diagnostics are observations from this stateless process and its shared
// object-storage probe.
func (s *Server) diagnostics(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	backend := s.StorageBackend
	if backend == "" {
		backend = "object"
	}
	objectStore := s.Store.ObjectStoreStatus(ctx)
	report := map[string]any{
		"status":          "ok",
		"deployment":      "cloud-native-object-storage",
		"storage_backend": backend,
		"mode":            s.Mode,
		"checked_at":      time.Now().UTC(),
		"build":           buildinfo.Current(),
		"coordination":    s.Store.CachedCoordinatorStatus(),
		"object_store":    objectStore,
		"admission":       s.admissionObservations(),
		"queries_running": s.QueryRegistry.Count(),
	}
	problems := []string{}
	if !objectStore.Available {
		problems = append(problems, "object_store_unavailable")
	}
	if s.IngestService != nil {
		wal := s.IngestService.Readiness()
		report["ingest_wal"] = wal
		if !wal.Ready {
			problems = append(problems, "ingest_wal_not_ready")
		}
	}
	if tenant := r.Header.Get("X-Tenant-ID"); tenant != "" {
		if err := storage.ValidateTenantID(tenant); err != nil {
			writeErrorDetail(w, http.StatusBadRequest, ErrorCodeInvalidTenant, err.Error(), false, nil)
			return
		}
		tasks, err := s.Store.ListTasks(ctx, tenant, storage.TaskListOptions{Limit: 100})
		if err != nil {
			report["tasks_error"] = err.Error()
			problems = append(problems, "tasks_unavailable")
		} else {
			report["tasks"] = tasks
			report["tasks_limit"] = 100
		}
	}
	report["problems"] = problems
	if len(problems) > 0 {
		report["status"] = "degraded"
	}
	writeJSON(w, http.StatusOK, report)
}

func (s *Server) writeResourceMetrics(w io.Writer, ctx context.Context) {
	probeCtx, cancel := context.WithTimeout(ctx, time.Second)
	objectStatus := s.Store.ObjectStoreStatus(probeCtx)
	cancel()
	available := 0.0
	if objectStatus.Available {
		available = 1.0
	}
	observability.WriteScalar(w, "graphdb_object_store_available", "Primary object store probe succeeded.", "gauge", available)
	observability.WriteRuntimeMetrics(w)
	s.writeAdmissionMetrics(w)
	s.writeOpsObservabilityMetrics(w)
}
