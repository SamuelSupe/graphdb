package httpapi

import (
	"net/http"

	"github.com/SamuelSupe/graphdb/v3/internal/buildinfo"
	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"github.com/SamuelSupe/graphdb/v3/internal/query"
	"github.com/SamuelSupe/graphdb/v3/internal/storage"
)

var supportedTaskTypes = []string{
	storage.TaskTypeCompact,
	storage.TaskTypeGC,
	storage.TaskTypeRepair,
	storage.TaskTypeExportSnapshot,
	storage.TaskTypeReplayDeadLetter,
	storage.TaskTypeIndexRebuild,
	storage.TaskTypeTenantBackup,
	storage.TaskTypeTenantRestore,
	storage.TaskTypeTenantRestoreDrill,
}

func (s *Server) capabilities(w http.ResponseWriter, r *http.Request) {
	limits := query.ActiveLimits()
	maxWriteBytes := s.maxWriteBodyBytes()
	maxQueryBytes := s.maxQueryBodyBytes()
	governanceMode := storage.GovernanceModeReconciliation
	coordBackend := ""
	if s.Store != nil {
		if s.Store.GovernanceMode != "" {
			governanceMode = s.Store.GovernanceMode
		}
		coordBackend = s.Store.CoordinationBackend()
	}
	payload := map[string]any{
		"build":                    buildinfo.Current(),
		"mode":                     s.Mode,
		"storage_backend":          s.StorageBackend,
		"coordination_backend":     coordBackend,
		"writer_forwarding":        s.WriterForwarding,
		"max_writer_forward_bytes": s.maxWriterForwardBodyBytes(),
		"max_write_bytes":          maxWriteBytes,
		"max_import_bytes":         maxWriteBytes,
		"max_query_bytes":          maxQueryBytes,
		"task_types":               supportedTaskTypes,
		"schema_preset":            string(graph.DefaultSchemaPreset()),
		"governance_mode":          governanceMode,
		"typed_graphql":            true,
		"query_limits": map[string]any{
			"default_limit":                 limits.DefaultLimit,
			"max_limit":                     limits.MaxLimit,
			"max_depth":                     limits.MaxDepth,
			"max_pattern_steps":             limits.MaxPatternSteps,
			"default_cost_limit":            limits.DefaultCostLimit,
			"max_cost_limit":                limits.MaxCostLimit,
			"max_distinct_neighbor_parents": limits.MaxDistinctNeighborParents,
		},
	}
	writeJSON(w, http.StatusOK, payload)
}
