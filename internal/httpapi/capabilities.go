package httpapi

import (
	"net/http"

	"github.com/SamuelSupe/graphdb/v2/internal/buildinfo"
	"github.com/SamuelSupe/graphdb/v2/internal/graph"
	"github.com/SamuelSupe/graphdb/v2/internal/query"
	"github.com/SamuelSupe/graphdb/v2/internal/replication"
	"github.com/SamuelSupe/graphdb/v2/internal/storage"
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
	if s.Store != nil && s.Store.GovernanceMode != "" {
		governanceMode = s.Store.GovernanceMode
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"build":             buildinfo.Current(),
		"max_write_bytes":   maxWriteBytes,
		"max_import_bytes":  maxWriteBytes,
		"max_query_bytes":   maxQueryBytes,
		"task_types":        supportedTaskTypes,
		"schema_preset":     string(graph.DefaultSchemaPreset()),
		"governance_mode":   governanceMode,
		"typed_graphql":     true,
		"raft_protocol_min": replication.ProtocolVersion,
		"raft_protocol_max": replication.MaxProtocolVersion,
		"query_limits": map[string]any{
			"default_limit":                 limits.DefaultLimit,
			"max_limit":                     limits.MaxLimit,
			"max_depth":                     limits.MaxDepth,
			"max_pattern_steps":             limits.MaxPatternSteps,
			"default_cost_limit":            limits.DefaultCostLimit,
			"max_cost_limit":                limits.MaxCostLimit,
			"max_distinct_neighbor_parents": limits.MaxDistinctNeighborParents,
		},
	})
}
