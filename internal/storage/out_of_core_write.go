package storage

import "github.com/SamuelSupe/graphdb/v3/internal/graph"

// WriteCacheStats captures resident write-cache pressure and out-of-core
// large-tenant commit activity so operators can size RAM budgets and observe
// cold-eviction behavior without full-graph heap retention.
type WriteCacheStats struct {
	Tenants                       int    `json:"tenants"`
	Bytes                         int64  `json:"bytes"`
	MaxBytes                      int64  `json:"max_bytes"`
	MaxTenants                    int    `json:"max_tenants"`
	Evictions                     uint64 `json:"evictions"`
	OversizedRejections           uint64 `json:"oversized_rejections"`
	OutOfCoreCommits              uint64 `json:"out_of_core_commits"`
	OutOfCoreDeferredIndexUpdates uint64 `json:"out_of_core_deferred_index_updates"`
}

// WriteCacheStats returns a point-in-time snapshot of write-cache memory usage
// and out-of-core large-tenant commit counters.
func (s *TenantStore) WriteCacheStats() WriteCacheStats {
	s.writeCacheMu.Lock()
	stats := WriteCacheStats{
		Tenants:                       len(s.writeCache),
		Bytes:                         s.writeCacheBytes,
		MaxBytes:                      s.MaxWriteCacheBytes,
		MaxTenants:                    s.MaxWriteCacheTenants,
		Evictions:                     s.writeCacheEvictions,
		OversizedRejections:           s.writeCacheOversized,
		OutOfCoreCommits:              s.outOfCoreCommits.Load(),
		OutOfCoreDeferredIndexUpdates: s.outOfCoreDeferredIndexUpdates.Load(),
	}
	s.writeCacheMu.Unlock()
	return stats
}

// EvictWriteCacheTenant immediately drops a tenant's cached write graph from RAM.
func (s *TenantStore) EvictWriteCacheTenant(tenantID string) {
	s.deleteWriteCache(tenantID)
}

func (s *TenantStore) shouldUseOutOfCoreCommitPath(g *graph.Graph, cacheBytes int64) bool {
	if g == nil {
		return false
	}
	if s.OutOfCoreWriteThresholdEntities > 0 && g.Entities.Len() >= s.OutOfCoreWriteThresholdEntities {
		return true
	}
	if s.MaxWriteCacheBytes > 0 && cacheBytes > s.MaxWriteCacheBytes {
		return true
	}
	return false
}

// buildOutOfCoreCommitIndexUpdate constructs a deferred index update that
// retains ONLY the lightweight touched entity/edge base images instead of
// pinning both full before/after *graph.Graph instances across index maintenance
// admission waits. This eliminates the 2x full-graph heap peak for large tenants
// while producing bit-for-bit identical persisted indexes.
func (s *TenantStore) buildOutOfCoreCommitIndexUpdate(
	baseVersion int64,
	version int64,
	before *graph.Graph,
	after *graph.Graph,
	mutations graph.Mutations,
	report graph.ApplyReport,
	manifest Manifest,
	cacheBytes int64,
) *commitIndexUpdate {
	work := &commitIndexUpdate{
		baseVersion:        baseVersion,
		version:            version,
		mutations:          mutations,
		report:             report,
		manifest:           manifest,
		deferred:           true,
		deferredGraphBytes: cacheBytes,
	}
	if before != nil && canIncrementIndexes(mutations) {
		deferredEntities := make(map[string]graph.Entity, len(report.AffectedEntityIDs))
		deferredEdges := make(map[string]graph.Edge, len(report.AffectedEdgeIDs))
		var bytes int64
		limit := max(int64(4<<20), min(s.backgroundIndexByteLimit()/16, int64(maxPendingIndexChanges)*1024))
		overflow := false
		for _, id := range report.AffectedEntityIDs {
			entity, _ := before.Entities.Get(id)
			image := graph.Entity{ID: entity.ID, Kind: entity.Kind, Fields: make(graph.Fields)}
			bytes += int64(1024 + len(id) + len(entity.Kind))
			for field, value := range entity.Fields {
				if key, scalar := graph.ScalarIndexKey(value); scalar {
					bytes += int64(64 + len(field) + len(key))
					image.Fields[field] = value
				}
			}
			if bytes > limit || len(deferredEntities)+len(deferredEdges) >= maxPendingIndexChanges {
				overflow = true
				break
			}
			deferredEntities[id] = image
		}
		if !overflow {
			for _, id := range report.AffectedEdgeIDs {
				edge, _ := before.Edges.Get(id)
				bytes += int64(1024 + len(id) + len(edge.Type) + len(edge.From) + len(edge.To))
				if bytes > limit || len(deferredEntities)+len(deferredEdges) >= maxPendingIndexChanges {
					overflow = true
					break
				}
				deferredEdges[id] = graph.Edge{ID: edge.ID, Type: edge.Type, From: edge.From, To: edge.To}
			}
		}
		if !overflow {
			work.deferredEntities = deferredEntities
			work.deferredEdges = deferredEdges
			work.deferredBytes = bytes
		} else {
			work.baseVersion = -1
		}
	} else {
		work.baseVersion = -1
	}
	// Pass after strictly as an ephemeral single-call handoff for uncontended
	// synchronous index updates; runCommitIndexUpdate immediately clears it
	// before waiting on any predecessor, coalescing, admission retry, or exit
	// so large graphs are never pinned in RAM AND uncontended out-of-core
	// commits avoid reloading the entire graph back from S3 (Bug #190).
	work.ephemeralAfter = after
	return work
}
