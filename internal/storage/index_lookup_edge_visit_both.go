package storage

import (
	"context"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
)

func (l *PersistedIndexLookup) VisitBothEdges(
	ctx context.Context,
	entityID string,
	allowed map[string]struct{},
	startEdgeID string,
	visit func(graph.Edge, string) (bool, error),
) (bool, error) {
	if l == nil || l.Catalog.Version != l.Version ||
		l.ReverseCatalog == nil ||
		l.ReverseCatalog.Version != l.Version {
		return false, nil
	}
	return l.visitRangeEdges(ctx, entityID, allowed, startEdgeID, "both", visit)
}

func bothEdgeNeighborID(edge graph.Edge, direction string) string {
	if direction == "in" {
		return edge.From
	}
	return edge.To
}
