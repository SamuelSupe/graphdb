package storage

import (
	"context"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
)

func (l *PersistedIndexLookup) VisitOutEdges(
	ctx context.Context,
	from string,
	allowed map[string]struct{},
	startEdgeID string,
	visit func(graph.Edge) (bool, error),
) (bool, error) {
	if l == nil || l.Catalog.Version != l.Version {
		return false, nil
	}
	return l.visitRangeEdges(ctx, from, allowed, startEdgeID, "out", func(edge graph.Edge, _ string) (bool, error) { return visit(edge) })
}

func (l *PersistedIndexLookup) VisitInEdges(
	ctx context.Context,
	to string,
	allowed map[string]struct{},
	startEdgeID string,
	visit func(graph.Edge) (bool, error),
) (bool, error) {
	if l == nil || l.ReverseCatalog == nil ||
		l.ReverseCatalog.Version != l.Version {
		return false, nil
	}
	return l.visitRangeEdges(ctx, to, allowed, startEdgeID, "in", func(edge graph.Edge, _ string) (bool, error) { return visit(edge) })
}
