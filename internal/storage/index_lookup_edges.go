package storage

import (
	"context"
	"sort"
	"strconv"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
)

func (l *PersistedIndexLookup) cachedParquetOutEdgeMap(
	ctx context.Context,
	spec EdgeShard,
) (map[string][]graph.Edge, bool, error) {
	return l.cachedParquetEdgeMap(ctx, spec, "out", func(edge graph.Edge) string { return edge.From })
}

func (l *PersistedIndexLookup) cachedParquetInEdgeMap(
	ctx context.Context,
	spec EdgeShard,
) (map[string][]graph.Edge, bool, error) {
	return l.cachedParquetEdgeMap(ctx, spec, "in", func(edge graph.Edge) string { return edge.To })
}

func (l *PersistedIndexLookup) cachedParquetEdgeMap(
	ctx context.Context,
	spec EdgeShard,
	direction string,
	endpoint func(graph.Edge) string,
) (map[string][]graph.Edge, bool, error) {
	key := edgeLookupCacheKey(l.TenantID, l.Version, spec, direction)
	l.edgeMu.Lock()
	byEndpoint, cached := l.edgeCache[key]
	if cached {
		l.edgeMu.Unlock()
		return byEndpoint, true, nil
	}
	l.edgeMu.Unlock()
	byEndpoint, ok, err := l.Store.edgeLookupCache.load(
		ctx, key,
		func() (map[string][]graph.Edge, bool, error) {
			shard, ok, err := l.Store.loadParquetEdgeShardObject(
				ctx, l.TenantID, l.Version, spec,
			)
			if err != nil || !ok {
				return nil, ok, err
			}
			if !indexTenantMatches(shard.TenantID, l.TenantID) ||
				!edgeShardMatchesCatalog(shard, spec, l.Version) {
				return nil, false, nil
			}
			decoded := make(map[string][]graph.Edge)
			sorted := true
			var prevID string
			for i, edge := range shard.Edges {
				if i > 0 && edge.ID < prevID {
					sorted = false
				}
				prevID = edge.ID
				id := endpoint(edge)
				decoded[id] = append(decoded[id], edge)
			}
			if !sorted {
				for id := range decoded {
					sort.Slice(decoded[id], func(left, right int) bool {
						return decoded[id][left].ID < decoded[id][right].ID
					})
				}
			}
			return decoded, true, nil
		},
	)
	if err != nil || !ok {
		return nil, ok, err
	}
	byEndpoint = l.cacheDecodedEdgeLookup(key, byEndpoint)
	return byEndpoint, true, nil
}

func (l *PersistedIndexLookup) cacheDecodedEdgeLookup(
	key string,
	decoded map[string][]graph.Edge,
) map[string][]graph.Edge {
	l.edgeMu.Lock()
	defer l.edgeMu.Unlock()
	if l.edgeCache == nil {
		l.edgeCache = map[string]map[string][]graph.Edge{}
	}
	if existing, exists := l.edgeCache[key]; exists {
		return existing
	}
	l.edgeCache[key] = decoded
	return decoded
}

func edgeLookupCacheKey(
	tenantID string,
	version int64,
	spec EdgeShard,
	direction string,
) string {
	objectKey := firstIndexObjectKey(spec.Objects, "shard", "")
	return tenantID + "\x00" + direction + "\x00" +
		strconv.FormatInt(indexObjectVersion(version, objectKey), 10) + "\x00" + objectKey + "\x00" + spec.RelationType +
		"\x00" + spec.Shard + "\x00" + spec.ContentHash +
		"\x00" + spec.SchemaHash
}

func copyEdgeSlice(edges []graph.Edge) []graph.Edge {
	if len(edges) == 0 {
		return nil
	}
	out := make([]graph.Edge, len(edges))
	for i, edge := range edges {
		out[i] = graph.CopyEdge(edge)
	}
	return out
}
