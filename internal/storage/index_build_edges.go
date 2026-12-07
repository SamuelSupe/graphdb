package storage

import (
	"sort"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
)

func buildEdgeShards(g *graph.Graph, version int64, at ...time.Time) []EdgeShardData {
	now := time.Now().UTC()
	if len(at) > 0 {
		now = at[0]
	}
	shards := make(map[string]*EdgeShardData, min(256, max(1, g.Edges.Len())))
	for _, edge := range g.Edges.All() {
		appendEdgeShard(shards, edge, edgeShardID(edge.From), version, now, false)
	}
	return finishEdgeShards(shards)
}

func buildEdgeShardsFromEdges(edges []graph.Edge, version int64, at ...time.Time) []EdgeShardData {
	now := time.Now().UTC()
	if len(at) > 0 {
		now = at[0]
	}
	shards := make(map[string]*EdgeShardData, min(256, max(1, len(edges))))
	for _, edge := range edges {
		appendEdgeShard(shards, edge, edgeShardID(edge.From), version, now, false)
	}
	return finishEdgeShards(shards)
}

func appendEdgeShard(shards map[string]*EdgeShardData, edge graph.Edge, shardID string, version int64, now time.Time, reverse bool) {
	key := edge.Type + "\x00" + shardID
	shard := shards[key]
	if shard == nil {
		shard = &EdgeShardData{
			LayoutVersion: CurrentObjectLayoutVersion,
			RelationType:  edge.Type,
			Shard:         shardID,
			Version:       version,
			UpdatedAt:     now,
			reverse:       reverse,
			hashCanonical: true,
		}
		shards[key] = shard
	}
	shard.Edges = append(shard.Edges, edge)
	shard.hashCanonical = shard.hashCanonical && graphEdgeHashCanonical(edge)
}

func finishEdgeShards(shards map[string]*EdgeShardData) []EdgeShardData {
	items := make([]EdgeShardData, 0, len(shards))
	for _, shard := range shards {
		sort.Slice(shard.Edges, func(i, j int) bool { return shard.Edges[i].ID < shard.Edges[j].ID })
		items = append(items, *shard)
	}
	// Snapshot catalogs include shard ordinals in their on-disk content hash.
	// Keep retries of the same snapshot independent of map iteration order.
	sort.Slice(items, func(i, j int) bool {
		if items[i].RelationType != items[j].RelationType {
			return items[i].RelationType < items[j].RelationType
		}
		return items[i].Shard < items[j].Shard
	})
	return items
}

func edgeShardPackIDs(shards []EdgeShard) map[string]string {
	items := make([]indexPackItem, 0, len(shards))
	for _, shard := range shards {
		if hasIndexRanges(shard.Objects) {
			continue
		}
		items = append(items, indexPackItem{ID: shard.Shard, Group: shard.RelationType, Rows: shard.EdgeCount})
	}
	return indexPackMap(planIndexPacks(items))
}

func edgeShardDataPackGroups(shards []EdgeShardData) []edgeShardDataPackGroup {
	return edgeShardDataPackGroupsWithTargetRows(shards, indexPackTargetRows)
}

func edgeShardDataPackGroupsWithTargetRows(shards []EdgeShardData, targetRows int) []edgeShardDataPackGroup {
	var bounded []edgeShardDataPackGroup
	var legacy []EdgeShardData
	for _, shard := range shards {
		if shard.pageRole != "" {
			bounded = append(bounded, edgeShardDataPackGroup{ID: boundedPageObjectID(shard.Shard, edgeShardContentHash(shard)), Shards: []EdgeShardData{shard}})
		} else {
			legacy = append(legacy, shard)
		}
	}
	shards = legacy
	items := make([]indexPackItem, 0, len(shards))
	byKey := map[string]EdgeShardData{}
	for _, shard := range shards {
		key := shard.RelationType + "\x00" + shard.Shard
		items = append(items, indexPackItem{ID: shard.Shard, Group: shard.RelationType, Rows: len(shard.Edges)})
		byKey[key] = shard
	}
	groups := planIndexPacksWithLimits(items, targetRows, 0)
	out := bounded
	for _, group := range groups {
		packed := edgeShardDataPackGroup{ID: group.ID}
		for _, item := range group.Items {
			packed.Shards = append(packed.Shards, byKey[item.Group+"\x00"+item.ID])
		}
		out = append(out, packed)
	}
	return out
}

type edgeShardDataPackGroup struct {
	ID     string
	Shards []EdgeShardData
}

func mergeEdgeShardPack(group edgeShardDataPackGroup) EdgeShardData {
	if len(group.Shards) == 1 {
		return group.Shards[0]
	}
	first := group.Shards[0]
	merged := EdgeShardData{
		LayoutVersion: CurrentObjectLayoutVersion,
		TenantID:      first.TenantID,
		RelationType:  first.RelationType,
		Shard:         group.ID,
		Version:       first.Version,
		UpdatedAt:     first.UpdatedAt,
		hashCanonical: true,
		reverse:       first.reverse,
	}
	for _, shard := range group.Shards {
		merged.Edges = append(merged.Edges, shard.Edges...)
		merged.hashCanonical = merged.hashCanonical && shard.hashCanonical
	}
	sort.Slice(merged.Edges, func(i, j int) bool { return merged.Edges[i].ID < merged.Edges[j].ID })
	return merged
}

func edgeShardID(from string) string {
	return hashedIndexShardID(from)
}

func edgeShardCounts(g *graph.Graph) map[string]int {
	shards := map[string]int{}
	for _, edge := range g.Edges.All() {
		shards[edge.Type+"\x00"+edgeShardID(edge.From)]++
	}
	return shards
}
