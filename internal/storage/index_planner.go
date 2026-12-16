package storage

import (
	"slices"

	"github.com/SamuelSupe/graphdb/v3/internal/query"
)

func (catalog IndexCatalog) PlannerStats() query.PlannerStats {
	stats := query.PlannerStats{
		Version:                   catalog.Version,
		ForwardEdgeIndexAvailable: true,
	}
	stats.Indexes = slices.Grow(stats.Indexes, len(catalog.Indexes))
	stats.EdgeShards = slices.Grow(stats.EdgeShards, len(catalog.EdgeShards))
	stats.EntityPages = slices.Grow(stats.EntityPages, len(catalog.EntityPages))
	for _, index := range catalog.Indexes {
		stat := query.PlannerIndexStat{
			Kind:           index.Kind,
			Field:          index.Field,
			Status:         index.Status,
			EntryCount:     index.EntryCount,
			DistinctValues: index.DistinctValues,
		}
		stat.TopValues = slices.Grow(stat.TopValues, len(index.TopValues))
		for _, value := range index.TopValues {
			stat.TopValues = append(stat.TopValues, query.PlannerValueStat{Value: value.Value, Count: value.Count})
		}
		stats.Indexes = append(stats.Indexes, stat)
	}
	for _, shard := range catalog.EdgeShards {
		stats.EdgeShards = append(stats.EdgeShards, query.PlannerEdgeStat{
			RelationType:    shard.RelationType,
			ImpactDirection: shard.ImpactDirection,
			Shard:           shard.Shard,
			EdgeCount:       shard.EdgeCount,
		})
	}
	for _, page := range catalog.EntityPages {
		stats.EntityPages = append(stats.EntityPages, query.PlannerEntityPageStat{
			Shard:       page.Shard,
			EntityCount: page.EntityCount,
		})
	}
	return stats
}
