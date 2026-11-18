package storage

import (
	"context"
	"sort"
	"strings"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
)

func (s parquetIndexLayout) decorateIndexCatalog(catalog *IndexCatalog, tenantID string) {
	for i := range catalog.Indexes {
		index := &catalog.Indexes[i]
		index.Format = IndexFormatParquet
		index.RowCount = index.EntryCount
		index.Codec = parquetSecondaryIndexCodec
		index.SchemaHash = parquetSecondaryIndexSchemaHash()
		if len(index.Objects) == 0 {
			index.Objects = []IndexObject{{Role: "postings", RowCount: index.EntryCount, ContentHash: index.ContentHash}}
		}
		for j := range index.Objects {
			object := &index.Objects[j]
			object.Format = IndexFormatParquet
			object.Codec = parquetSecondaryIndexCodec
			object.SchemaHash = index.SchemaHash
			switch {
			case object.Role == "postings":
				object.Key = s.parquetSecondaryIndexVersionKey(tenantID, catalog.Version, index.Kind, index.Field)
				object.RowCount = index.EntryCount
				object.ContentHash = index.ContentHash
			case strings.HasPrefix(object.Role, secondaryIndexShardRolePrefix):
				shardID, ok := secondaryIndexShardIDFromRole(object.Role)
				if ok {
					objectID := object.Key
					if objectID == "" {
						objectID = shardID
					}
					object.Key = s.parquetSecondaryIndexShardVersionKey(tenantID, catalog.Version, index.Kind, index.Field, objectID)
				}
			}
		}
	}
	edgePackIDs := edgeShardPackIDs(catalog.EdgeShards)
	for i := range catalog.EdgeShards {
		shard := &catalog.EdgeShards[i]
		if hasIndexRanges(shard.Objects) {
			shard.RowCount = shard.EdgeCount
			shard.Format = IndexFormatParquet
			shard.Codec, shard.SchemaHash = parquetEdgeRangeCodec, parquetEdgeShardSchemaHash()
			for j := range shard.Objects {
				object := &shard.Objects[j]
				object.Format, object.Codec, object.SchemaHash = IndexFormatParquet, parquetEdgeShardCodec, shard.SchemaHash
				if object.Key == "" {
					object.Key = s.parquetEdgeShardVersionKey(tenantID, catalog.Version, shard.RelationType, boundedPageObjectID(shard.Shard, object.ContentHash))
				}
			}
			finishRangeBounds(shard.Objects)
			shard.ContentHash = rangeObjectsHash(shard.Objects)
			continue
		}
		shard.Format = IndexFormatParquet
		shard.RowCount = shard.EdgeCount
		packID := edgePackIDs[shard.RelationType+"\x00"+shard.Shard]
		key := s.parquetEdgeShardVersionKey(tenantID, catalog.Version, shard.RelationType, shard.Shard)
		if packID != "" && packID != shard.Shard {
			key = s.parquetEdgeShardPackVersionKey(tenantID, catalog.Version, shard.RelationType, packID)
		}
		shard.Codec = parquetEdgeSingleCodec
		shard.SchemaHash = parquetEdgeShardSchemaHash()
		shard.Objects = []IndexObject{{Role: "shard", Key: key, Format: IndexFormatParquet, Codec: parquetEdgeShardCodec, RowCount: shard.EdgeCount, ContentHash: shard.ContentHash, SchemaHash: shard.SchemaHash}}
	}
	entityPackIDs := entityPagePackIDs(catalog.EntityPages, !s.WriteEntityRecords, s.EntityPagePackMaxBytes)
	for i := range catalog.EntityPages {
		page := &catalog.EntityPages[i]
		if hasIndexRanges(page.Objects) {
			page.RowCount = page.EntityCount
			page.Format = IndexFormatParquet
			page.Codec, page.SchemaHash = parquetEntityRangeCodec, parquetEntityPageSchemaHash()
			for j := range page.Objects {
				object := &page.Objects[j]
				object.Format, object.Codec, object.SchemaHash = IndexFormatParquet, parquetEntityPageCodec, page.SchemaHash
				if object.Key == "" {
					object.Key = s.parquetEntityPageVersionKey(tenantID, catalog.Version, boundedPageObjectID(page.Shard, object.ContentHash))
				}
			}
			finishRangeBounds(page.Objects)
			page.ContentHash = rangeObjectsHash(page.Objects)
			continue
		}
		page.Format = IndexFormatParquet
		page.RowCount = page.EntityCount
		page.Codec = parquetEntitySingleCodec
		page.SchemaHash = parquetEntityPageSchemaHash()
		packID := entityPackIDs["entities\x00"+page.Shard]
		key := s.parquetEntityPageVersionKey(tenantID, catalog.Version, page.Shard)
		if packID != "" && packID != page.Shard {
			key = s.parquetEntityPagePackVersionKey(tenantID, catalog.Version, packID)
		}
		page.Objects = []IndexObject{{Role: "page", Key: key, Format: IndexFormatParquet, Codec: parquetEntityPageCodec, RowCount: page.EntityCount, ContentHash: page.ContentHash, SchemaHash: page.SchemaHash}}
	}
}

func secondaryIndexDefinitions(g *graph.Graph, version int64, definitions []IndexDefinition, at ...time.Time) ([]SecondaryIndex, error) {
	now := artifactTime(at)
	indexes := map[string]SecondaryIndex{}
	for _, ciType := range g.ListCITypes() {
		fields, err := g.EffectiveFields(ciType.Name)
		if err != nil {
			return nil, err
		}
		for field, spec := range fields {
			if !spec.Indexed && !spec.Unique {
				continue
			}
			index := SecondaryIndex{
				LayoutVersion: CurrentObjectLayoutVersion,
				Kind:          ciType.Name,
				Field:         field,
				Unique:        spec.Unique,
				Values:        map[string][]string{},
				Version:       version,
				UpdatedAt:     now,
				hashCanonical: true,
			}
			indexes[index.Kind+"\x00"+index.Field] = index
		}
	}
	for _, definition := range definitions {
		index := SecondaryIndex{
			LayoutVersion: CurrentObjectLayoutVersion,
			Kind:          definition.Kind,
			Field:         definition.Field,
			Unique:        definition.Unique,
			Values:        map[string][]string{},
			Version:       version,
			UpdatedAt:     now,
			hashCanonical: true,
		}
		if existing, ok := indexes[index.Kind+"\x00"+index.Field]; ok && existing.Unique {
			index.Unique = true
		}
		indexes[index.Kind+"\x00"+index.Field] = index
	}
	items := make([]SecondaryIndex, 0, len(indexes))
	for _, index := range indexes {
		items = append(items, index)
	}
	sort.Slice(items, func(i, j int) bool {
		left := items[i].Kind + "\x00" + items[i].Field
		right := items[j].Kind + "\x00" + items[j].Field
		return left < right
	})
	return items, nil
}

func buildSecondaryIndexesWithDefinitions(g *graph.Graph, version int64, definitions []IndexDefinition, at ...time.Time) ([]SecondaryIndex, error) {
	indexes, err := secondaryIndexDefinitions(g, version, definitions, at...)
	if err != nil {
		return nil, err
	}
	for i := range indexes {
		addEntitiesToIndex(g, &indexes[i])
	}
	return indexes, nil
}

func addEntitiesToIndex(g *graph.Graph, index *SecondaryIndex) {
	_ = addEntitiesToIndexContext(context.Background(), g, index)
}

func addEntitiesToIndexContext(ctx context.Context, g *graph.Graph, index *SecondaryIndex) error {
	// The kind's ID order is shared by every field and graph snapshot. Avoid
	// revisiting unrelated kinds and sorting every postings bucket again.
	return g.VisitEntitiesByID(index.Kind, "", func(entity graph.Entity) (bool, error) {
		if err := objectContextErr(ctx); err != nil {
			return false, err
		}
		if entity.Kind != index.Kind {
			return true, nil
		}
		if value, present := entity.Fields[index.Field]; present {
			if key, ok := graph.ScalarIndexKey(value); ok {
				index.Values[key] = append(index.Values[key], entity.ID)
			}
		}
		return true, nil
	})
}

type secondaryIndexSummaryData struct {
	EntryCount     int
	DistinctValues int
	TopValues      []IndexValueStat
}

func secondaryIndexSummary(index SecondaryIndex, topN int) secondaryIndexSummaryData {
	entryCount, distinctValues := secondaryIndexCounts(index)
	return secondaryIndexSummaryData{
		EntryCount:     entryCount,
		DistinctValues: distinctValues,
		TopValues:      secondaryIndexTopValues(index, topN),
	}
}

func sortIndexCatalog(catalog *IndexCatalog) {
	sort.Slice(catalog.Indexes, func(i, j int) bool { return catalog.Indexes[i].Name < catalog.Indexes[j].Name })
	sort.Slice(catalog.EdgeShards, func(i, j int) bool {
		left := catalog.EdgeShards[i]
		right := catalog.EdgeShards[j]
		if left.RelationType == right.RelationType {
			return left.Shard < right.Shard
		}
		return left.RelationType < right.RelationType
	})
	sort.Slice(catalog.EntityPages, func(i, j int) bool {
		return catalog.EntityPages[i].Shard < catalog.EntityPages[j].Shard
	})
}

func secondaryIndexType(index SecondaryIndex) string {
	if index.Unique {
		return "unique-field"
	}
	return "secondary-field"
}

func secondaryIndexSpecUnique(spec IndexSpec) bool {
	return spec.Type == "unique-field"
}

func splitShard(value string) (string, string) {
	for i, ch := range value {
		if ch == '\x00' {
			return value[:i], value[i+1:]
		}
	}
	return value, "default"
}
