package storage

import (
	"context"
	"fmt"
	"sort"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

func (s *TenantStore) refreshReverseIndexAfterCommit(
	ctx context.Context,
	tenantID string,
	before *graph.Graph,
	after *graph.Graph,
	affectedEdgeIDs []string,
	baseVersion, version int64,
) error {
	previous, meta, err := s.getReverseIndexCatalogForWriteWithMeta(
		ctx,
		tenantID,
	)
	if err != nil {
		return err
	}
	if previous.Version != baseVersion {
		return fmt.Errorf(
			"reverse index catalog version %d does not match previous graph version %d",
			previous.Version,
			baseVersion,
		)
	}
	now := mutationTime(ctx)
	shards, specs, err := s.buildIncrementalEdgeShardsFor(
		ctx,
		tenantID,
		previous.Version,
		previous.EdgeShards,
		before,
		after,
		affectedEdgeIDs,
		version,
		now,
		true,
		func(edge graph.Edge) string {
			return edgeShardID(edge.To)
		},
		func(catalog *IndexCatalog) {
			s.decorateReverseEdgeCatalog(catalog, tenantID)
		},
	)
	if err != nil {
		return err
	}
	if err := s.writeChangedReverseEdgeShards(
		ctx,
		tenantID,
		shards,
		specs,
		version,
	); err != nil {
		return err
	}
	catalog := ReverseIndexCatalog{
		LayoutVersion: reverseIndexLayoutVersion,
		TenantID:      tenantID,
		Version:       version,
		EdgeShards:    specs,
		UpdatedAt:     now,
	}
	sort.Slice(catalog.EdgeShards, func(i, j int) bool {
		left := catalog.EdgeShards[i]
		right := catalog.EdgeShards[j]
		if left.RelationType != right.RelationType {
			return left.RelationType < right.RelationType
		}
		return left.Shard < right.Shard
	})
	return s.catalogMutator().PublishReverseCatalog(
		ctx,
		tenantID,
		catalog,
		version,
		meta,
	)
}

func (s *TenantStore) decorateReverseEdgeCatalog(
	catalog *IndexCatalog,
	tenantID string,
) {
	for i := range catalog.EdgeShards {
		spec := &catalog.EdgeShards[i]
		if hasIndexRanges(spec.Objects) {
			spec.RowCount = spec.EdgeCount
			spec.Format = IndexFormatParquet
			spec.Codec, spec.SchemaHash = parquetEdgeRangeCodec, parquetEdgeShardSchemaHash()
			for j := range spec.Objects {
				object := &spec.Objects[j]
				object.Format, object.Codec, object.SchemaHash = IndexFormatParquet, parquetEdgeShardCodec, spec.SchemaHash
				if object.Key == "" {
					object.Key = s.reverseEdgeShardVersionKey(tenantID, catalog.Version, spec.RelationType, boundedPageObjectID(spec.Shard, object.ContentHash))
				}
			}
			finishRangeBounds(spec.Objects)
			spec.ContentHash = rangeObjectsHash(spec.Objects)
			continue
		}
		key := s.reverseEdgeShardVersionKey(
			tenantID,
			catalog.Version,
			spec.RelationType,
			spec.Shard,
		)
		spec.Format = IndexFormatParquet
		spec.Codec = parquetEdgeSingleCodec
		spec.RowCount = spec.EdgeCount
		spec.SchemaHash = parquetEdgeShardSchemaHash()
		spec.Objects = []IndexObject{{
			Role:        "reverse_shard",
			Key:         key,
			Format:      IndexFormatParquet,
			Codec:       parquetEdgeShardCodec,
			RowCount:    spec.EdgeCount,
			ContentHash: spec.ContentHash,
			SchemaHash:  spec.SchemaHash,
		}}
	}
}

func (s *TenantStore) writeChangedReverseEdgeShards(
	ctx context.Context,
	tenantID string,
	shards []EdgeShardData,
	specs []EdgeShard,
	version int64,
) error {
	byKey := make(map[string]int, len(specs))
	for i, spec := range specs {
		byKey[edgeShardTargetKey(spec.RelationType, spec.Shard)] = i
	}
	changed := make([]EdgeShardData, 0, len(shards))
	var bounded []EdgeShardData
	for _, shard := range shards {
		if shard.pageRole == "" {
			continue
		}
		index, ok := byKey[edgeShardTargetKey(shard.RelationType, shard.Shard)]
		if !ok {
			continue
		}
		key := s.reverseEdgeShardVersionKey(tenantID, version, shard.RelationType, boundedPageObjectID(shard.Shard, edgeShardContentHash(shard)))
		for _, object := range specs[index].Objects {
			if object.Key == key {
				shard.TenantID = tenantID
				bounded = append(bounded, shard)
				break
			}
		}
	}
	if err := s.runFileWriteJobs(ctx, len(bounded), func(workCtx context.Context, index int) error {
		shard := bounded[index]
		key := s.reverseEdgeShardVersionKey(tenantID, version, shard.RelationType, boundedPageObjectID(shard.Shard, edgeShardContentHash(shard)))
		return s.putParquetEdgeShardObject(workCtx, key, tenantID, shard, false)
	}); err != nil {
		return err
	}
	for _, shard := range shards {
		if shard.pageRole != "" {
			continue
		}
		index, ok := byKey[edgeShardTargetKey(
			shard.RelationType,
			shard.Shard,
		)]
		if !ok || len(specs[index].Objects) != 1 {
			continue
		}
		expectedKey := s.reverseEdgeShardVersionKey(
			tenantID,
			version,
			shard.RelationType,
			shard.Shard,
		)
		if specs[index].Objects[0].Key != expectedKey {
			continue
		}
		shard.TenantID = tenantID
		changed = append(changed, shard)
	}
	// A remote PUT per small logical shard dominates graph updates. Pack
	// them like forward edges, but bound the decoded footprint of a cold
	// reverse lookup. A single oversized shard still gets its own object.
	rows, maxBytes := 128, int64(0)
	if s.s3IndexOptimizations {
		rows, maxBytes = indexPackTargetRows, 8<<20
	}
	groups := edgeShardDataPackGroupsWithLimits(changed, rows, maxBytes)
	return s.runFileWriteJobs(ctx, len(groups), func(workCtx context.Context, index int) error {
		group := groups[index]
		pack := mergeEdgeShardPack(group)
		// Reverse index rows must retain their destination shard inside a pack.
		pack.reverse = true
		key := s.reverseEdgeShardVersionKey(tenantID, version, pack.RelationType, pack.Shard)
		if err := s.putParquetEdgeShardObject(workCtx, key, tenantID, pack, false); err != nil {
			return err
		}
		for _, shard := range group.Shards {
			index := byKey[edgeShardTargetKey(shard.RelationType, shard.Shard)]
			specs[index].Objects[0].Key = key
		}
		return nil
	})
}
