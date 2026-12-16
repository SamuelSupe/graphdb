package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strconv"
)

// The public catalog still describes individual shards. Bound each physical
// pack by a stable bucket, row count and estimated bytes. Adding or removing a
// shard cannot shift pack boundaries in unrelated buckets or relation types.
const (
	snapshotPackWidth = 4
	snapshotPackBytes = 2 << 20
)

type snapshotPack struct {
	id         string
	start, end int
}

func snapshotPacks(items []indexPackItem, pack bool) []snapshotPack {
	out := make([]snapshotPack, 0, len(items))
	if !pack {
		for i, item := range items {
			out = append(out, snapshotPack{item.ID, i, i + 1})
		}
		return out
	}
	// Both shard builders emit sorted runs. Restrict the index pack
	// planner to one relation and bucket at a time so its offsets refer
	// to the original, disjoint slices even for sparse snapshots.
	for start := 0; start < len(items); {
		first := items[start]
		end := start + 1
		bucket, err := strconv.ParseUint(first.ID, 16, 8)
		if err == nil {
			for end < len(items) && end-start < snapshotPackWidth && items[end].Group == first.Group {
				next, err := strconv.ParseUint(items[end].ID, 16, 8)
				if err != nil || next/snapshotPackWidth != bucket/snapshotPackWidth {
					break
				}
				end++
			}
		}
		if end == start+1 {
			out = append(out, snapshotPack{first.ID, start, end})
			start = end
			continue
		}
		for _, g := range planIndexPacksWithLimits(items[start:end], indexPackTargetRows, snapshotPackBytes) {
			out = append(out, snapshotPack{g.ID, start, start + len(g.Items)})
			start += len(g.Items)
		}
	}
	return out
}

func (s *TenantStore) writeSnapshotParts(ctx context.Context, catalog ShardedSnapshotCatalog, pages []EntityPageData, edges []EdgeShardData, prevPages map[string]SnapshotEntityPageSpec, prevEdges map[string]SnapshotEdgeShardSpec) error {
	items := make([]indexPackItem, len(pages))
	for i, p := range pages {
		items[i] = indexPackItem{ID: p.Shard, Rows: len(p.Entities)}
		if s.s3IndexOptimizations && len(p.Entities) < indexPackTargetRows {
			items[i].Bytes = entityPagePackBytes(p)
		}
	}
	entityGroups := snapshotPacks(items, s.s3IndexOptimizations)
	items = make([]indexPackItem, len(edges))
	for i, e := range edges {
		items[i] = indexPackItem{ID: e.Shard, Group: e.RelationType, Rows: len(e.Edges)}
		if s.s3IndexOptimizations && len(e.Edges) < indexPackTargetRows {
			items[i].Bytes = estimateSnapshotEdgeShardBytes(e, "")
		}
	}
	edgeGroups := snapshotPacks(items, s.s3IndexOptimizations)
	return s.runFileWriteJobs(ctx, len(entityGroups)+len(edgeGroups), func(ctx context.Context, i int) error {
		if i < len(entityGroups) {
			g := entityGroups[i]
			return s.writeSnapshotEntityPack(ctx, catalog, entityPageDataPackGroup{ID: g.id, Pages: pages[g.start:g.end]}, catalog.EntityPages[g.start:g.end], prevPages)
		}
		g := edgeGroups[i-len(entityGroups)]
		return s.writeSnapshotEdgePack(ctx, catalog, edgeShardDataPackGroup{ID: g.id, Shards: edges[g.start:g.end]}, catalog.EdgeShards[g.start:g.end], prevEdges)
	})
}

func (s *TenantStore) writeSnapshotEntityPack(ctx context.Context, c ShardedSnapshotCatalog, group entityPageDataPackGroup, specs []SnapshotEntityPageSpec, previous map[string]SnapshotEntityPageSpec) error {
	key := s.snapshotEntityPageKey(c.TenantID, c.Version, group.ID)
	oldKey := previous[group.Pages[0].Shard].Key
	reuse := oldKey != "" && normalizeReusableSnapshotShardKey(oldKey) == normalizeReusableSnapshotShardKey(key)
	for i := range group.Pages {
		p := &group.Pages[i]
		p.TenantID = c.TenantID
		p.UpdatedAt = c.UpdatedAt
		p.logicalContentHash = entityPageContentHash(*p)
		prev := previous[p.Shard]
		reuse = reuse && prev.Key == oldKey && prev.EntityCount == len(p.Entities) && prev.ContentHash == p.logicalContentHash
		specs[i] = prev
	}
	if reuse {
		if exists, err := objectExists(ctx, unwrapWriterObjectCache(s.Objects), oldKey); err == nil && exists {
			return nil
		}
	}
	data, err := encodeParquetEntityPage(ctx, mergeEntityPagePack(group), &entityEncodingWorkspaces, s.s3IndexOptimizations)
	if err != nil {
		return err
	}
	size, err := s.putSnapshotPack(ctx, key, data, func(existing []byte) bool {
		for _, p := range group.Pages {
			decoded, err := decodeParquetEntityPage(ctx, existing, c.TenantID, p.Shard, c.Version)
			if err != nil || !indexTenantMatches(decoded.TenantID, c.TenantID) || decoded.Version != c.Version || decoded.Shard != p.Shard || entityPageContentHash(decoded) != p.logicalContentHash {
				return false
			}
		}
		return true
	})
	if err != nil {
		return err
	}
	for i, p := range group.Pages {
		specs[i] = SnapshotEntityPageSpec{Shard: p.Shard, Key: key, Format: IndexFormatParquet, EntityCount: len(p.Entities), ContentHash: p.logicalContentHash, Size: size}
	}
	return nil
}

func (s *TenantStore) writeSnapshotEdgePack(ctx context.Context, c ShardedSnapshotCatalog, group edgeShardDataPackGroup, specs []SnapshotEdgeShardSpec, previous map[string]SnapshotEdgeShardSpec) error {
	first := group.Shards[0]
	key := s.snapshotEdgeShardKey(c.TenantID, c.Version, first.RelationType, group.ID)
	oldKey := previous[first.RelationType+"\x00"+first.Shard].Key
	reuse := oldKey != "" && normalizeReusableSnapshotShardKey(oldKey) == normalizeReusableSnapshotShardKey(key)
	for i := range group.Shards {
		p := &group.Shards[i]
		p.TenantID = c.TenantID
		p.UpdatedAt = c.UpdatedAt
		p.logicalContentHash = edgeShardContentHash(*p)
		prev := previous[p.RelationType+"\x00"+p.Shard]
		reuse = reuse && prev.Key == oldKey && prev.EdgeCount == len(p.Edges) && prev.ContentHash == p.logicalContentHash
		specs[i] = prev
	}
	if reuse {
		if exists, err := objectExists(ctx, unwrapWriterObjectCache(s.Objects), oldKey); err == nil && exists {
			return nil
		}
	}
	data, err := encodeParquetEdgeShard(ctx, mergeEdgeShardPack(group), s.s3IndexOptimizations)
	if err != nil {
		return err
	}
	size, err := s.putSnapshotPack(ctx, key, data, func(existing []byte) bool {
		for _, p := range group.Shards {
			decoded, err := decodeParquetEdgeShard(ctx, existing, c.TenantID, p.RelationType, p.Shard, c.Version)
			if err != nil || !indexTenantMatches(decoded.TenantID, c.TenantID) || decoded.Version != c.Version || decoded.Shard != p.Shard || decoded.RelationType != p.RelationType || edgeShardContentHash(decoded) != p.logicalContentHash {
				return false
			}
		}
		return true
	})
	if err != nil {
		return err
	}
	for i, p := range group.Shards {
		specs[i] = SnapshotEdgeShardSpec{RelationType: p.RelationType, Shard: p.Shard, Key: key, Format: IndexFormatParquet, EdgeCount: len(p.Edges), ContentHash: p.logicalContentHash, Size: size}
	}
	return nil
}

func (s *TenantStore) putSnapshotPack(ctx context.Context, key string, data []byte, equivalent func([]byte) bool) (int64, error) {
	if _, err := s.Objects.PutConditional(ctx, key, data, PutCondition{IfNoneMatch: true}); err == nil {
		return int64(len(data)), nil
	} else if !errors.Is(err, ErrConflict) {
		return 0, err
	}
	existing, err := s.Objects.Get(ctx, key)
	if err != nil {
		return 0, err
	}
	if !bytes.Equal(data, existing) && !equivalent(existing) {
		return 0, fmt.Errorf("%w: object %q already exists with different content", ErrConflict, key)
	}
	return int64(len(existing)), nil
}
