package storage

import (
	"context"
	"sort"
	"sync"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

type cachedEntityScanOrder struct {
	mu     sync.RWMutex
	shards [graph.EntityStorageShardCount][]string
	ready  [graph.EntityStorageShardCount]bool
}

func (o *cachedEntityScanOrder) shardIDs(g *graph.Graph, shard int) []string {
	o.mu.RLock()
	if o.ready[shard] {
		ids := o.shards[shard]
		o.mu.RUnlock()
		return ids
	}
	o.mu.RUnlock()

	ids := g.AppendEntityStorageShardIDs(shard, nil)
	sort.Strings(ids)

	o.mu.Lock()
	if !o.ready[shard] {
		o.shards[shard] = ids
		o.ready[shard] = true
	} else {
		ids = o.shards[shard]
	}
	o.mu.Unlock()
	return ids
}

// ListEntitiesFromReadView accepts only a graph borrowed from this cache's
// read-only callbacks. Ordering belongs to that graph instance, so replacement
// at the same version (restore) cannot reuse an earlier ordering. Results are
// owned copies unless options.BorrowReadOnly is set.
func (c *ReaderCache) ListEntitiesFromReadView(ctx context.Context, tenantID string, g *graph.Graph, manifest Manifest, options EntityScanOptions) (EntityScanResult, error) {
	if err := validateGraphScanInput(tenantID, g, manifest, options.MinVersion); err != nil {
		return EntityScanResult{}, err
	}
	if err := ctx.Err(); err != nil {
		return EntityScanResult{}, err
	}
	options.normalize()
	cursor, err := parseScanCursor(options.Cursor, manifest.Version, entityScanQueryHash(options))
	if err != nil {
		return EntityScanResult{}, err
	}
	if g.Entities.Has("") {
		return ListEntitiesFromGraph(ctx, tenantID, g, manifest, options)
	}
	order := c.readViewEntityScanOrder(tenantID, g)
	if order == nil {
		return ListEntitiesFromGraph(ctx, tenantID, g, manifest, options)
	}

	startShard := 0
	endShard := graph.EntityStorageShardCount
	if options.Shard != "" {
		idx, ok := graph.ParseEntityStorageShardIndex(options.Shard)
		if !ok {
			return ListEntitiesFromGraph(ctx, tenantID, g, manifest, options)
		}
		startShard = idx
		endShard = idx + 1
	}

	afterGroup := ""
	afterID := ""
	if cursor.After != "" {
		afterPos, valid := parseScanPosition(cursor.After)
		if !valid {
			return ListEntitiesFromGraph(ctx, tenantID, g, manifest, options)
		}
		afterGroup = afterPos.group
		afterID = afterPos.id
		if afterIdx, ok := graph.ParseEntityStorageShardIndex(afterPos.group); ok {
			if afterIdx > startShard {
				startShard = afterIdx
			}
		} else {
			for startShard < endShard && graph.EntityStorageShardName(startShard) < afterPos.group {
				startShard++
			}
		}
	}

	limit := normalizedScanLimit(options.Limit)
	items := make([]graph.Entity, 0, min(g.Entities.Len(), limit+1))
	checked := 0
	filterShard := options.Shard != ""
	for shard := startShard; shard < endShard; shard++ {
		if err := ctx.Err(); err != nil {
			return EntityScanResult{}, err
		}
		ids := order.shardIDs(g, shard)
		if len(ids) == 0 {
			continue
		}
		startIdx := 0
		if afterGroup != "" && graph.EntityStorageShardName(shard) == afterGroup {
			startIdx = sort.SearchStrings(ids, afterID)
			for startIdx < len(ids) && ids[startIdx] <= afterID {
				startIdx++
			}
		}
		for i := startIdx; i < len(ids); i++ {
			checked++
			if checked&255 == 0 {
				if err := ctx.Err(); err != nil {
					return EntityScanResult{}, err
				}
			}
			entity := g.Entities.At(ids[i])
			if options.Kind != "" && entity.Kind != options.Kind {
				continue
			}
			if !filterShard && options.Shard != "" && !indexShardIDMatches(entity.ID, options.Shard) {
				continue
			}
			if options.Source != "" && !entityMatchesSource(entity, options.Source) {
				continue
			}
			items = append(items, entity)
			if len(items) > limit {
				goto done
			}
		}
	}
done:
	page := entityScanPage("", manifest.Version, items, options, len(items) > limit, "")
	return EntityScanResult{TenantID: tenantID, Version: manifest.Version, Entities: page.Entities, NextCursor: page.NextCursor}, ctx.Err()
}

func (c *ReaderCache) readViewEntityScanOrder(tenantID string, g *graph.Graph) *cachedEntityScanOrder {
	c.mu.RLock()
	entry, ok := c.entries[tenantID]
	if !ok || entry.graph != g {
		c.mu.RUnlock()
		return nil
	}
	if order := entry.entityScanOrder; order != nil {
		c.mu.RUnlock()
		return order
	}
	c.mu.RUnlock()

	c.mu.Lock()
	defer c.mu.Unlock()
	entry, ok = c.entries[tenantID]
	if !ok || entry.graph != g {
		return nil
	}
	if order := entry.entityScanOrder; order != nil {
		return order
	}
	// Reserve for up to all 64 shard ID slices; ID strings are borrowed from the
	// immutable graph. If the reader cache is full, the bounded heap fallback runs.
	bytes := int64(g.Entities.Len())*16 + 2048
	if bytes > c.MaxBytes-c.bytes {
		return nil
	}
	order := &cachedEntityScanOrder{}
	entry.entityScanOrder = order
	entry.bytes += bytes
	c.bytes += bytes
	c.entries[tenantID] = entry
	return order
}
