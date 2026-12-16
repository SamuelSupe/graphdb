package storage

import (
	"context"
	"sort"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

type cachedEntityScanOrder struct {
	mu     sync.RWMutex
	shards [graph.EntityStorageShardCount][]string
	ready  [graph.EntityStorageShardCount]bool
	first  atomic.Pointer[borrowedEntityPage]
}

type borrowedEntityPage struct {
	options EntityScanOptions
	page    EntityScanResult
}

// The graph already owns all nested maps and strings. Charge the additional
// slice and key to its reader entry. A cold first page must not evict a graph.
func (c *ReaderCache) keepFirstPage(order *cachedEntityScanOrder, options EntityScanOptions, page EntityScanResult) {
	if len(page.Entities) == 0 || len(page.NextCursor) > 4096 || order.first.Load() != nil {
		return
	}
	// Conservative weight per shallow entity header plus copied filter strings.
	bytes := int64(cap(page.Entities))*288 + int64(512+len(page.TenantID)+len(page.NextCursor)+len(options.Kind)+len(options.Source)+len(options.Shard))
	c.mu.Lock()
	defer c.mu.Unlock()
	entry, ok := c.entries[page.TenantID]
	if !ok || entry.entityScanOrder != order || bytes > c.MaxBytes-c.bytes || order.first.Load() != nil {
		return
	}
	options.Kind = strings.Clone(options.Kind)
	options.Source = strings.Clone(options.Source)
	options.Shard = strings.Clone(options.Shard)
	page.TenantID = strings.Clone(page.TenantID)
	page.Entities = page.Entities[:len(page.Entities):len(page.Entities)]
	order.first.Store(&borrowedEntityPage{options: options, page: page})
	entry.bytes += bytes
	c.entries[page.TenantID] = entry
	c.bytes += bytes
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
	var cursor scanCursor
	if options.Cursor != "" {
		parsed, err := parseScanCursor(options.Cursor, manifest.Version, entityScanQueryHash(options))
		if err != nil {
			return EntityScanResult{}, err
		}
		cursor = parsed
	}
	if g.Entities.Has("") {
		return ListEntitiesFromGraph(ctx, tenantID, g, manifest, options)
	}
	order := c.readViewEntityScanOrder(tenantID, g)
	if order == nil {
		return ListEntitiesFromGraph(ctx, tenantID, g, manifest, options)
	}

	reuse := options.BorrowReadOnly && options.Cursor == "" && normalizedScanLimit(options.Limit) <= 256 &&
		len(options.Kind)+len(options.Source)+len(options.Shard) <= 1024 && c.Store != nil && c.Store.s3IndexOptimizations
	if reuse {
		// The minimum version was already checked above. Never share a
		// cursor pinned by the caller, only this graph's unbound page.
		options.MinVersion = 0
		options.Limit = normalizedScanLimit(options.Limit)
		if first := order.first.Load(); first != nil && first.options == options && first.page.Version == manifest.Version {
			return first.page, ctx.Err()
		}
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
		afterPos, valid := parseEntityScanPosition(cursor.After)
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
	result := EntityScanResult{TenantID: tenantID, Version: manifest.Version, Entities: page.Entities, NextCursor: page.NextCursor}
	if reuse && ctx.Err() == nil {
		c.keepFirstPage(order, options, result)
	}
	return result, ctx.Err()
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
