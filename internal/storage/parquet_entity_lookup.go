package storage

import (
	"context"
	"errors"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

func (l *PersistedIndexLookup) getEntityByIDFromParquetPage(ctx context.Context, id string, fields []string, spec EntityPageSpec) (graph.Entity, bool, error) {
	page, ok, err := l.loadParquetEntityPage(ctx, spec)
	if err != nil {
		if ctx.Err() != nil {
			return graph.Entity{}, false, err
		}
		return graph.Entity{}, false, nil
	}
	if !ok {
		return graph.Entity{}, false, nil
	}
	entity, ok := page.findEntity(id)
	if !ok {
		return graph.Entity{}, false, nil
	}
	return trimEntityFields(entity, fields), true, nil
}

func (l *PersistedIndexLookup) getEntityFromParquetPage(ctx context.Context, record EntityRecord, fields []string, spec EntityPageSpec) (graph.Entity, bool, error) {
	if record.Page != spec.Shard {
		return graph.Entity{}, false, nil
	}
	matched, err := l.entityRecordMatchesPage(ctx, record)
	if err != nil {
		if ctx.Err() != nil {
			return graph.Entity{}, false, err
		}
		return graph.Entity{}, false, nil
	}
	if !matched || record.Entity.ID != record.ID {
		return graph.Entity{}, false, nil
	}
	return trimEntityFields(record.Entity, fields), true, nil
}

func (l *PersistedIndexLookup) loadParquetEntityPage(ctx context.Context, spec EntityPageSpec) (EntityPageData, bool, error) {
	page, err := l.loadEntityPage(ctx, spec.Shard)
	if errors.Is(err, ErrNotFound) {
		return EntityPageData{}, false, nil
	}
	if err != nil {
		return EntityPageData{}, false, err
	}
	return page, true, nil
}

func (s *TenantStore) loadParquetEntityPageObject(ctx context.Context, tenantID string, version int64, spec EntityPageSpec) (EntityPageData, string, bool, error) {
	var result EntityPageData
	var resultETag string
	ok, err := s.withParquetEntityPageObject(ctx, tenantID, version, spec, func(page EntityPageData, etag string, _ bool) error {
		result = copyEntityPage(page)
		resultETag = etag
		return nil
	})
	return result, resultETag, ok, err
}

// borrowValidatedParquetEntityPageObject returns an immutable page. Point lookup
// indexes may retain it, but must copy projected entities before returning them.
func (s *TenantStore) borrowValidatedParquetEntityPageObject(ctx context.Context, tenantID string, version int64, spec EntityPageSpec) (EntityPageData, string, bool, error) {
	return s.borrowEntityPageInBatch(ctx, tenantID, version, spec, nil)
}

// A batch worker walks one immutable object in order. Never share a
// decoded shard or a content hash across catalog entries. Retain at most
// one small body per worker, and only until this pack is consumed.
type entityBatchRead struct {
	key string
	entityPageBytes
	checkedAt time.Time
}

func (s *TenantStore) borrowEntityPageInBatch(ctx context.Context, tenantID string, version int64, spec EntityPageSpec, pack *entityBatchRead) (EntityPageData, string, bool, error) {
	var result EntityPageData
	var resultETag string
	valid := false
	ok, err := s.visitEntityPageInBatch(ctx, tenantID, version, spec, pack, func(page EntityPageData, etag string, validated bool) error {
		if validated {
			result = page
			resultETag = etag
			valid = true
		}
		return nil
	})
	return result, resultETag, ok && valid, err
}

func (s *TenantStore) withParquetEntityPageObject(ctx context.Context, tenantID string, version int64, spec EntityPageSpec, visit func(EntityPageData, string, bool) error) (bool, error) {
	return s.visitEntityPageInBatch(ctx, tenantID, version, spec, nil, visit)
}

func (s *TenantStore) visitEntityPageInBatch(ctx context.Context, tenantID string, version int64, spec EntityPageSpec, pack *entityBatchRead, visit func(EntityPageData, string, bool) error) (bool, error) {
	if hasIndexRanges(spec.Objects) {
		page, ok, err := s.loadEntityRangePage(ctx, tenantID, version, spec)
		if err != nil || !ok {
			return ok, err
		}
		return true, visit(page, "", true)
	}
	traceStats := entityPageVisitTraceStatsFromContext(ctx)
	key := s.entityPageObjectKey(tenantID, version, spec)
	if pack != nil && pack.key != key {
		pack = nil
	}
	if entry, revalidate, ok := s.borrowCachedEntityPage(tenantID, version, key, spec.ContentHash, spec.SchemaHash); ok && entry.page.Shard == spec.Shard {
		if traceStats != nil {
			traceStats.decodedCacheHits++
		}
		page, etag := entry.page, entry.etag
		cacheValid := true
		if revalidate {
			if traceStats != nil {
				traceStats.cacheRevalidations++
			}
			var meta ObjectMeta
			var checkedAt time.Time
			var err error
			if pack != nil && etag != "" && pack.meta.ETag == etag && !pack.checkedAt.IsZero() && time.Since(pack.checkedAt) < s.entityPageCache.revalidateAfter {
				meta, checkedAt = pack.meta, pack.checkedAt
			} else {
				meta, err = s.revalidateIndexMeta(ctx, key)
				checkedAt = time.Now()
				if pack != nil {
					*pack = entityBatchRead{key: key, entityPageBytes: entityPageBytes{meta: meta}, checkedAt: checkedAt}
				}
			}
			missing := errors.Is(err, ErrNotFound)
			if err != nil && !missing {
				return false, err
			}
			if missing || meta.ETag != etag || etag == "" {
				if traceStats != nil {
					traceStats.cacheInvalidations++
				}
				s.invalidateStaleIndex("entity_page", tenantID, version, key, spec.ContentHash, spec.SchemaHash)
				if missing {
					return false, nil
				}
				cacheValid = false
			} else {
				s.entityPageCache.markValidated(s.entityPageObjectCacheKey(tenantID, version, key, spec.ContentHash, spec.SchemaHash), meta.ETag, checkedAt)
				etag = meta.ETag
			}
		}
		if cacheValid {
			// Pages enter this cache only after tenant/version/content/schema checks.
			// The immutable cache key plus ETag revalidation preserves that result,
			// so recomputing the full logical page hash on every hit is redundant.
			return true, visit(page, etag, true)
		}
	}
	if traceStats != nil {
		traceStats.decodedCacheMisses++
	}
	var object entityPageBytes
	if pack != nil && pack.data != nil {
		object = pack.entityPageBytes
		if traceStats != nil {
			traceStats.physicalObjectReuses++
		}
	} else {
		var ok bool
		var err error
		object, ok, err = s.loadParquetEntityPageObjectBytes(ctx, tenantID, version, spec)
		if err != nil || !ok {
			return ok, err
		}
		// Cached bytes retain the normal per-shard validation retry.
		// Even a GET may come from a lower cache, so it cannot satisfy a
		// subsequent expired shard's remote HEAD.
		if pack != nil && !object.cached && len(object.data) <= 2<<20 && object.meta.ETag != "" {
			*pack = entityBatchRead{key: key, entityPageBytes: object}
		}
		if traceStats != nil {
			traceStats.recordRead(object.cached)
		}
	}
	page, err := s.decodeAndCacheEntityPage(ctx, tenantID, version, spec, object)
	readable := err == nil && entityPageReadable(page, tenantID, version, spec)
	if !readable && object.cached {
		s.dropCachedIndexObject("entity_page", tenantID, version, key, spec.ContentHash, spec.SchemaHash)
		var ok bool
		object, ok, err = s.loadParquetEntityPageObjectBytes(ctx, tenantID, version, spec)
		if err != nil || !ok {
			return ok, err
		}
		if traceStats != nil {
			traceStats.recordRead(object.cached)
		}
		page, err = s.decodeAndCacheEntityPage(ctx, tenantID, version, spec, object)
		readable = err == nil && entityPageReadable(page, tenantID, version, spec)
	}
	if err != nil {
		return false, err
	}
	return true, visit(page, object.meta.ETag, readable)
}

func (stats *entityPageVisitTraceStats) recordRead(cached bool) {
	if cached {
		stats.rawCacheHits++
	} else {
		stats.objectLoads++
	}
}

func (s *TenantStore) loadParquetEntityPageObjectBytes(ctx context.Context, tenantID string, version int64, spec EntityPageSpec) (entityPageBytes, bool, error) {
	key := s.entityPageObjectKey(tenantID, version, spec)
	object := entityPageBytes{fill: s.indexFills.observe()}
	var err error
	object.data, object.meta, object.cached, err = s.cachedIndexObject(ctx, "entity_page", tenantID, version, key, spec.ContentHash, spec.SchemaHash)
	if err != nil || object.cached {
		return object, object.cached, err
	}
	object.fill = s.indexFills.observe()
	object.data, object.meta, err = s.Objects.GetWithMeta(ctx, key)
	if errors.Is(err, ErrNotFound) {
		return entityPageBytes{}, false, nil
	}
	return object, err == nil, err
}

func (s *TenantStore) inspectParquetObject(ctx context.Context, data []byte, tenantID string, object IndexObject, item *IndexInspectionObject) {
	switch object.Codec {
	case parquetSecondaryIndexCodec:
		index, err := decodeParquetSecondaryIndex(
			ctx,
			data,
			tenantID,
			object.inspectKind,
			object.inspectField,
			0,
			object.inspectUnique,
		)
		if err != nil {
			item.InspectionError = err.Error()
			return
		}
		item.ObjectKind = "secondary-index"
		item.Codec = parquetSecondaryIndexCodec
		entryCount, _ := secondaryIndexCounts(index)
		item.RowCount = entryCount
		item.ContentHash = secondaryIndexContentHash(index)
	case parquetEdgeShardCodec:
		shard, err := decodeParquetEdgeShard(ctx, data, tenantID, object.inspectRelationType, object.inspectShard, 0)
		if err != nil {
			item.InspectionError = err.Error()
			return
		}
		item.ObjectKind = "edge-shard"
		item.Codec = parquetEdgeShardCodec
		item.RowCount = len(shard.Edges)
		item.ContentHash = edgeShardContentHash(shard)
	case parquetEntityPageCodec, "":
		page, err := decodeParquetEntityPage(ctx, data, tenantID, object.inspectShard, 0)
		if err != nil {
			item.InspectionError = err.Error()
			return
		}
		item.ObjectKind = "entity-page"
		item.Codec = parquetEntityPageCodec
		item.RowCount = len(page.Entities)
		item.ContentHash = entityPageContentHash(page)
	default:
		item.InspectionError = "unsupported parquet codec " + object.Codec
		return
	}
	item.HashMatches = object.ContentHash != "" && item.ContentHash == object.ContentHash
}
