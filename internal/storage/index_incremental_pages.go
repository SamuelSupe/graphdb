package storage

import (
	"context"
	"fmt"
	"sort"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

func (s *TenantStore) buildIncrementalEntityPages(ctx context.Context, tenantID string, previousVersion int64, previous []EntityPageSpec, before *graph.Graph, after *graph.Graph, entityIDs []string, version int64, now time.Time) ([]EntityPageData, []EntityPageSpec, error) {
	entityPagesSpan := trace.SpanFromContext(ctx)

	_, planSpan := startStorageSpan(ctx, "graphdb.storage.index_update.entity_pages.plan",
		tenantTraceAttr(tenantID),
		attribute.Int("graphdb.index_update.entity_pages.affected_entities", len(entityIDs)),
		attribute.Int("graphdb.index_update.entity_pages.previous_specs", len(previous)),
	)
	previousByShard := entityPageSpecMap(IndexCatalog{EntityPages: previous})
	changedByShard := map[string][]string{}
	for _, entityID := range entityIDs {
		_, oldOK := before.Entities[entityID]
		_, newOK := after.Entities[entityID]
		if !oldOK && !newOK {
			continue
		}
		shard := entityShardID(entityID)
		changedByShard[shard] = append(changedByShard[shard], entityID)
	}
	shards := sortedStringKeys(changedByShard)
	physicalObjects := map[string]struct{}{}
	previousPagesToLoad := 0
	for _, shard := range shards {
		spec, existed := previousByShard[shard]
		if !existed {
			continue
		}
		previousPagesToLoad++
		key := firstIndexObjectKey(spec.Objects, "page", s.parquetEntityPageVersionKey(tenantID, previousVersion, spec.Shard))
		if key != "" {
			physicalObjects[key] = struct{}{}
		}
	}
	planSpan.SetAttributes(
		attribute.Int("graphdb.index_update.entity_pages.changed_shards", len(shards)),
		attribute.Int("graphdb.index_update.entity_pages.previous_pages_to_load", previousPagesToLoad),
		attribute.Int("graphdb.index_update.entity_pages.unique_physical_objects", len(physicalObjects)),
		attribute.Int("graphdb.index_update.entity_pages.physical_object_reuses", max(previousPagesToLoad-len(physicalObjects), 0)),
	)
	endStorageSpan(planSpan, nil)

	type loadedEntityPage struct {
		page    EntityPageData
		existed bool
	}
	loadedByShard := make(map[string]loadedEntityPage, len(shards))
	loadStats := &entityPageVisitTraceStats{uniqueObjects: map[string]struct{}{}}
	decodeStats := &parquetDecodeTraceStats{}
	loadCtx, loadSpan := startStorageSpan(ctx, "graphdb.storage.index_update.entity_pages.load_previous",
		tenantTraceAttr(tenantID),
		attribute.Int64("graphdb.index_update.entity_pages.previous_version", previousVersion),
		attribute.Int("graphdb.index_update.entity_pages.pages_requested", previousPagesToLoad),
		attribute.Int("graphdb.index_update.entity_pages.unique_physical_objects", len(physicalObjects)),
	)
	loadCtx = withEntityPageVisitTraceStats(loadCtx, loadStats)
	loadCtx = withParquetDecodeTraceStats(loadCtx, decodeStats)
	loadedPages := 0
	loadedEntities := 0
	finishLoadSpan := func(loadErr error) {
		admissions, admissionWait := decodeStats.snapshot()
		decodeWork := loadStats.parquetDecodeDuration - admissionWait
		if decodeWork < 0 {
			decodeWork = 0
		}
		loadSpan.SetAttributes(
			attribute.Bool("graphdb.index_update.phase_success", loadErr == nil),
			attribute.Int("graphdb.index_update.entity_pages.pages_loaded", loadedPages),
			attribute.Int("graphdb.index_update.entity_pages.entities_loaded", loadedEntities),
			attribute.Int("graphdb.index_update.entity_pages.physical_object_reuses", max(previousPagesToLoad-len(physicalObjects), 0)),
			attribute.Int("graphdb.index_update.entity_pages.decoded_cache_hits", loadStats.decodedCacheHits),
			attribute.Int("graphdb.index_update.entity_pages.decoded_cache_misses", loadStats.decodedCacheMisses),
			attribute.Int("graphdb.index_update.entity_pages.raw_cache_hits", loadStats.rawCacheHits),
			attribute.Int("graphdb.index_update.entity_pages.object_loads", loadStats.objectLoads),
			attribute.Int("graphdb.index_update.entity_pages.parquet_decodes", loadStats.parquetDecodes),
			attribute.Int64("graphdb.index_update.entity_pages.parquet_decode_ms", loadStats.parquetDecodeDuration.Milliseconds()),
			attribute.Int("graphdb.index_update.entity_pages.parquet_admissions", admissions),
			attribute.Int64("graphdb.index_update.entity_pages.parquet_admission_wait_ms", admissionWait.Milliseconds()),
			attribute.Int64("graphdb.index_update.entity_pages.parquet_decode_work_ms", decodeWork.Milliseconds()),
		)
		if loadErr != nil {
			loadSpan.SetAttributes(attribute.String("graphdb.index_update.phase_failure_reason", loadErr.Error()))
		}
		// The caller may recover this incremental-build failure by rebuilding
		// all artifacts, so record it as phase data rather than an error status.
		endStorageSpan(loadSpan, nil)
	}
	for _, shard := range shards {
		spec, existed := previousByShard[shard]
		page := EntityPageData{LayoutVersion: CurrentObjectLayoutVersion, TenantID: tenantID, Shard: shard}
		if existed {
			loaded, _, valid, err := s.loadValidatedParquetEntityPageObject(loadCtx, tenantID, previousVersion, spec)
			if err != nil {
				finishLoadSpan(err)
				return nil, nil, err
			}
			if !valid {
				err := fmt.Errorf("incremental entity page %s is not readable at version %d", shard, previousVersion)
				finishLoadSpan(err)
				return nil, nil, err
			}
			page = loaded
			loadedPages++
			loadedEntities += len(page.Entities)
		}
		loadedByShard[shard] = loadedEntityPage{page: page, existed: existed}
	}
	finishLoadSpan(nil)

	_, mergeSpan := startStorageSpan(ctx, "graphdb.storage.index_update.entity_pages.merge_changes",
		tenantTraceAttr(tenantID),
		attribute.Int("graphdb.index_update.entity_pages.changed_shards", len(shards)),
		attribute.Int("graphdb.index_update.entity_pages.affected_entities", len(entityIDs)),
		attribute.Int("graphdb.index_update.entity_pages.entities_loaded", loadedEntities),
	)
	pages := make([]EntityPageData, 0, len(shards))
	removed := map[string]struct{}{}
	outputEntities := 0
	for _, shard := range shards {
		loaded := loadedByShard[shard]
		page := loaded.page
		existed := loaded.existed
		entities := make(map[string]graph.Entity, len(page.Entities)+len(changedByShard[shard]))
		for _, entity := range page.Entities {
			entities[entity.ID] = entity
		}
		for _, entityID := range changedByShard[shard] {
			delete(entities, entityID)
			if entity, ok := after.Entities[entityID]; ok {
				entities[entityID] = graph.CopyEntity(entity)
			} else if !existed {
				err := fmt.Errorf("incremental entity page %s is missing from the previous catalog", shard)
				mergeSpan.SetAttributes(
					attribute.Bool("graphdb.index_update.phase_success", false),
					attribute.String("graphdb.index_update.phase_failure_reason", err.Error()),
				)
				endStorageSpan(mergeSpan, nil)
				return nil, nil, err
			}
		}
		if len(entities) == 0 {
			removed[shard] = struct{}{}
			continue
		}
		page = EntityPageData{
			LayoutVersion: CurrentObjectLayoutVersion,
			TenantID:      tenantID,
			Shard:         shard,
			Entities:      make([]graph.Entity, 0, len(entities)),
			Version:       version,
			UpdatedAt:     now,
		}
		for _, entity := range entities {
			page.Entities = append(page.Entities, entity)
		}
		outputEntities += len(page.Entities)
		pages = append(pages, page)
	}
	mergeSpan.SetAttributes(
		attribute.Bool("graphdb.index_update.phase_success", true),
		attribute.Int("graphdb.index_update.entity_pages.pages_built", len(pages)),
		attribute.Int("graphdb.index_update.entity_pages.pages_removed", len(removed)),
		attribute.Int("graphdb.index_update.entity_pages.entities_output", outputEntities),
	)
	endStorageSpan(mergeSpan, nil)

	_, sortSpan := startStorageSpan(ctx, "graphdb.storage.index_update.entity_pages.sort",
		tenantTraceAttr(tenantID),
		attribute.Int("graphdb.index_update.entity_pages.pages", len(pages)),
		attribute.Int("graphdb.index_update.entity_pages.entities", outputEntities),
	)
	for i := range pages {
		sort.Slice(pages[i].Entities, func(left, right int) bool {
			return pages[i].Entities[left].ID < pages[i].Entities[right].ID
		})
	}
	endStorageSpan(sortSpan, nil)

	_, hashSpan := startStorageSpan(ctx, "graphdb.storage.index_update.entity_pages.content_hash",
		tenantTraceAttr(tenantID),
		attribute.Int("graphdb.index_update.entity_pages.pages", len(pages)),
		attribute.Int("graphdb.index_update.entity_pages.entities", outputEntities),
	)
	rawSpecs := make([]EntityPageSpec, 0, len(pages))
	for i := range pages {
		pages[i].logicalContentHash = entityPageContentHash(pages[i])
		rawSpecs = append(rawSpecs, EntityPageSpec{
			Shard:       pages[i].Shard,
			EntityCount: len(pages[i].Entities),
			ContentHash: pages[i].logicalContentHash,
			UpdatedAt:   now,
		})
	}
	endStorageSpan(hashSpan, nil)

	_, decorateSpan := startStorageSpan(ctx, "graphdb.storage.index_update.entity_pages.decorate_catalog",
		tenantTraceAttr(tenantID),
		attribute.Int("graphdb.index_update.entity_pages.page_specs", len(rawSpecs)),
	)
	mini := IndexCatalog{Version: version, EntityPages: rawSpecs}
	s.decorateIndexCatalog(&mini, tenantID, IndexFormatParquet)
	endStorageSpan(decorateSpan, nil)

	_, specsSpan := startStorageSpan(ctx, "graphdb.storage.index_update.entity_pages.merge_specs",
		tenantTraceAttr(tenantID),
		attribute.Int("graphdb.index_update.entity_pages.previous_specs", len(previous)),
		attribute.Int("graphdb.index_update.entity_pages.replacement_specs", len(mini.EntityPages)),
	)
	decorated := entityPageSpecMap(mini)
	next := make([]EntityPageSpec, 0, len(previous)+len(decorated))
	for _, spec := range previous {
		if _, deleted := removed[spec.Shard]; deleted {
			continue
		}
		if replacement, ok := decorated[spec.Shard]; ok {
			if replacement.ContentHash == spec.ContentHash && replacement.SchemaHash == spec.SchemaHash {
				replacement.Objects = append([]IndexObject(nil), spec.Objects...)
			}
			next = append(next, replacement)
			delete(decorated, spec.Shard)
			continue
		}
		next = append(next, spec)
	}
	for _, shard := range sortedEntityPageSpecKeys(decorated) {
		next = append(next, decorated[shard])
	}
	specsSpan.SetAttributes(attribute.Int("graphdb.index_update.entity_pages.next_specs", len(next)))
	endStorageSpan(specsSpan, nil)

	admissions, admissionWait := decodeStats.snapshot()
	decodeWork := loadStats.parquetDecodeDuration - admissionWait
	if decodeWork < 0 {
		decodeWork = 0
	}
	entityPagesSpan.SetAttributes(
		attribute.Int("graphdb.index_update.entity_pages.changed_shards", len(shards)),
		attribute.Int("graphdb.index_update.entity_pages.unique_physical_objects", len(physicalObjects)),
		attribute.Int("graphdb.index_update.entity_pages.pages_built", len(pages)),
		attribute.Int("graphdb.index_update.entity_pages.entities_loaded", loadedEntities),
		attribute.Int("graphdb.index_update.entity_pages.entities_output", outputEntities),
		attribute.Int("graphdb.index_update.entity_pages.parquet_decodes", loadStats.parquetDecodes),
		attribute.Int64("graphdb.index_update.entity_pages.parquet_decode_ms", loadStats.parquetDecodeDuration.Milliseconds()),
		attribute.Int("graphdb.index_update.entity_pages.parquet_admissions", admissions),
		attribute.Int64("graphdb.index_update.entity_pages.parquet_admission_wait_ms", admissionWait.Milliseconds()),
		attribute.Int64("graphdb.index_update.entity_pages.parquet_decode_work_ms", decodeWork.Milliseconds()),
	)
	return pages, next, nil
}

func sortedEntityPageSpecKeys(values map[string]EntityPageSpec) []string {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}
