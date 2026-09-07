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
	if before.Version != previousVersion || after.Version != version {
		return nil, nil, fmt.Errorf("incremental entity pages require graph versions %d and %d", previousVersion, version)
	}
	entityPagesSpan := trace.SpanFromContext(ctx)
	entityPagesSpan.SetAttributes(
		attribute.String("graphdb.index_update.entity_pages.build_source", "graph"),
		attribute.Int("graphdb.index_update.entity_pages.object_loads", 0),
		attribute.Int("graphdb.index_update.entity_pages.parquet_decodes", 0),
	)

	_, planSpan := startStorageSpan(ctx, "graphdb.storage.index_update.entity_pages.plan",
		tenantTraceAttr(tenantID),
		attribute.Int("graphdb.index_update.entity_pages.affected_entities", len(entityIDs)),
		attribute.Int("graphdb.index_update.entity_pages.previous_specs", len(previous)),
	)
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
	planSpan.SetAttributes(
		attribute.Int("graphdb.index_update.entity_pages.changed_shards", len(shards)),
		attribute.Int("graphdb.index_update.entity_pages.previous_pages_to_load", 0),
	)
	endStorageSpan(planSpan, nil)
	if len(shards) == 0 {
		return nil, previous, ctx.Err()
	}

	// The commit already owns the authoritative graph. Rebuilding only the
	// affected shards avoids reading and decoding their previous packed pages.
	_, collectSpan := startStorageSpan(ctx, "graphdb.storage.index_update.entity_pages.collect_from_graph",
		tenantTraceAttr(tenantID),
		attribute.Int64("graphdb.index_update.entity_pages.source_version", after.Version),
		attribute.Int("graphdb.index_update.entity_pages.changed_shards", len(shards)),
	)
	entitiesByShard := make(map[string][]graph.Entity, len(shards))
	checked, collected := 0, 0
	finishCollectSpan := func(collectErr error) {
		collectSpan.SetAttributes(
			attribute.Bool("graphdb.index_update.phase_success", collectErr == nil),
			attribute.Int("graphdb.index_update.entity_pages.graph_entities_scanned", checked),
			attribute.Int("graphdb.index_update.entity_pages.entities_collected", collected),
		)
		if collectErr != nil {
			collectSpan.SetAttributes(attribute.String("graphdb.index_update.phase_failure_reason", collectErr.Error()))
		}
		// The caller may recover an incremental-build failure with a full rebuild.
		endStorageSpan(collectSpan, nil)
	}
	for id, entity := range after.Entities {
		checked++
		if checked&255 == 0 {
			if err := ctx.Err(); err != nil {
				finishCollectSpan(err)
				return nil, nil, err
			}
		}
		shard := entityShardID(id)
		if _, changed := changedByShard[shard]; changed {
			entitiesByShard[shard] = append(entitiesByShard[shard], graph.CopyEntity(entity))
			collected++
		}
	}
	finishCollectSpan(nil)

	_, mergeSpan := startStorageSpan(ctx, "graphdb.storage.index_update.entity_pages.merge_changes",
		tenantTraceAttr(tenantID),
		attribute.Int("graphdb.index_update.entity_pages.changed_shards", len(shards)),
		attribute.Int("graphdb.index_update.entity_pages.affected_entities", len(entityIDs)),
		attribute.Int("graphdb.index_update.entity_pages.entities_collected", collected),
	)
	pages := make([]EntityPageData, 0, len(shards))
	removed := map[string]struct{}{}
	outputEntities := 0
	for _, shard := range shards {
		if err := ctx.Err(); err != nil {
			mergeSpan.SetAttributes(
				attribute.Bool("graphdb.index_update.phase_success", false),
				attribute.String("graphdb.index_update.phase_failure_reason", err.Error()),
			)
			endStorageSpan(mergeSpan, nil)
			return nil, nil, err
		}
		entities := entitiesByShard[shard]
		if len(entities) == 0 {
			removed[shard] = struct{}{}
			continue
		}
		page := EntityPageData{
			LayoutVersion: CurrentObjectLayoutVersion,
			TenantID:      tenantID,
			Shard:         shard,
			Entities:      entities,
			Version:       version,
			UpdatedAt:     now,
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
	s.decorateIndexCatalog(&mini, tenantID)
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

	entityPagesSpan.SetAttributes(
		attribute.Int("graphdb.index_update.entity_pages.changed_shards", len(shards)),
		attribute.Int("graphdb.index_update.entity_pages.pages_built", len(pages)),
		attribute.Int("graphdb.index_update.entity_pages.graph_entities_scanned", checked),
		attribute.Int("graphdb.index_update.entity_pages.entities_output", outputEntities),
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
