package storage

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"github.com/SamuelSupe/graphdb/v3/internal/storage/parquetio"
	"go.opentelemetry.io/otel/attribute"
)

func (s *TenantStore) ListEntities(ctx context.Context, tenantID string, options EntityScanOptions) (result EntityScanResult, err error) {
	stats := newEntityScanTraceStats()
	ctx, span := startStorageSpan(ctx, "graphdb.storage.scan.entities", entityScanTraceAttrs(tenantID, options)...)
	defer func() {
		span.SetAttributes(append(entityScanResultTraceAttrs(result), stats.attrs()...)...)
		endStorageSpan(span, err)
	}()
	if err := ValidateTenantID(tenantID); err != nil {
		return EntityScanResult{}, err
	}
	ctx, releaseView, err := s.ReadViewContext(ctx, tenantID)
	if err != nil {
		return EntityScanResult{}, err
	}
	defer releaseView()
	binding, err := s.ValidateScanCursor(ctx, tenantID, options.Cursor)
	if err != nil {
		return EntityScanResult{}, err
	}
	defer func() {
		if err == nil {
			result.NextCursor, err = binding.PinGeneration(result.NextCursor)
		}
	}()
	options.normalize()
	cursorVersion, cursorCatalogHash, hasCursorVersion, err := scanCursorPinnedCatalog(options.Cursor)
	if err != nil {
		return EntityScanResult{}, err
	}
	manifestCtx, manifestSpan := startStorageSpan(ctx, "graphdb.storage.scan.entities.get_manifest", tenantTraceAttr(tenantID))
	manifestVersion, manifestErr := s.CurrentVersion(manifestCtx, tenantID)
	manifestSpan.SetAttributes(attribute.Int64("graphdb.scan.manifest_version", manifestVersion))
	endStorageSpan(manifestSpan, manifestErr)
	if manifestErr != nil {
		return EntityScanResult{}, manifestErr
	}
	stats.manifestVersion = manifestVersion
	if hasCursorVersion {
		if options.MinVersion > 0 && cursorVersion < options.MinVersion {
			return EntityScanResult{}, fmt.Errorf("cursor version %d is below required version %d", cursorVersion, options.MinVersion)
		}
		catalogCtx, catalogSpan := startStorageSpan(ctx, "graphdb.storage.scan.entities.get_cursor_catalog",
			tenantTraceAttr(tenantID),
			attribute.Int64("graphdb.scan.cursor_version", cursorVersion),
		)
		catalog, catalogErr := s.GetIndexCatalogSnapshot(catalogCtx, tenantID, cursorVersion, cursorCatalogHash)
		catalogSpan.SetAttributes(
			attribute.Int64("graphdb.scan.catalog_version", catalog.Version),
			attribute.Int("graphdb.scan.catalog_pages", len(catalog.EntityPages)),
		)
		spanErr := catalogErr
		if errors.Is(catalogErr, ErrNotFound) {
			spanErr = nil
		}
		endStorageSpan(catalogSpan, spanErr)
		if catalogErr == nil {
			stats.path = "cursor_index_pages"
			stats.catalogVersion = catalog.Version
			stats.catalogPages = len(catalog.EntityPages)
			cursor, err := parseScanCursor(options.Cursor, cursorVersion, entityScanQueryHash(options))
			if err != nil {
				return EntityScanResult{}, err
			}
			result, ok, err := s.listEntitiesFromPages(ctx, tenantID, cursorVersion, catalog, options, cursor, stats)
			if err != nil {
				return EntityScanResult{}, err
			}
			if ok {
				return result, nil
			}
			stats.fallbackReason = "cursor_page_unavailable"
		} else if !errors.Is(catalogErr, ErrNotFound) {
			return EntityScanResult{}, catalogErr
		}
		if cursorCatalogHash != "" || manifestVersion != cursorVersion {
			return EntityScanResult{}, fmt.Errorf("cursor version %d is no longer available", cursorVersion)
		}
	}
	catalogCtx, catalogSpan := startStorageSpan(ctx, "graphdb.storage.scan.entities.get_catalog",
		tenantTraceAttr(tenantID),
		attribute.Int64("graphdb.scan.max_version", manifestVersion),
	)
	catalog, indexedRead, catalogErr := s.scanCatalog(catalogCtx, tenantID, manifestVersion)
	catalogSpan.SetAttributes(
		attribute.Bool("graphdb.scan.catalog_indexed", indexedRead),
		attribute.Int64("graphdb.scan.catalog_version", catalog.Version),
		attribute.Int("graphdb.scan.catalog_pages", len(catalog.EntityPages)),
	)
	endStorageSpan(catalogSpan, catalogErr)
	if catalogErr != nil {
		return EntityScanResult{}, catalogErr
	}
	stats.catalogVersion = catalog.Version
	stats.catalogPages = len(catalog.EntityPages)
	scanVersion := manifestVersion
	if indexedRead {
		scanVersion = catalog.Version
	} else if stats.fallbackReason == "" {
		stats.fallbackReason = "catalog_unavailable_or_newer"
	}
	// A graph-fallback cursor cannot switch to an older index catalog on its next page.
	if hasCursorVersion && scanVersion != cursorVersion {
		indexedRead = false
		scanVersion = manifestVersion
		stats.fallbackReason = "cursor_graph_version"
	}
	if options.MinVersion > 0 && scanVersion < options.MinVersion {
		indexedRead = false
		scanVersion = manifestVersion
		stats.fallbackReason = "catalog_below_min_version"
	}
	cursor, err := parseScanCursor(options.Cursor, scanVersion, entityScanQueryHash(options))
	if err != nil {
		return EntityScanResult{}, err
	}
	if indexedRead {
		stats.path = "index_pages"
		result, ok, err := s.listEntitiesFromPages(ctx, tenantID, scanVersion, catalog, options, cursor, stats)
		if err != nil {
			return EntityScanResult{}, err
		}
		if ok {
			return result, nil
		}
		stats.fallbackReason = "index_page_unavailable"
	}
	stats.path = "graph_fallback"
	if options.SkipGraphFallback {
		return EntityScanResult{}, ErrGraphScanFallbackRequired
	}
	minVersion := manifestVersion
	if options.MinVersion > minVersion {
		minVersion = options.MinVersion
	}
	loadCtx, loadSpan := startStorageSpan(ctx, "graphdb.storage.scan.entities.load_graph",
		tenantTraceAttr(tenantID),
		attribute.Int64("graphdb.scan.required_version", minVersion),
	)
	g, loaded, loadErr := s.LoadAtLeast(loadCtx, tenantID, minVersion)
	if g != nil {
		loadSpan.SetAttributes(attribute.Int("graphdb.scan.loaded_entities", g.Entities.Len()))
	}
	loadSpan.SetAttributes(attribute.Int64("graphdb.scan.loaded_version", loaded.Version))
	endStorageSpan(loadSpan, loadErr)
	if loadErr != nil {
		return EntityScanResult{}, loadErr
	}
	_, sortSpan := startStorageSpan(ctx, "graphdb.storage.scan.entities.sort_fallback",
		attribute.Int("graphdb.scan.input_entities", g.Entities.Len()),
		attribute.String("graphdb.scan.fallback_strategy", "bounded_heap"),
	)
	result, err = ListEntitiesFromGraph(ctx, tenantID, g, loaded, options)
	if err != nil {
		endStorageSpan(sortSpan, err)
		return EntityScanResult{}, err
	}
	sortSpan.SetAttributes(attribute.Int("graphdb.scan.returned", len(result.Entities)))
	endStorageSpan(sortSpan, nil)
	return result, nil
}

type loadedEntityScanPage struct {
	page       EntityPageData
	data       []byte
	meta       ObjectMeta
	candidates map[string]struct{}
	available  bool
	cached     bool
	skip       bool
}

type entityScanObjectBytes struct {
	data   []byte
	meta   ObjectMeta
	cached bool
}

func (s *TenantStore) listEntitiesFromPages(ctx context.Context, tenantID string, version int64, catalog IndexCatalog, options EntityScanOptions, cursor scanCursor, stats *entityScanTraceStats) (result EntityScanResult, available bool, err error) {
	if stats == nil {
		stats = newEntityScanTraceStats()
	}
	ctx, span := startStorageSpan(ctx, "graphdb.storage.scan.entities.pages",
		tenantTraceAttr(tenantID),
		attribute.Int64("graphdb.scan.version", version),
		attribute.Int("graphdb.scan.catalog_pages", len(catalog.EntityPages)),
	)
	decodeStats := &parquetDecodeTraceStats{}
	ctx = parquetio.WithDecodeTraceStats(ctx, decodeStats)
	defer func() {
		admissions, wait := decodeStats.Snapshot()
		stats.parquetAdmissions += admissions
		stats.parquetAdmissionWait += wait
		span.SetAttributes(append(entityScanResultTraceAttrs(result), stats.attrs()...)...)
		span.SetAttributes(attribute.Bool("graphdb.scan.pages_available", available))
		endStorageSpan(span, err)
	}()

	compiled, err := s.compiledScanCatalog(tenantID, catalog, cursor.CatalogHash)
	if err != nil {
		return EntityScanResult{}, false, err
	}
	items := make([]graph.Entity, 0, normalizedScanLimit(options.Limit)+1)
	lastScanKey := ""
	pageResult := func(hasMore bool) EntityScanResult {
		result := entityScanPage(tenantID, version, items, options, hasMore, compiled.contentHash)
		if hasMore && len(result.Entities) > 0 {
			result.NextCursor = encodeScanCursor(scanCursor{Version: version, CatalogHash: compiled.contentHash, After: lastScanKey, Query: entityScanQueryHash(options)})
		}
		return result
	}
	shards := compiled.entityTargets(options.Shard)
	stats.shardsTotal = len(shards)
	specs := compiled.entitySpecs
	shards = shards[entityScanStart(shards, cursor.After):]
	objectRefCounts := make(map[string]int)
	for _, shard := range shards {
		if spec, ok := specs[shard]; ok && specFormat(spec.Format) == IndexFormatParquet {
			key := firstIndexObjectKey(spec.Objects, "page", s.parquetEntityPageVersionKey(tenantID, version, spec.Shard))
			objectRefCounts[key]++
		}
	}
	candidateScans := make(map[string]parquetEntityCandidateScan)
	objectBytes := make(map[string]entityScanObjectBytes)
	consumePage := func(page EntityPageData, shard string, candidates map[string]struct{}, candidateFiltered bool) bool {
		_, consumeSpan := startStorageSpan(ctx, "graphdb.storage.scan.entities.consume_page", attribute.String("graphdb.scan.shard", shard))
		defer endStorageSpan(consumeSpan, nil)
		stats.pagesConsumed++
		for _, entity := range page.Entities {
			stats.entitiesExamined++
			if candidateFiltered {
				if _, ok := candidates[entity.ID]; !ok {
					continue
				}
			}
			if !entityMatchesScan(entity, options) || scanKey(shard, entity.ID) <= cursor.After {
				continue
			}
			items = append(items, entity)
			if len(items) <= normalizedScanLimit(options.Limit) {
				lastScanKey = scanKey(shard, entity.ID)
			}
			if len(items) > normalizedScanLimit(options.Limit) {
				stats.earlyStop = true
				return true
			}
		}
		return false
	}
	loadPage := func(spec EntityPageSpec, key string) (loaded loadedEntityScanPage, loadErr error) {
		if shouldScanParquetEntityCandidates(options) && objectRefCounts[key] <= 1 && isS3BackedStore(s.Objects) {
			if _, _, cached, _ := s.cachedIndexObject(ctx, "entity_page", tenantID, version, key, spec.ContentHash, spec.SchemaHash); !cached {
				return s.loadLocalEntityPage(ctx, tenantID, version, spec, options, cursor)
			}
		}
		keepPhysicalObject := objectRefCounts[key] > 1
		if object, ok := objectBytes[key]; ok {
			loaded.data = object.data
			loaded.meta = object.meta
			loaded.cached = object.cached
			loaded.available = true
			stats.physicalObjectReuses++
		} else {
			loadCtx, loadSpan := startStorageSpan(ctx, "graphdb.storage.scan.entities.load_object_bytes")
			loaded.data, loaded.meta, loaded.available, loaded.cached, loadErr = s.loadParquetEntityPageObjectBytes(loadCtx, tenantID, version, spec)
			loadSpan.SetAttributes(attribute.Bool("graphdb.scan.raw_cache_hit", loaded.cached), attribute.Bool("graphdb.scan.object_loaded", loaded.available && !loaded.cached))
			endStorageSpan(loadSpan, loadErr)
			if loadErr != nil || !loaded.available {
				return loaded, loadErr
			}
			if keepPhysicalObject {
				objectBytes[key] = entityScanObjectBytes{data: loaded.data, meta: loaded.meta, cached: loaded.cached}
			}
			if loaded.cached {
				stats.rawCacheHits++
			} else {
				stats.objectLoads++
			}
		}
		if shouldScanParquetEntityCandidates(options) {
			stats.candidateFilterRequests++
			scan, ok := candidateScans[key]
			if !ok {
				candidateCtx, candidateSpan := startStorageSpan(ctx, "graphdb.storage.scan.entities.candidate_filter",
					attribute.Int("graphdb.scan.object_bytes", len(loaded.data)),
				)
				started := time.Now()
				scan, loadErr = scanParquetEntityObjectCandidates(candidateCtx, loaded.data, options)
				duration := time.Since(started)
				candidateSpan.SetAttributes(
					attribute.Int("graphdb.scan.candidate_ids_matched", len(scan.IDs)),
					attribute.Int("graphdb.scan.row_groups_read", scan.RowGroupsRead),
					attribute.Int("graphdb.scan.row_groups_skipped", scan.RowGroupsSkipped),
				)
				endStorageSpan(candidateSpan, loadErr)
				if loadErr != nil {
					return loaded, loadErr
				}
				if keepPhysicalObject {
					candidateScans[key] = scan
				}
				stats.candidateObjectScans++
				stats.candidateRowGroupsRead += scan.RowGroupsRead
				stats.candidateRowGroupsSkip += scan.RowGroupsSkipped
				stats.candidateIDsMatched += len(scan.IDs)
				stats.candidateScanDuration += duration
			} else {
				stats.candidateScanReuses++
			}
			loaded.candidates = filterParquetEntityCandidates(scan, spec.Shard, cursor)
			stats.candidateIDsSelected += len(loaded.candidates)
			if len(loaded.candidates) == 0 {
				loaded.skip = true
				return loaded, nil
			}
		}
		decodeCtx, decodeSpan := startStorageSpan(ctx, "graphdb.storage.scan.entities.decode_page",
			attribute.String("graphdb.scan.shard", spec.Shard),
			attribute.Int("graphdb.scan.object_bytes", len(loaded.data)),
		)
		started := time.Now()
		loaded.page, loadErr = decodeParquetEntityPage(decodeCtx, loaded.data, tenantID, spec.Shard, 0)
		duration := time.Since(started)
		stats.parquetDecodes++
		stats.parquetDecodeDuration += duration
		readable := loadErr == nil && entityPageReadable(loaded.page, tenantID, version, spec)
		if readable && spec.ContentHash != "" {
			loaded.page.logicalContentHash = spec.ContentHash
		}
		if decodeSpan.IsRecording() {
			decodeSpan.SetAttributes(
				attribute.Int("graphdb.scan.decoded_entities", len(loaded.page.Entities)),
				attribute.Bool("graphdb.scan.page_readable", readable),
			)
		}
		endStorageSpan(decodeSpan, loadErr)
		return loaded, loadErr
	}

	consumeSpec := func(spec EntityPageSpec, key string, bounds *indexRange) (done, available bool, err error) {
		consume := func(page EntityPageData, candidates map[string]struct{}, filtered bool) (bool, bool, error) {
			if bounds != nil {
				for _, entity := range page.Entities {
					if !bounds.contains(entity.ID) {
						return false, false, fmt.Errorf("entity is outside its index range")
					}
				}
			}
			return consumePage(page, spec.Shard, candidates, filtered), true, ctx.Err()
		}
		if entry, revalidate, hit := s.borrowCachedEntityPage(tenantID, version, key, spec.ContentHash, spec.SchemaHash); hit {
			stats.decodedCacheHits++
			if !revalidate {
				return consume(entry.page, nil, false)
			}
			stats.cacheRevalidations++
			valid := false
			ok, err := s.withParquetEntityPageObject(ctx, tenantID, version, spec, func(page EntityPageData, _ string, validated bool) error {
				if !validated {
					return nil
				}
				valid = true
				var consumeErr error
				done, _, consumeErr = consume(page, nil, false)
				return consumeErr
			})
			return done, ok && valid, err
		}
		stats.decodedCacheMisses++
		loaded, err := loadPage(spec, key)
		if !loaded.available || (err != nil && !loaded.cached) {
			return false, loaded.available, err
		}
		if loaded.skip {
			return false, true, nil
		}
		if (err != nil || !entityPageReadable(loaded.page, tenantID, version, spec)) && loaded.cached {
			s.dropCachedIndexObject("entity_page", tenantID, version, key, spec.ContentHash, spec.SchemaHash)
			delete(candidateScans, key)
			delete(objectBytes, key)
			loaded, err = loadPage(spec, key)
			if err != nil || !loaded.available {
				return false, loaded.available, err
			}
			if loaded.skip {
				return false, true, nil
			}
		}
		if err != nil {
			return false, false, err
		}
		if !entityPageReadable(loaded.page, tenantID, version, spec) {
			return false, false, nil
		}
		done, available, err = consume(loaded.page, loaded.candidates, shouldScanParquetEntityCandidates(options))
		if err != nil {
			return false, false, err
		}
		_, rawSpan := startStorageSpan(ctx, "graphdb.storage.scan.entities.cache_raw_page")
		s.putVerifiedCachedIndexObject("entity_page", tenantID, version, key, spec.ContentHash, spec.SchemaHash, loaded.data, loaded.meta)
		if len(loaded.data) > 0 {
			stats.rawCacheStores++
		}
		endStorageSpan(rawSpan, nil)
		_, cacheSpan := startStorageSpan(ctx, "graphdb.storage.scan.entities.cache_decoded_page")
		s.putCachedEntityPage(tenantID, version, key, spec.ContentHash, spec.SchemaHash, loaded.page, loaded.meta.ETag)
		endStorageSpan(cacheSpan, nil)
		return done, available, nil
	}
	prefetch := rangeScanPrefetch{store: s, ctx: ctx}
	defer prefetch.close()

	for i, shard := range shards {
		stats.shardsVisited++
		spec, ok := specs[shard]
		if !ok {
			return EntityScanResult{}, false, nil
		}
		if hasIndexRanges(spec.Objects) {
			after := ""
			prefix := shard + "\x00"
			if strings.HasPrefix(cursor.After, prefix) {
				after = strings.TrimPrefix(cursor.After, prefix)
			}
			for n := rangeObjectIndex(spec.Objects, after); n < len(spec.Objects); n++ {
				if err := prefetch.entity(tenantID, version, spec, n); err != nil {
					return EntityScanResult{}, false, err
				}
				object := spec.Objects[n]
				stats.markObject(object.Key)
				bounds, _ := objectIndexRange(object)
				done, ok, err := consumeSpec(entityRangeSpec(spec, object), object.Key, &bounds)
				if err != nil || !ok {
					return EntityScanResult{}, false, err
				}
				if done {
					return pageResult(true), true, nil
				}
			}
			continue
		}
		if specFormat(spec.Format) == IndexFormatParquet {
			key := firstIndexObjectKey(spec.Objects, "page", s.parquetEntityPageVersionKey(tenantID, version, spec.Shard))
			stats.markObject(key)
			if i+1 < len(shards) {
				if next, ok := specs[shards[i+1]]; ok && specFormat(next.Format) == IndexFormatParquet {
					nextKey := firstIndexObjectKey(next.Objects, "page", s.parquetEntityPageVersionKey(tenantID, version, next.Shard))
					if nextKey != key {
						s.prefetchParquetEntityPageObject(ctx, tenantID, version, next)
					}
				}
			}
			done, ok, err := consumeSpec(spec, key, nil)
			if count := objectRefCounts[key] - 1; count <= 0 {
				delete(objectRefCounts, key)
				delete(objectBytes, key)
				delete(candidateScans, key)
			} else {
				objectRefCounts[key] = count
			}
			if err != nil || !ok {
				return EntityScanResult{}, ok, err
			}
			if done {
				return pageResult(true), true, nil
			}
			continue
		}
		return EntityScanResult{}, false, nil
	}
	return pageResult(false), true, nil
}

func pageEntities(candidates []graph.Entity, version int64, options EntityScanOptions, cursor scanCursor) ([]graph.Entity, string) {
	items := make([]graph.Entity, 0, normalizedScanLimit(options.Limit)+1)
	for _, entity := range candidates {
		key := scanKey(entityShardID(entity.ID), entity.ID)
		if !entityMatchesScan(entity, options) || key <= cursor.After {
			continue
		}
		items = append(items, entity)
		if len(items) > normalizedScanLimit(options.Limit) {
			break
		}
	}
	page := entityScanPage("", version, items, options, len(items) > normalizedScanLimit(options.Limit), "")
	return page.Entities, page.NextCursor
}

func entityScanPage(tenantID string, version int64, items []graph.Entity, options EntityScanOptions, hasMore bool, catalogHash string) EntityScanResult {
	limit := normalizedScanLimit(options.Limit)
	page := items
	if len(page) > limit {
		page = page[:limit]
	}
	next := ""
	if hasMore && len(page) > 0 {
		last := page[len(page)-1]
		next = encodeScanCursor(scanCursor{Version: version, CatalogHash: catalogHash, After: scanKey(entityShardID(last.ID), last.ID), Query: entityScanQueryHash(options)})
	}
	var entities []graph.Entity
	if options.BorrowReadOnly {
		entities = page
	} else {
		entities = make([]graph.Entity, len(page))
		for i := range page {
			entities[i] = graph.CopyEntity(page[i])
		}
	}
	return EntityScanResult{TenantID: tenantID, Version: version, Entities: entities, NextCursor: next, IndexedRead: true}
}

func entityMatchesScan(entity graph.Entity, options EntityScanOptions) bool {
	if options.Kind != "" && entity.Kind != options.Kind {
		return false
	}
	if options.Shard != "" && !indexShardIDMatches(entity.ID, options.Shard) {
		return false
	}
	return entityMatchesSource(entity, options.Source)
}

func EntityMatchesSource(entity graph.Entity, source string) bool {
	return entityMatchesSource(entity, source)
}

func entityMatchesSource(entity graph.Entity, source string) bool {
	if source == "" {
		return true
	}
	if entity.Source == source || (entity.ExistenceSource != nil && entity.ExistenceSource.Source == source) {
		return true
	}
	for _, item := range entity.Sources {
		if item.Source == source {
			return true
		}
	}
	return false
}

func entityPageReadable(page EntityPageData, tenantID string, version int64, spec EntityPageSpec) bool {
	if !indexTenantMatches(page.TenantID, tenantID) || page.Shard != spec.Shard || page.Version > version {
		return false
	}
	return spec.ContentHash != "" && entityPageContentHash(page) == spec.ContentHash
}

func (options *EntityScanOptions) normalize() {
	options.Kind = strings.TrimSpace(options.Kind)
	options.Source = strings.TrimSpace(options.Source)
	options.Shard = strings.TrimSpace(options.Shard)
}
