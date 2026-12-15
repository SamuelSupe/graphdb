package storage

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/otel/trace"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"github.com/SamuelSupe/graphdb/v3/internal/storage/parquetio"

	"go.opentelemetry.io/otel/attribute"
)

const (
	snapshotFormatParquetSharded   = "parquet-sharded"
	snapshotSchemaFormatParquet    = "parquet"
	defaultSnapshotLoadConcurrency = 8
	snapshotPartConcurrency        = 4
)

type snapshotPartLoadStats struct {
	objectLoadDuration time.Duration
	decodeDuration     time.Duration
	cacheHit           bool
	decodeWait         time.Duration
	sharedWait         time.Duration
	shared             bool
}

type snapshotCatalogLoadStats struct {
	objectLoadDuration time.Duration
	decodeDuration     time.Duration
	sortDuration       time.Duration
	cacheHits          int
	entities           int
	edges              int
	decodeWait         time.Duration
	sharedWait         time.Duration
	sharedLoads        int
}

func (stats *snapshotCatalogLoadStats) add(part snapshotPartLoadStats) {
	stats.objectLoadDuration += part.objectLoadDuration
	stats.decodeDuration += part.decodeDuration
	stats.decodeWait += part.decodeWait
	stats.sharedWait += part.sharedWait
	if part.shared {
		stats.sharedLoads++
	}
	if part.cacheHit {
		stats.cacheHits++
	}
}

func runSnapshotParts(ctx context.Context, count int, fn func(context.Context, int) error) error {
	return runSnapshotPartsWithConcurrency(ctx, count, snapshotPartConcurrency, fn)
}

func runSnapshotPartsWithConcurrency(ctx context.Context, count, concurrency int, fn func(context.Context, int) error) error {
	if count == 0 {
		return nil
	}
	workCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	workers := min(parquetio.ControlLoadConcurrency(ctx, max(1, concurrency)), count)
	jobs := make(chan int)
	errCh := make(chan error, 1)
	var group sync.WaitGroup
	group.Add(workers)
	for range workers {
		go func() {
			defer group.Done()
			for {
				select {
				case <-workCtx.Done():
					return
				case index, ok := <-jobs:
					if !ok {
						return
					}
					if err := runSnapshotPart(workCtx, index, fn); err != nil {
						select {
						case errCh <- err:
						default:
						}
						cancel()
						return
					}
				}
			}
		}()
	}

dispatch:
	for index := 0; index < count; index++ {
		select {
		case jobs <- index:
		case <-workCtx.Done():
			break dispatch
		}
	}
	close(jobs)
	group.Wait()
	select {
	case err := <-errCh:
		return err
	default:
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return nil
}

func runSnapshotPart(ctx context.Context, index int, fn func(context.Context, int) error) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("panic: %v", recovered)
		}
	}()
	return fn(ctx, index)
}

type ShardedSnapshotCatalog struct {
	LayoutVersion int                      `json:"layout_version,omitempty"`
	TenantID      string                   `json:"tenant_id,omitempty"`
	Key           string                   `json:"key,omitempty"`
	Version       int64                    `json:"version"`
	Format        string                   `json:"format"`
	Schema        SnapshotSchemaSpec       `json:"schema"`
	EntityPages   []SnapshotEntityPageSpec `json:"entity_pages,omitempty"`
	EdgeShards    []SnapshotEdgeShardSpec  `json:"edge_shards,omitempty"`
	UpdatedAt     time.Time                `json:"updated_at"`
}

type SnapshotSchemaSpec struct {
	Key         string `json:"key"`
	Format      string `json:"format"`
	ContentHash string `json:"content_hash,omitempty"`
}

type SnapshotEntityPageSpec struct {
	Shard       string `json:"shard"`
	Key         string `json:"key"`
	Format      string `json:"format"`
	EntityCount int    `json:"entity_count"`
	ContentHash string `json:"content_hash,omitempty"`
	Size        int64  `json:"size,omitempty"`
}

type SnapshotEdgeShardSpec struct {
	RelationType string `json:"relation_type"`
	Shard        string `json:"shard"`
	Key          string `json:"key"`
	Format       string `json:"format"`
	EdgeCount    int    `json:"edge_count"`
	ContentHash  string `json:"content_hash,omitempty"`
	Size         int64  `json:"size,omitempty"`
}

type snapshotSchemaData struct {
	LayoutVersion int                  `json:"layout_version,omitempty"`
	TenantID      string               `json:"tenant_id,omitempty"`
	Version       int64                `json:"version"`
	CITypes       []graph.CIType       `json:"ci_types,omitempty"`
	RelationTypes []graph.RelationType `json:"relation_types,omitempty"`
	UpdatedAt     time.Time            `json:"updated_at"`
}

func (s *TenantStore) putShardedSnapshot(ctx context.Context, tenantID string, snapshot graph.Snapshot) (ShardedSnapshotCatalog, error) {
	updatedAt := stableSnapshotUpdatedAt(snapshot)
	schema := snapshotSchemaData{
		LayoutVersion: CurrentObjectLayoutVersion,
		TenantID:      tenantID,
		Version:       snapshot.Version,
		CITypes:       append([]graph.CIType(nil), snapshot.CITypes...),
		RelationTypes: cloneNonNilRelationTypes(snapshot.RelationTypes),
		UpdatedAt:     updatedAt,
	}
	schemaKey := s.snapshotSchemaKey(tenantID, snapshot.Version)
	if err := s.putSnapshotSchemaIfAbsentOrSame(ctx, schemaKey, schema); err != nil {
		return ShardedSnapshotCatalog{}, err
	}
	catalog := ShardedSnapshotCatalog{
		LayoutVersion: CurrentObjectLayoutVersion,
		TenantID:      tenantID,
		Key:           s.snapshotCatalogKey(tenantID, snapshot.Version),
		Version:       snapshot.Version,
		Format:        snapshotFormatParquetSharded,
		Schema:        SnapshotSchemaSpec{Key: schemaKey, Format: snapshotSchemaFormatParquet, ContentHash: snapshotSchemaContentHash(schema)},
		UpdatedAt:     updatedAt,
	}
	now := mutationTime(ctx)
	var entityPages []EntityPageData
	var edgeShards []EdgeShardData
	var buildWG sync.WaitGroup
	buildWG.Add(2)
	go func() {
		defer buildWG.Done()
		entityPages = buildEntityPagesFromEntities(snapshot.Entities, snapshot.Version, now)
	}()
	go func() {
		defer buildWG.Done()
		edgeShards = buildEdgeShardsFromEdges(snapshot.Edges, snapshot.Version, now)
	}()
	buildWG.Wait()
	if len(entityPages) > 0 {
		catalog.EntityPages = make([]SnapshotEntityPageSpec, len(entityPages))
	}
	if len(edgeShards) > 0 {
		catalog.EdgeShards = make([]SnapshotEdgeShardSpec, len(edgeShards))
	}
	// Incremental dirty-shard snapshot compaction: load previous sharded snapshot
	// catalog (if any) so unchanged entity pages and edge shards reuse their
	// immutable Parquet objects without re-encoding or uploading to S3.
	var prevEntityByShard map[string]SnapshotEntityPageSpec
	var prevEdgeByKey map[string]SnapshotEdgeShardSpec
	if prevCat, _, prevErr := s.CurrentShardedSnapshotCatalog(withExpectedObjectNotFound(ctx), tenantID); prevErr == nil && prevCat.Version > 0 && prevCat.Version < snapshot.Version {
		if len(prevCat.EntityPages) > 0 {
			prevEntityByShard = make(map[string]SnapshotEntityPageSpec, len(prevCat.EntityPages))
			for _, ep := range prevCat.EntityPages {
				if ep.Shard != "" && ep.Key != "" && ep.ContentHash != "" && ep.Format == IndexFormatParquet {
					prevEntityByShard[ep.Shard] = ep
				}
			}
		}
		if len(prevCat.EdgeShards) > 0 {
			prevEdgeByKey = make(map[string]SnapshotEdgeShardSpec, len(prevCat.EdgeShards))
			for _, es := range prevCat.EdgeShards {
				if es.Shard != "" && es.Key != "" && es.ContentHash != "" && es.Format == IndexFormatParquet {
					prevEdgeByKey[es.RelationType+"\x00"+es.Shard] = es
				}
			}
		}
	}
	rawObjects := unwrapWriterObjectCache(s.Objects)
	if err := s.runFileWriteJobs(ctx, len(entityPages)+len(edgeShards), func(workCtx context.Context, index int) error {
		if index < len(entityPages) {
			page := entityPages[index]
			page.TenantID = tenantID
			page.UpdatedAt = updatedAt
			page.logicalContentHash = entityPageContentHash(page)
			if prev, ok := prevEntityByShard[page.Shard]; ok && prev.ContentHash == page.logicalContentHash && prev.EntityCount == len(page.Entities) {
				if exists, exErr := objectExists(workCtx, rawObjects, prev.Key); exErr == nil && exists {
					catalog.EntityPages[index] = prev
					return nil
				}
			}
			key := s.snapshotEntityPageKey(tenantID, snapshot.Version, page.Shard)
			objSize, err := s.putSnapshotParquetEntityPageIfAbsentOrSame(workCtx, key, tenantID, page)
			if err != nil {
				return err
			}
			catalog.EntityPages[index] = SnapshotEntityPageSpec{
				Shard:       page.Shard,
				Key:         key,
				Format:      IndexFormatParquet,
				EntityCount: len(page.Entities),
				ContentHash: page.logicalContentHash,
				Size:        objSize,
			}
			return nil
		}
		index -= len(entityPages)
		shard := edgeShards[index]
		shard.TenantID = tenantID
		shard.UpdatedAt = updatedAt
		shard.logicalContentHash = edgeShardContentHash(shard)
		if prev, ok := prevEdgeByKey[shard.RelationType+"\x00"+shard.Shard]; ok && prev.ContentHash == shard.logicalContentHash && prev.EdgeCount == len(shard.Edges) {
			if exists, exErr := objectExists(workCtx, rawObjects, prev.Key); exErr == nil && exists {
				catalog.EdgeShards[index] = prev
				return nil
			}
		}
		key := s.snapshotEdgeShardKey(tenantID, snapshot.Version, shard.RelationType, shard.Shard)
		objSize, err := s.putSnapshotParquetEdgeShardIfAbsentOrSame(workCtx, key, tenantID, shard)
		if err != nil {
			return err
		}
		catalog.EdgeShards[index] = SnapshotEdgeShardSpec{
			RelationType: shard.RelationType,
			Shard:        shard.Shard,
			Key:          key,
			Format:       IndexFormatParquet,
			EdgeCount:    len(shard.Edges),
			ContentHash:  shard.logicalContentHash,
			Size:         objSize,
		}
		return nil
	}); err != nil {
		return ShardedSnapshotCatalog{}, err
	}
	if err := s.putShardedSnapshotCatalogIfAbsentOrSame(ctx, catalog.Key, catalog); err != nil {
		return ShardedSnapshotCatalog{}, err
	}
	return catalog, nil
}

// verifyReusedShardedSnapshotObjects checks under tenant maintenance lock (before
// publishing the compacted manifest) that every older-version reused shard still
// exists on authoritative storage (closing the TOCTOU window against concurrent GC).
func (s *TenantStore) verifyReusedShardedSnapshotObjects(ctx context.Context, tenantID string, catalog ShardedSnapshotCatalog) error {
	ownPrefix := s.snapshotVersionPrefix(tenantID, catalog.Version) + "/"
	var reused []string
	for _, p := range catalog.EntityPages {
		if p.Key != "" && !strings.HasPrefix(p.Key, ownPrefix) {
			reused = append(reused, p.Key)
		}
	}
	for _, e := range catalog.EdgeShards {
		if e.Key != "" && !strings.HasPrefix(e.Key, ownPrefix) {
			reused = append(reused, e.Key)
		}
	}
	if len(reused) == 0 {
		return nil
	}
	rawObjects := unwrapWriterObjectCache(s.Objects)
	for _, key := range reused {
		exists, err := objectExists(ctx, rawObjects, key)
		if err != nil {
			return err
		}
		if !exists {
			return fmt.Errorf("%w: reused snapshot shard %q disappeared before manifest publish", ErrConflict, key)
		}
	}
	return nil
}

func stableSnapshotUpdatedAt(snapshot graph.Snapshot) time.Time {
	var out time.Time
	for _, entity := range snapshot.Entities {
		if entity.UpdatedAt.After(out) {
			out = entity.UpdatedAt
		}
	}
	for _, edge := range snapshot.Edges {
		if edge.UpdatedAt.After(out) {
			out = edge.UpdatedAt
		}
	}
	return out.UTC()
}

func (s *TenantStore) getShardedSnapshotCatalog(ctx context.Context, tenantID string, key string) (ShardedSnapshotCatalog, error) {
	if err := s.validateTenantObjectKey(tenantID, key); err != nil {
		return ShardedSnapshotCatalog{}, err
	}
	data, err := s.Objects.Get(ctx, key)
	if err != nil {
		return ShardedSnapshotCatalog{}, err
	}
	catalog, err := decodeShardedSnapshotCatalogObject(ctx, data)
	if err != nil {
		return ShardedSnapshotCatalog{}, err
	}
	if catalog.TenantID != "" && catalog.TenantID != tenantID {
		return ShardedSnapshotCatalog{}, fmt.Errorf("snapshot catalog tenant mismatch: key tenant %q object %q contains tenant %q", tenantID, key, catalog.TenantID)
	}
	// Older compactors published a schema-only snapshot before the first
	// commit. Accept that exact layout and still load and verify its schema.
	if catalog.Version <= 0 {
		legacyEmpty := catalog.Version == 0 && catalog.TenantID == tenantID &&
			catalog.Key == key && key == s.snapshotCatalogKey(tenantID, 0) &&
			catalog.Format == snapshotFormatParquetSharded && catalog.Schema.Format == snapshotSchemaFormatParquet &&
			catalog.Schema.Key == s.snapshotSchemaKey(tenantID, 0) && catalog.Schema.ContentHash != "" &&
			len(catalog.EntityPages) == 0 && len(catalog.EdgeShards) == 0
		if !legacyEmpty {
			return ShardedSnapshotCatalog{}, ErrNotFound
		}
	}
	if catalog.TenantID == "" {
		catalog.TenantID = tenantID
	}
	if catalog.Key == "" {
		catalog.Key = key
	}
	return catalog, nil
}

func (s *TenantStore) CurrentShardedSnapshotCatalog(ctx context.Context, tenantID string) (catalog ShardedSnapshotCatalog, manifest Manifest, err error) {
	ctx, span := startStorageSpan(ctx, "graphdb.storage.snapshot.current_catalog", tenantTraceAttr(tenantID))
	defer func() {
		span.SetAttributes(
			attribute.Bool("graphdb.snapshot.catalog_available", err == nil),
			attribute.Int64("graphdb.snapshot.catalog_version", catalog.Version),
			attribute.Int64("graphdb.snapshot.manifest_version", manifest.Version),
			attribute.Int("graphdb.snapshot.entity_pages", len(catalog.EntityPages)),
			attribute.Int("graphdb.snapshot.edge_shards", len(catalog.EdgeShards)),
		)
		spanErr := err
		if errors.Is(err, ErrNotFound) {
			spanErr = nil
		}
		endStorageSpan(span, spanErr)
	}()
	if err := ValidateTenantID(tenantID); err != nil {
		return ShardedSnapshotCatalog{}, Manifest{}, err
	}
	manifest, _, err = s.getManifest(ctx, tenantID)
	if err != nil {
		return ShardedSnapshotCatalog{}, Manifest{}, err
	}
	if manifest.SnapshotCatalogKey == "" {
		return ShardedSnapshotCatalog{}, manifest, ErrNotFound
	}
	catalog, err = s.getShardedSnapshotCatalog(ctx, tenantID, manifest.SnapshotCatalogKey)
	if err != nil {
		return ShardedSnapshotCatalog{}, manifest, err
	}
	if catalog.Version != manifest.SnapshotVersion {
		return ShardedSnapshotCatalog{}, manifest, fmt.Errorf("snapshot catalog version mismatch: manifest snapshot version %d catalog version %d", manifest.SnapshotVersion, catalog.Version)
	}
	if catalog.Version > manifest.Version {
		return ShardedSnapshotCatalog{}, manifest, fmt.Errorf("snapshot catalog version %d is ahead of manifest version %d", catalog.Version, manifest.Version)
	}
	return catalog, manifest, nil
}

func (s *TenantStore) loadSnapshotFromCatalog(ctx context.Context, tenantID string, catalog ShardedSnapshotCatalog) (snapshot graph.Snapshot, stats snapshotCatalogLoadStats, err error) {
	if err := s.validateTenantObjectKey(tenantID, catalog.Schema.Key); err != nil {
		return graph.Snapshot{}, stats, err
	}
	schemaCtx, schemaSpan := startStorageSpan(ctx, "graphdb.storage.load_snapshot_schema",
		tenantTraceAttr(tenantID),
		attribute.Int64("graphdb.snapshot.version", catalog.Version),
	)
	objectStarted := time.Now()
	data, err := s.Objects.Get(schemaCtx, catalog.Schema.Key)
	stats.objectLoadDuration += time.Since(objectStarted)
	if err != nil {
		endStorageSpan(schemaSpan, err)
		return graph.Snapshot{}, stats, err
	}
	decodeStarted := time.Now()
	schemaDecode := &parquetDecodeTraceStats{}
	schema, err := decodeSnapshotSchemaObject(parquetio.WithDecodeTraceStats(schemaCtx, schemaDecode), data)
	stats.decodeDuration += time.Since(decodeStarted)
	_, stats.decodeWait = schemaDecode.Snapshot()
	schemaSpan.SetAttributes(
		attribute.Int64("graphdb.snapshot.object_load_ms", stats.objectLoadDuration.Milliseconds()),
		attribute.Int64("graphdb.snapshot.parquet_decode_ms", stats.decodeDuration.Milliseconds()),
		attribute.Int64("graphdb.snapshot.parquet_admission_wait_ms", stats.decodeWait.Milliseconds()),
	)
	endStorageSpan(schemaSpan, err)
	if err != nil {
		return graph.Snapshot{}, stats, err
	}
	if schema.TenantID != "" && schema.TenantID != tenantID {
		return graph.Snapshot{}, stats, fmt.Errorf("snapshot schema tenant mismatch: key tenant %q object %q contains tenant %q", tenantID, catalog.Schema.Key, schema.TenantID)
	}
	if catalog.Version == 0 && (schema.Version != 0 || schema.TenantID != tenantID || snapshotSchemaContentHash(schema) != catalog.Schema.ContentHash) {
		return graph.Snapshot{}, stats, fmt.Errorf("version-zero snapshot schema mismatch for tenant %q", tenantID)
	}
	snapshot = graph.Snapshot{
		Version:       catalog.Version,
		CITypes:       append([]graph.CIType(nil), schema.CITypes...),
		RelationTypes: cloneNonNilRelationTypes(schema.RelationTypes),
	}
	pages, shards, partStats, err := s.loadSnapshotParts(ctx, tenantID, catalog)
	stats.objectLoadDuration += partStats.objectLoadDuration
	stats.decodeDuration += partStats.decodeDuration
	stats.decodeWait += partStats.decodeWait
	stats.sharedWait += partStats.sharedWait
	stats.sharedLoads += partStats.sharedLoads
	stats.cacheHits += partStats.cacheHits
	if err != nil {
		return graph.Snapshot{}, stats, err
	}
	if partStats.entities > 0 {
		snapshot.Entities = make([]graph.Entity, 0, partStats.entities)
	}
	if partStats.edges > 0 {
		snapshot.Edges = make([]graph.Edge, 0, partStats.edges)
	}
	for _, page := range pages {
		snapshot.Entities = append(snapshot.Entities, page.Entities...)
	}
	for _, shard := range shards {
		snapshot.Edges = append(snapshot.Edges, shard.Edges...)
	}
	_, sortSpan := startStorageSpan(ctx, "graphdb.storage.load_snapshot_sort",
		tenantTraceAttr(tenantID),
		attribute.Int("graphdb.snapshot.entities", len(snapshot.Entities)),
		attribute.Int("graphdb.snapshot.edges", len(snapshot.Edges)),
	)
	sortStarted := time.Now()
	var sortGroup sync.WaitGroup
	sortGroup.Go(func() {
		sort.Slice(snapshot.Entities, func(i, j int) bool { return snapshot.Entities[i].ID < snapshot.Entities[j].ID })
	})
	sort.Slice(snapshot.Edges, func(i, j int) bool { return snapshot.Edges[i].ID < snapshot.Edges[j].ID })
	sortGroup.Wait()
	stats.sortDuration = time.Since(sortStarted)
	stats.entities = len(snapshot.Entities)
	stats.edges = len(snapshot.Edges)
	sortSpan.SetAttributes(attribute.Int64("graphdb.snapshot.sort_ms", stats.sortDuration.Milliseconds()))
	endStorageSpan(sortSpan, nil)
	return snapshot, stats, nil
}

func (s *TenantStore) loadSnapshotParts(ctx context.Context, tenantID string, catalog ShardedSnapshotCatalog) ([]EntityPageData, []EdgeShardData, snapshotCatalogLoadStats, error) {
	concurrency := s.snapshotLoadConcurrency()
	_, pageSpan := startStorageSpan(ctx, "graphdb.storage.load_snapshot_entity_pages",
		tenantTraceAttr(tenantID),
		attribute.Int64("graphdb.snapshot.version", catalog.Version),
		attribute.Int("graphdb.snapshot.entity_pages", len(catalog.EntityPages)),
		attribute.Int("graphdb.snapshot.load_concurrency", concurrency),
	)
	_, shardSpan := startStorageSpan(ctx, "graphdb.storage.load_snapshot_edge_shards",
		tenantTraceAttr(tenantID),
		attribute.Int64("graphdb.snapshot.version", catalog.Version),
		attribute.Int("graphdb.snapshot.edge_shards", len(catalog.EdgeShards)),
		attribute.Int("graphdb.snapshot.load_concurrency", concurrency),
	)
	pages := make([]EntityPageData, len(catalog.EntityPages))
	shards := make([]EdgeShardData, len(catalog.EdgeShards))
	pageParts := make([]snapshotPartLoadStats, len(pages))
	shardParts := make([]snapshotPartLoadStats, len(shards))
	// Entity and edge objects share one limit, including while their reads overlap.
	err := runSnapshotPartsWithConcurrency(ctx, len(pages)+len(shards), concurrency, func(workCtx context.Context, index int) error {
		if index < len(pages) {
			pageSpec := catalog.EntityPages[index]
			if err := s.validateTenantObjectKey(tenantID, pageSpec.Key); err != nil {
				return err
			}
			page, part, err := s.loadSnapshotEntityPageMeasured(trace.ContextWithSpan(workCtx, pageSpan), tenantID, catalog.Version, pageSpec, true)
			pageParts[index] = part
			if err != nil {
				return err
			}
			if !shardedEntityPageReadable(page, tenantID, catalog.Version, pageSpec) {
				return fmt.Errorf("snapshot entity page %q failed validation", pageSpec.Key)
			}
			pages[index] = page
			return nil
		}
		index -= len(pages)
		shardSpec := catalog.EdgeShards[index]
		if err := s.validateTenantObjectKey(tenantID, shardSpec.Key); err != nil {
			return err
		}
		shard, part, err := s.loadSnapshotEdgeShardMeasured(trace.ContextWithSpan(workCtx, shardSpan), tenantID, catalog.Version, shardSpec, true)
		shardParts[index] = part
		if err != nil {
			return err
		}
		if !shardedEdgeShardReadable(shard, tenantID, catalog.Version, shardSpec) {
			return fmt.Errorf("snapshot edge shard %q failed validation", shardSpec.Key)
		}
		shards[index] = shard
		return nil
	})
	pageStats, shardStats := snapshotCatalogLoadStats{}, snapshotCatalogLoadStats{}
	for i, part := range pageParts {
		pageStats.add(part)
		pageStats.entities += len(pages[i].Entities)
	}
	for i, part := range shardParts {
		shardStats.add(part)
		shardStats.edges += len(shards[i].Edges)
	}
	pageSpan.SetAttributes(
		attribute.Int("graphdb.snapshot.entities", pageStats.entities),
		attribute.Int("graphdb.snapshot.cache_hits", pageStats.cacheHits),
		attribute.Int64("graphdb.snapshot.object_load_total_ms", pageStats.objectLoadDuration.Milliseconds()),
		attribute.Int64("graphdb.snapshot.parquet_decode_total_ms", pageStats.decodeDuration.Milliseconds()),
	)
	pageSpan.SetAttributes(snapshotDecodeTimingAttrs(pageStats)...)
	shardSpan.SetAttributes(
		attribute.Int("graphdb.snapshot.edges", shardStats.edges),
		attribute.Int("graphdb.snapshot.cache_hits", shardStats.cacheHits),
		attribute.Int64("graphdb.snapshot.object_load_total_ms", shardStats.objectLoadDuration.Milliseconds()),
		attribute.Int64("graphdb.snapshot.parquet_decode_total_ms", shardStats.decodeDuration.Milliseconds()),
	)
	shardSpan.SetAttributes(snapshotDecodeTimingAttrs(shardStats)...)
	endStorageSpan(pageSpan, err)
	endStorageSpan(shardSpan, err)
	stats := snapshotCatalogLoadStats{
		objectLoadDuration: pageStats.objectLoadDuration + shardStats.objectLoadDuration,
		decodeDuration:     pageStats.decodeDuration + shardStats.decodeDuration,
		decodeWait:         pageStats.decodeWait + shardStats.decodeWait,
		sharedWait:         pageStats.sharedWait + shardStats.sharedWait,
		sharedLoads:        pageStats.sharedLoads + shardStats.sharedLoads,
		cacheHits:          pageStats.cacheHits + shardStats.cacheHits,
		entities:           pageStats.entities,
		edges:              shardStats.edges,
	}
	return pages, shards, stats, err
}

func snapshotDecodeTimingAttrs(stats snapshotCatalogLoadStats) []attribute.KeyValue {
	return []attribute.KeyValue{
		attribute.Int64("graphdb.snapshot.parquet_admission_wait_total_ms", stats.decodeWait.Milliseconds()),
		// Elapsed decode/row conversion time excluding semaphore admission, not CPU time.
		attribute.Int64("graphdb.snapshot.parquet_active_total_ms", max(0, stats.decodeDuration-stats.decodeWait).Milliseconds()),
		attribute.Int64("graphdb.snapshot.shared_load_wait_total_ms", stats.sharedWait.Milliseconds()),
		attribute.Int("graphdb.snapshot.shared_loads", stats.sharedLoads),
	}
}

func (s *TenantStore) snapshotLoadConcurrency() int {
	if s.SnapshotLoadConcurrency <= 0 {
		return defaultSnapshotLoadConcurrency
	}
	return s.SnapshotLoadConcurrency
}

func (s *TenantStore) loadSnapshotEntityPage(ctx context.Context, tenantID string, version int64, spec SnapshotEntityPageSpec) (EntityPageData, error) {
	page, _, err := s.loadSnapshotEntityPageMeasured(ctx, tenantID, version, spec, false)
	return page, err
}

func (s *TenantStore) loadSnapshotEntityPageMeasured(ctx context.Context, tenantID string, version int64, spec SnapshotEntityPageSpec, allowCache bool) (EntityPageData, snapshotPartLoadStats, error) {
	if !allowCache || spec.Format != IndexFormatParquet {
		return s.readSnapshotEntityPage(ctx, tenantID, version, spec, false)
	}
	key := ""
	if spec.ContentHash != "" {
		key = "entity\x00" + entityPageCacheKey(tenantID, version, spec.Key, spec.ContentHash, parquetEntityPageSchemaHash()) + "\x00" + spec.Shard
	}
	result, err := s.snapshotLoads.do(ctx, key, func() (snapshotLoadResult, error) {
		page, stats, err := s.readSnapshotEntityPage(ctx, tenantID, version, spec, true)
		return snapshotLoadResult{page: page, stats: stats}, err
	})
	s.recordIndexCache(tenantID, "snapshot_entity", snapshotCacheStatus(result.stats, err))
	return copyEntityPage(result.page), result.stats, err
}

func (s *TenantStore) readSnapshotEntityPage(ctx context.Context, tenantID string, version int64, spec SnapshotEntityPageSpec, allowCache bool) (EntityPageData, snapshotPartLoadStats, error) {
	stats := snapshotPartLoadStats{}
	if spec.Format != IndexFormatParquet {
		return EntityPageData{}, stats, fmt.Errorf("unsupported snapshot entity page format %q: only parquet pages are readable", spec.Format)
	}
	schemaHash := parquetEntityPageSchemaHash()
	if allowCache {
		if entry, _, ok := s.borrowCachedEntityPage(tenantID, version, spec.Key, spec.ContentHash, schemaHash); ok {
			stats.cacheHit = true
			return entry.page, stats, nil
		}
	}
	started := time.Now()
	decodeStats := &parquetDecodeTraceStats{}
	decodeCtx, reader, err := openParquetDecodeReader(withObjectSizeHint(parquetio.WithDecodeTraceStats(ctx, decodeStats), spec.Key, spec.Size), s.Objects, spec.Key)
	_, stats.decodeWait = decodeStats.Snapshot()
	stats.decodeDuration = stats.decodeWait
	stats.objectLoadDuration = time.Since(started) - stats.decodeWait
	if err != nil {
		return EntityPageData{}, stats, err
	}
	defer reader.Close()
	started = time.Now()
	page, err := decodeParquetEntityPageReader(decodeCtx, reader.source, tenantID, spec.Shard, version)
	stats.decodeDuration += time.Since(started)
	if err == nil && shardedEntityPageReadable(page, tenantID, version, spec) {
		s.putCachedEntityPage(tenantID, version, spec.Key, spec.ContentHash, schemaHash, page, "")
	}
	return page, stats, err
}

func (s *TenantStore) loadSnapshotEdgeShard(ctx context.Context, tenantID string, version int64, spec SnapshotEdgeShardSpec) (EdgeShardData, error) {
	// Integrity/health checks must still read storage, not a decoded cache.
	shard, _, err := s.loadSnapshotEdgeShardMeasured(ctx, tenantID, version, spec, false)
	return shard, err
}

func (s *TenantStore) loadSnapshotEdgeShardMeasured(ctx context.Context, tenantID string, version int64, spec SnapshotEdgeShardSpec, allowCache bool) (EdgeShardData, snapshotPartLoadStats, error) {
	if !allowCache || spec.Format != IndexFormatParquet {
		return s.readSnapshotEdgeShard(ctx, tenantID, version, spec, false)
	}
	key := ""
	if spec.ContentHash != "" {
		key = snapshotEdgeCacheKey(tenantID, version, spec)
	}
	result, err := s.snapshotLoads.do(ctx, key, func() (snapshotLoadResult, error) {
		shard, stats, err := s.readSnapshotEdgeShard(ctx, tenantID, version, spec, true)
		return snapshotLoadResult{shard: shard, stats: stats}, err
	})
	s.recordIndexCache(tenantID, "snapshot_edge", snapshotCacheStatus(result.stats, err))
	result.shard.Edges = copyEdgeSlice(result.shard.Edges)
	return result.shard, result.stats, err
}

func (s *TenantStore) readSnapshotEdgeShard(ctx context.Context, tenantID string, version int64, spec SnapshotEdgeShardSpec, allowCache bool) (EdgeShardData, snapshotPartLoadStats, error) {
	stats := snapshotPartLoadStats{}
	if spec.Format != IndexFormatParquet {
		return EdgeShardData{}, stats, fmt.Errorf("unsupported snapshot edge shard format %q: only parquet shards are readable", spec.Format)
	}
	key := snapshotEdgeCacheKey(tenantID, version, spec)
	if allowCache && spec.ContentHash != "" {
		if shard, ok := s.borrowedSnapshotEdgeShard(key); ok {
			stats.cacheHit = true
			return shard, stats, nil
		}
	}
	started := time.Now()
	decodeStats := &parquetDecodeTraceStats{}
	decodeCtx, reader, err := openParquetDecodeReader(withObjectSizeHint(parquetio.WithDecodeTraceStats(ctx, decodeStats), spec.Key, spec.Size), s.Objects, spec.Key)
	_, stats.decodeWait = decodeStats.Snapshot()
	stats.decodeDuration = stats.decodeWait
	stats.objectLoadDuration = time.Since(started) - stats.decodeWait
	if err != nil {
		return EdgeShardData{}, stats, err
	}
	defer reader.Close()
	started = time.Now()
	shard, err := decodeParquetEdgeShardReader(decodeCtx, reader.source, tenantID, spec.RelationType, spec.Shard, version)
	stats.decodeDuration += time.Since(started)
	if err == nil && spec.ContentHash != "" && shardedEdgeShardReadable(shard, tenantID, version, spec) {
		s.putSnapshotEdgeShard(key, shard)
	}
	return shard, stats, err
}

func snapshotCacheStatus(stats snapshotPartLoadStats, err error) string {
	if err != nil {
		return "error"
	}
	if stats.shared {
		return "shared"
	}
	if stats.cacheHit {
		return "hit"
	}
	return "miss"
}

func (s *TenantStore) putSnapshotParquetEntityPageIfAbsentOrSame(ctx context.Context, key string, tenantID string, page EntityPageData) (int64, error) {
	data, err := marshalParquetEntityPage(ctx, page)
	if err != nil {
		return 0, err
	}
	if _, err := s.Objects.PutConditional(ctx, key, data, PutCondition{IfNoneMatch: true}); err == nil {
		return int64(len(data)), nil
	} else if !errors.Is(err, ErrConflict) {
		return 0, err
	}
	existing, err := s.Objects.Get(ctx, key)
	if err != nil {
		return 0, err
	}
	decoded, err := decodeParquetEntityPage(ctx, existing, tenantID, page.Shard, page.Version)
	if err != nil || entityPageContentHash(decoded) != entityPageContentHash(page) {
		return 0, fmt.Errorf("%w: object %q already exists with different content", ErrConflict, key)
	}
	return int64(len(existing)), nil
}

func (s *TenantStore) putSnapshotParquetEdgeShardIfAbsentOrSame(ctx context.Context, key string, tenantID string, shard EdgeShardData) (int64, error) {
	data, err := marshalParquetEdgeShard(ctx, shard)
	if err != nil {
		return 0, err
	}
	if _, err := s.Objects.PutConditional(ctx, key, data, PutCondition{IfNoneMatch: true}); err == nil {
		return int64(len(data)), nil
	} else if !errors.Is(err, ErrConflict) {
		return 0, err
	}
	existing, err := s.Objects.Get(ctx, key)
	if err != nil {
		return 0, err
	}
	decoded, err := decodeParquetEdgeShard(ctx, existing, tenantID, shard.RelationType, shard.Shard, shard.Version)
	if err != nil || edgeShardContentHash(decoded) != edgeShardContentHash(shard) {
		return 0, fmt.Errorf("%w: object %q already exists with different content", ErrConflict, key)
	}
	return int64(len(existing)), nil
}

func shardedEntityPageReadable(page EntityPageData, tenantID string, version int64, spec SnapshotEntityPageSpec) bool {
	return indexTenantMatches(page.TenantID, tenantID) &&
		page.Shard == spec.Shard &&
		page.Version > 0 && page.Version <= version &&
		spec.ContentHash != "" &&
		entityPageContentHash(page) == spec.ContentHash
}

func shardedEdgeShardReadable(shard EdgeShardData, tenantID string, version int64, spec SnapshotEdgeShardSpec) bool {
	return indexTenantMatches(shard.TenantID, tenantID) &&
		shard.RelationType == spec.RelationType &&
		shard.Shard == spec.Shard &&
		shard.Version > 0 && shard.Version <= version &&
		spec.ContentHash != "" &&
		edgeShardContentHash(shard) == spec.ContentHash
}

// SnapshotIndexCatalogAtVersion exposes an immutable compacted snapshot through
// the persisted-index reader. It is safe only for an exact snapshot version.
func (s *TenantStore) SnapshotIndexCatalogAtVersion(ctx context.Context, tenantID string, version int64) (indexCatalog IndexCatalog, err error) {
	ctx, span := startStorageSpan(ctx, "graphdb.storage.snapshot.index_catalog",
		tenantTraceAttr(tenantID),
		attribute.Int64("graphdb.snapshot.version", version),
	)
	defer func() {
		span.SetAttributes(
			attribute.Bool("graphdb.snapshot.index_catalog_available", err == nil),
			attribute.Int("graphdb.snapshot.entity_pages", len(indexCatalog.EntityPages)),
			attribute.Int("graphdb.snapshot.edge_shards", len(indexCatalog.EdgeShards)),
		)
		spanErr := err
		if errors.Is(err, ErrNotFound) {
			spanErr = nil
		}
		endStorageSpan(span, spanErr)
	}()
	if err := ValidateTenantID(tenantID); err != nil {
		return IndexCatalog{}, err
	}
	if version <= 0 {
		return IndexCatalog{}, ErrNotFound
	}
	catalog, err := s.getShardedSnapshotCatalog(ctx, tenantID, s.snapshotCatalogKey(tenantID, version))
	if err != nil {
		return IndexCatalog{}, err
	}
	if catalog.Version != version {
		return IndexCatalog{}, ErrNotFound
	}
	indexCatalog = IndexCatalog{
		LayoutVersion: catalog.LayoutVersion,
		TenantID:      tenantID,
		Version:       version,
		UpdatedAt:     catalog.UpdatedAt,
	}
	for _, page := range catalog.EntityPages {
		indexCatalog.EntityPages = append(indexCatalog.EntityPages, EntityPageSpec{
			Shard:       page.Shard,
			Format:      IndexFormatParquet,
			Codec:       parquetEntityPageCodec,
			Objects:     []IndexObject{{Role: "page", Key: page.Key, Format: IndexFormatParquet, Codec: parquetEntityPageCodec, RowCount: page.EntityCount, ContentHash: page.ContentHash, SchemaHash: parquetEntityPageSchemaHash(), Size: page.Size}},
			RowCount:    page.EntityCount,
			EntityCount: page.EntityCount,
			ContentHash: page.ContentHash,
			SchemaHash:  parquetEntityPageSchemaHash(),
			UpdatedAt:   catalog.UpdatedAt,
		})
	}
	for _, shard := range catalog.EdgeShards {
		indexCatalog.EdgeShards = append(indexCatalog.EdgeShards, EdgeShard{
			RelationType: shard.RelationType,
			Shard:        shard.Shard,
			Format:       IndexFormatParquet,
			Codec:        parquetEdgeShardCodec,
			Objects:      []IndexObject{{Role: "shard", Key: shard.Key, Format: IndexFormatParquet, Codec: parquetEdgeShardCodec, RowCount: shard.EdgeCount, ContentHash: shard.ContentHash, SchemaHash: parquetEdgeShardSchemaHash(), Size: shard.Size}},
			RowCount:     shard.EdgeCount,
			EdgeCount:    shard.EdgeCount,
			ContentHash:  shard.ContentHash,
			SchemaHash:   parquetEdgeShardSchemaHash(),
			UpdatedAt:    catalog.UpdatedAt,
		})
	}
	return indexCatalog, nil
}
