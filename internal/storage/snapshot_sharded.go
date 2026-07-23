package storage

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"

	"go.opentelemetry.io/otel/attribute"
	"golang.org/x/sync/errgroup"
)

const (
	snapshotFormatParquetSharded   = "parquet-sharded"
	snapshotSchemaFormatParquet    = "parquet"
	defaultSnapshotLoadConcurrency = 8
)

type snapshotPartLoadStats struct {
	objectLoadDuration time.Duration
	decodeDuration     time.Duration
	cacheHit           bool
}

type snapshotCatalogLoadStats struct {
	objectLoadDuration time.Duration
	decodeDuration     time.Duration
	sortDuration       time.Duration
	cacheHits          int
	entities           int
	edges              int
}

func (stats *snapshotCatalogLoadStats) add(part snapshotPartLoadStats) {
	stats.objectLoadDuration += part.objectLoadDuration
	stats.decodeDuration += part.decodeDuration
	if part.cacheHit {
		stats.cacheHits++
	}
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
}

type SnapshotEdgeShardSpec struct {
	RelationType string `json:"relation_type"`
	Shard        string `json:"shard"`
	Key          string `json:"key"`
	Format       string `json:"format"`
	EdgeCount    int    `json:"edge_count"`
	ContentHash  string `json:"content_hash,omitempty"`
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
		RelationTypes: append([]graph.RelationType(nil), snapshot.RelationTypes...),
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
	for _, page := range buildEntityPagesFromEntities(snapshot.Entities, snapshot.Version) {
		page.TenantID = tenantID
		page.UpdatedAt = updatedAt
		key := s.snapshotEntityPageKey(tenantID, snapshot.Version, page.Shard)
		if err := s.putSnapshotParquetEntityPageIfAbsentOrSame(ctx, key, tenantID, page); err != nil {
			return ShardedSnapshotCatalog{}, err
		}
		catalog.EntityPages = append(catalog.EntityPages, SnapshotEntityPageSpec{
			Shard:       page.Shard,
			Key:         key,
			Format:      IndexFormatParquet,
			EntityCount: len(page.Entities),
			ContentHash: entityPageContentHash(page),
		})
	}
	for _, shard := range buildEdgeShardsFromEdges(snapshot.Edges, snapshot.Version) {
		shard.TenantID = tenantID
		shard.UpdatedAt = updatedAt
		key := s.snapshotEdgeShardKey(tenantID, snapshot.Version, shard.RelationType, shard.Shard)
		if err := s.putSnapshotParquetEdgeShardIfAbsentOrSame(ctx, key, tenantID, shard); err != nil {
			return ShardedSnapshotCatalog{}, err
		}
		catalog.EdgeShards = append(catalog.EdgeShards, SnapshotEdgeShardSpec{
			RelationType: shard.RelationType,
			Shard:        shard.Shard,
			Key:          key,
			Format:       IndexFormatParquet,
			EdgeCount:    len(shard.Edges),
			ContentHash:  edgeShardContentHash(shard),
		})
	}
	if err := s.putShardedSnapshotCatalogIfAbsentOrSame(ctx, catalog.Key, catalog); err != nil {
		return ShardedSnapshotCatalog{}, err
	}
	return catalog, nil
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
	if catalog.TenantID == "" {
		catalog.TenantID = tenantID
	}
	if catalog.Key == "" {
		catalog.Key = key
	}
	if catalog.Version <= 0 {
		return ShardedSnapshotCatalog{}, ErrNotFound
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
			Objects:     []IndexObject{{Role: "page", Key: page.Key, Format: IndexFormatParquet, Codec: parquetEntityPageCodec, RowCount: page.EntityCount, ContentHash: page.ContentHash, SchemaHash: parquetEntityPageSchemaHash()}},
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
			Objects:      []IndexObject{{Role: "shard", Key: shard.Key, Format: IndexFormatParquet, Codec: parquetEdgeShardCodec, RowCount: shard.EdgeCount, ContentHash: shard.ContentHash, SchemaHash: parquetEdgeShardSchemaHash()}},
			RowCount:     shard.EdgeCount,
			EdgeCount:    shard.EdgeCount,
			ContentHash:  shard.ContentHash,
			SchemaHash:   parquetEdgeShardSchemaHash(),
			UpdatedAt:    catalog.UpdatedAt,
		})
	}
	return indexCatalog, nil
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
	schema, err := decodeSnapshotSchemaObject(schemaCtx, data)
	stats.decodeDuration += time.Since(decodeStarted)
	schemaSpan.SetAttributes(
		attribute.Int64("graphdb.snapshot.object_load_ms", stats.objectLoadDuration.Milliseconds()),
		attribute.Int64("graphdb.snapshot.parquet_decode_ms", stats.decodeDuration.Milliseconds()),
	)
	endStorageSpan(schemaSpan, err)
	if err != nil {
		return graph.Snapshot{}, stats, err
	}
	if schema.TenantID != "" && schema.TenantID != tenantID {
		return graph.Snapshot{}, stats, fmt.Errorf("snapshot schema tenant mismatch: key tenant %q object %q contains tenant %q", tenantID, catalog.Schema.Key, schema.TenantID)
	}
	snapshot = graph.Snapshot{
		Version:       catalog.Version,
		CITypes:       append([]graph.CIType(nil), schema.CITypes...),
		RelationTypes: append([]graph.RelationType(nil), schema.RelationTypes...),
	}
	pages, pageStats, err := s.loadSnapshotEntityPages(ctx, tenantID, catalog)
	stats.objectLoadDuration += pageStats.objectLoadDuration
	stats.decodeDuration += pageStats.decodeDuration
	stats.cacheHits += pageStats.cacheHits
	if err != nil {
		return graph.Snapshot{}, stats, err
	}
	for _, page := range pages {
		snapshot.Entities = append(snapshot.Entities, page.Entities...)
	}
	shards, shardStats, err := s.loadSnapshotEdgeShards(ctx, tenantID, catalog)
	stats.objectLoadDuration += shardStats.objectLoadDuration
	stats.decodeDuration += shardStats.decodeDuration
	stats.cacheHits += shardStats.cacheHits
	if err != nil {
		return graph.Snapshot{}, stats, err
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
	sort.Slice(snapshot.Entities, func(i, j int) bool { return snapshot.Entities[i].ID < snapshot.Entities[j].ID })
	sort.Slice(snapshot.Edges, func(i, j int) bool { return snapshot.Edges[i].ID < snapshot.Edges[j].ID })
	stats.sortDuration = time.Since(sortStarted)
	stats.entities = len(snapshot.Entities)
	stats.edges = len(snapshot.Edges)
	sortSpan.SetAttributes(attribute.Int64("graphdb.snapshot.sort_ms", stats.sortDuration.Milliseconds()))
	endStorageSpan(sortSpan, nil)
	return snapshot, stats, nil
}

func (s *TenantStore) loadSnapshotEntityPages(ctx context.Context, tenantID string, catalog ShardedSnapshotCatalog) ([]EntityPageData, snapshotCatalogLoadStats, error) {
	ctx, span := startStorageSpan(ctx, "graphdb.storage.load_snapshot_entity_pages",
		tenantTraceAttr(tenantID),
		attribute.Int64("graphdb.snapshot.version", catalog.Version),
		attribute.Int("graphdb.snapshot.entity_pages", len(catalog.EntityPages)),
		attribute.Int("graphdb.snapshot.load_concurrency", s.snapshotLoadConcurrency()),
	)
	pages := make([]EntityPageData, len(catalog.EntityPages))
	parts := make([]snapshotPartLoadStats, len(catalog.EntityPages))
	group, groupCtx := errgroup.WithContext(ctx)
	group.SetLimit(s.snapshotLoadConcurrency())
	for i, pageSpec := range catalog.EntityPages {
		i, pageSpec := i, pageSpec
		group.Go(func() error {
			if err := s.validateTenantObjectKey(tenantID, pageSpec.Key); err != nil {
				return err
			}
			page, part, err := s.loadSnapshotEntityPageMeasured(groupCtx, tenantID, catalog.Version, pageSpec, true)
			if err != nil {
				return err
			}
			if !shardedEntityPageReadable(page, tenantID, catalog.Version, pageSpec) {
				return fmt.Errorf("snapshot entity page %q failed validation", pageSpec.Key)
			}
			pages[i], parts[i] = page, part
			return nil
		})
	}
	err := group.Wait()
	stats := snapshotCatalogLoadStats{}
	for i, part := range parts {
		stats.add(part)
		stats.entities += len(pages[i].Entities)
	}
	span.SetAttributes(
		attribute.Int("graphdb.snapshot.entities", stats.entities),
		attribute.Int("graphdb.snapshot.cache_hits", stats.cacheHits),
		attribute.Int64("graphdb.snapshot.object_load_total_ms", stats.objectLoadDuration.Milliseconds()),
		attribute.Int64("graphdb.snapshot.parquet_decode_total_ms", stats.decodeDuration.Milliseconds()),
	)
	endStorageSpan(span, err)
	return pages, stats, err
}

func (s *TenantStore) loadSnapshotEdgeShards(ctx context.Context, tenantID string, catalog ShardedSnapshotCatalog) ([]EdgeShardData, snapshotCatalogLoadStats, error) {
	ctx, span := startStorageSpan(ctx, "graphdb.storage.load_snapshot_edge_shards",
		tenantTraceAttr(tenantID),
		attribute.Int64("graphdb.snapshot.version", catalog.Version),
		attribute.Int("graphdb.snapshot.edge_shards", len(catalog.EdgeShards)),
		attribute.Int("graphdb.snapshot.load_concurrency", s.snapshotLoadConcurrency()),
	)
	shards := make([]EdgeShardData, len(catalog.EdgeShards))
	parts := make([]snapshotPartLoadStats, len(catalog.EdgeShards))
	group, groupCtx := errgroup.WithContext(ctx)
	group.SetLimit(s.snapshotLoadConcurrency())
	for i, shardSpec := range catalog.EdgeShards {
		i, shardSpec := i, shardSpec
		group.Go(func() error {
			if err := s.validateTenantObjectKey(tenantID, shardSpec.Key); err != nil {
				return err
			}
			shard, part, err := s.loadSnapshotEdgeShardMeasured(groupCtx, tenantID, catalog.Version, shardSpec)
			if err != nil {
				return err
			}
			if !shardedEdgeShardReadable(shard, tenantID, catalog.Version, shardSpec) {
				return fmt.Errorf("snapshot edge shard %q failed validation", shardSpec.Key)
			}
			shards[i], parts[i] = shard, part
			return nil
		})
	}
	err := group.Wait()
	stats := snapshotCatalogLoadStats{}
	for i, part := range parts {
		stats.add(part)
		stats.edges += len(shards[i].Edges)
	}
	span.SetAttributes(
		attribute.Int("graphdb.snapshot.edges", stats.edges),
		attribute.Int("graphdb.snapshot.cache_hits", stats.cacheHits),
		attribute.Int64("graphdb.snapshot.object_load_total_ms", stats.objectLoadDuration.Milliseconds()),
		attribute.Int64("graphdb.snapshot.parquet_decode_total_ms", stats.decodeDuration.Milliseconds()),
	)
	endStorageSpan(span, err)
	return shards, stats, err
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
	stats := snapshotPartLoadStats{}
	if spec.Format != IndexFormatParquet {
		return EntityPageData{}, stats, fmt.Errorf("unsupported snapshot entity page format %q: only parquet pages are readable", spec.Format)
	}
	schemaHash := parquetEntityPageSchemaHash()
	if allowCache {
		if page, _, ok := s.cachedEntityPage(tenantID, version, spec.Key, spec.ContentHash, schemaHash); ok {
			stats.cacheHit = true
			return page, stats, nil
		}
	}
	started := time.Now()
	data, meta, err := s.Objects.GetWithMeta(ctx, spec.Key)
	stats.objectLoadDuration = time.Since(started)
	if err != nil {
		return EntityPageData{}, stats, err
	}
	started = time.Now()
	page, err := decodeParquetEntityPage(ctx, data, tenantID, spec.Shard, version)
	stats.decodeDuration = time.Since(started)
	if err == nil && shardedEntityPageReadable(page, tenantID, version, spec) {
		s.putCachedEntityPage(tenantID, version, spec.Key, spec.ContentHash, schemaHash, page, meta.ETag)
	}
	return page, stats, err
}

func (s *TenantStore) loadSnapshotEdgeShard(ctx context.Context, tenantID string, version int64, spec SnapshotEdgeShardSpec) (EdgeShardData, error) {
	shard, _, err := s.loadSnapshotEdgeShardMeasured(ctx, tenantID, version, spec)
	return shard, err
}

func (s *TenantStore) loadSnapshotEdgeShardMeasured(ctx context.Context, tenantID string, version int64, spec SnapshotEdgeShardSpec) (EdgeShardData, snapshotPartLoadStats, error) {
	stats := snapshotPartLoadStats{}
	if spec.Format != IndexFormatParquet {
		return EdgeShardData{}, stats, fmt.Errorf("unsupported snapshot edge shard format %q: only parquet shards are readable", spec.Format)
	}
	started := time.Now()
	data, err := s.Objects.Get(ctx, spec.Key)
	stats.objectLoadDuration = time.Since(started)
	if err != nil {
		return EdgeShardData{}, stats, err
	}
	started = time.Now()
	shard, err := decodeParquetEdgeShard(ctx, data, tenantID, spec.RelationType, spec.Shard, version)
	stats.decodeDuration = time.Since(started)
	return shard, stats, err
}

func (s *TenantStore) putSnapshotParquetEntityPageIfAbsentOrSame(ctx context.Context, key string, tenantID string, page EntityPageData) error {
	data, err := marshalParquetEntityPage(ctx, page)
	if err != nil {
		return err
	}
	if _, err := s.Objects.PutConditional(ctx, key, data, PutCondition{IfNoneMatch: true}); err == nil {
		return nil
	} else if !errors.Is(err, ErrConflict) {
		return err
	}
	existing, err := s.Objects.Get(ctx, key)
	if err != nil {
		return err
	}
	decoded, err := decodeParquetEntityPage(ctx, existing, tenantID, page.Shard, page.Version)
	if err != nil || entityPageContentHash(decoded) != entityPageContentHash(page) {
		return fmt.Errorf("%w: object %q already exists with different content", ErrConflict, key)
	}
	return nil
}

func (s *TenantStore) putSnapshotParquetEdgeShardIfAbsentOrSame(ctx context.Context, key string, tenantID string, shard EdgeShardData) error {
	data, err := marshalParquetEdgeShard(ctx, shard)
	if err != nil {
		return err
	}
	if _, err := s.Objects.PutConditional(ctx, key, data, PutCondition{IfNoneMatch: true}); err == nil {
		return nil
	} else if !errors.Is(err, ErrConflict) {
		return err
	}
	existing, err := s.Objects.Get(ctx, key)
	if err != nil {
		return err
	}
	decoded, err := decodeParquetEdgeShard(ctx, existing, tenantID, shard.RelationType, shard.Shard, shard.Version)
	if err != nil || edgeShardContentHash(decoded) != edgeShardContentHash(shard) {
		return fmt.Errorf("%w: object %q already exists with different content", ErrConflict, key)
	}
	return nil
}

func shardedEntityPageReadable(page EntityPageData, tenantID string, version int64, spec SnapshotEntityPageSpec) bool {
	return indexTenantMatches(page.TenantID, tenantID) &&
		page.Shard == spec.Shard &&
		page.Version == version &&
		spec.ContentHash != "" &&
		entityPageContentHash(page) == spec.ContentHash
}

func shardedEdgeShardReadable(shard EdgeShardData, tenantID string, version int64, spec SnapshotEdgeShardSpec) bool {
	return indexTenantMatches(shard.TenantID, tenantID) &&
		shard.RelationType == spec.RelationType &&
		shard.Shard == spec.Shard &&
		shard.Version == version &&
		spec.ContentHash != "" &&
		edgeShardContentHash(shard) == spec.ContentHash
}
