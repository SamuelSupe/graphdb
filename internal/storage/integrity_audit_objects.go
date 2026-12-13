package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
)

func (s *TenantStore) auditSnapshotCatalog(ctx context.Context, tenantID string, manifest Manifest, report *IntegrityAuditReport) {
	protected := manifest.ProtectedSnapshotSelector()
	if protected.SnapshotCatalogKey == "" {
		report.addIssue("snapshot_catalog_missing", "error", "snapshot_catalog", "", "", "manifest does not point to a snapshot catalog")
		return
	}
	data, _, ok := s.auditReadObject(ctx, manifest.SnapshotCatalogKey, "snapshot_catalog", true, report)
	if !ok {
		return
	}
	catalog, err := decodeParquetShardedSnapshotCatalog(ctx, data)
	if err != nil {
		report.addIssue("snapshot_catalog_decode_failed", "error", "snapshot_catalog", "", manifest.SnapshotCatalogKey, err.Error())
		return
	}
	report.updateLastCheck(1, shardedSnapshotCatalogContentHash(catalog), parquetSnapshotCatalogSchemaHash())
	if catalog.TenantID != "" && catalog.TenantID != tenantID {
		report.addIssue("snapshot_catalog_tenant_mismatch", "error", "snapshot_catalog", "", manifest.SnapshotCatalogKey, "snapshot catalog tenant does not match")
	}
	if catalog.Version != manifest.SnapshotVersion {
		report.addIssue("snapshot_catalog_version_mismatch", "error", "snapshot_catalog", "", manifest.SnapshotCatalogKey, "snapshot catalog version does not match manifest")
	}
	s.auditSnapshotSchema(ctx, tenantID, catalog, report)
	for _, spec := range catalog.EntityPages {
		s.auditSnapshotEntityPage(ctx, tenantID, catalog.Version, spec, report)
	}
	for _, spec := range catalog.EdgeShards {
		s.auditSnapshotEdgeShard(ctx, tenantID, catalog.Version, spec, report)
	}
}

func (s *TenantStore) auditSnapshotSchema(ctx context.Context, tenantID string, catalog ShardedSnapshotCatalog, report *IntegrityAuditReport) {
	data, _, ok := s.auditReadObject(ctx, catalog.Schema.Key, "snapshot_schema", true, report)
	if !ok {
		return
	}
	schema, err := decodeParquetSnapshotSchema(ctx, data)
	if err != nil {
		report.addIssue("snapshot_schema_decode_failed", "error", "snapshot_schema", "", catalog.Schema.Key, err.Error())
		return
	}
	contentHash := snapshotSchemaContentHash(schema)
	report.updateLastCheck(1, contentHash, "")
	if schema.TenantID != "" && schema.TenantID != tenantID {
		report.addIssue("snapshot_schema_tenant_mismatch", "error", "snapshot_schema", "", catalog.Schema.Key, "snapshot schema tenant does not match")
	}
	if schema.Version != catalog.Version {
		report.addIssue("snapshot_schema_version_mismatch", "error", "snapshot_schema", "", catalog.Schema.Key, "snapshot schema version does not match catalog")
	}
	if catalog.Schema.ContentHash != "" && contentHash != catalog.Schema.ContentHash {
		report.addIssue("snapshot_schema_content_hash_mismatch", "error", "snapshot_schema", "", catalog.Schema.Key, "snapshot schema content hash does not match catalog")
	}
}

func (s *TenantStore) auditSnapshotEntityPage(ctx context.Context, tenantID string, version int64, spec SnapshotEntityPageSpec, report *IntegrityAuditReport) {
	resourceID := spec.Shard
	data, _, ok := s.auditReadObject(ctx, spec.Key, "snapshot_entity_page", true, report)
	if !ok {
		return
	}
	page, err := decodeParquetEntityPage(ctx, data, tenantID, spec.Shard, version)
	if err != nil {
		report.addIssue("snapshot_entity_page_decode_failed", "error", "snapshot_entity_page", resourceID, spec.Key, err.Error())
		return
	}
	contentHash := entityPageContentHash(page)
	report.updateLastCheck(len(page.Entities), contentHash, parquetEntityPageSchemaHash())
	if page.Version <= 0 || page.Version > version || page.Shard != spec.Shard {
		report.addIssue("snapshot_entity_page_metadata_mismatch", "error", "snapshot_entity_page", resourceID, spec.Key, "snapshot entity page metadata does not match catalog")
	}
	if len(page.Entities) != spec.EntityCount {
		report.addIssue("snapshot_entity_page_row_count_mismatch", "error", "snapshot_entity_page", resourceID, spec.Key, "snapshot entity page row count does not match catalog")
	}
	if spec.ContentHash != "" && contentHash != spec.ContentHash {
		report.addIssue("snapshot_entity_page_content_hash_mismatch", "error", "snapshot_entity_page", resourceID, spec.Key, "snapshot entity page content hash does not match catalog")
	}
}

func (s *TenantStore) auditSnapshotEdgeShard(ctx context.Context, tenantID string, version int64, spec SnapshotEdgeShardSpec, report *IntegrityAuditReport) {
	resourceID := spec.RelationType + "/" + spec.Shard
	data, _, ok := s.auditReadObject(ctx, spec.Key, "snapshot_edge_shard", true, report)
	if !ok {
		return
	}
	shard, err := decodeParquetEdgeShard(ctx, data, tenantID, spec.RelationType, spec.Shard, version)
	if err != nil {
		report.addIssue("snapshot_edge_shard_decode_failed", "error", "snapshot_edge_shard", resourceID, spec.Key, err.Error())
		return
	}
	contentHash := edgeShardContentHash(shard)
	report.updateLastCheck(len(shard.Edges), contentHash, parquetEdgeShardSchemaHash())
	if shard.Version <= 0 || shard.Version > version || shard.RelationType != spec.RelationType || shard.Shard != spec.Shard {
		report.addIssue("snapshot_edge_shard_metadata_mismatch", "error", "snapshot_edge_shard", resourceID, spec.Key, "snapshot edge shard metadata does not match catalog")
	}
	if len(shard.Edges) != spec.EdgeCount {
		report.addIssue("snapshot_edge_shard_row_count_mismatch", "error", "snapshot_edge_shard", resourceID, spec.Key, "snapshot edge shard row count does not match catalog")
	}
	if spec.ContentHash != "" && contentHash != spec.ContentHash {
		report.addIssue("snapshot_edge_shard_content_hash_mismatch", "error", "snapshot_edge_shard", resourceID, spec.Key, "snapshot edge shard content hash does not match catalog")
	}
}

func (s *TenantStore) auditIndexCatalog(ctx context.Context, tenantID string, manifest Manifest, options IntegrityAuditOptions, report *IntegrityAuditReport) {
	key := s.indexCatalogKey(tenantID)
	data, _, ok := s.auditReadObject(ctx, key, "index_catalog", true, report)
	if !ok {
		return
	}
	catalog, err := decodeIndexCatalogObject(ctx, data)
	if err != nil {
		report.addIssue("index_catalog_decode_failed", "error", "index_catalog", "", key, err.Error())
		return
	}
	report.IndexCatalogVersion = catalog.Version
	contentHash, err := indexCatalogContentHash(catalog)
	if err != nil {
		report.addIssue("index_catalog_content_hash_failed", "error", "index_catalog", "", key, err.Error())
	} else {
		report.updateLastCheck(1, contentHash, parquetIndexCatalogSchemaHash())
	}
	if catalog.TenantID != "" && catalog.TenantID != tenantID {
		report.addIssue("index_catalog_tenant_mismatch", "error", "index_catalog", "", key, "index catalog tenant does not match")
	}
	if catalog.Version != manifest.Version {
		report.addIssue("index_stale", "error", "index_catalog", "", key, "index catalog version does not match manifest")
	}
	if !options.Deep {
		return
	}
	expectedRecords := map[string]entityRecordExpectation{}
	for _, index := range catalog.Indexes {
		s.auditSecondaryIndexObjects(ctx, tenantID, catalog.Version, index, report)
	}
	for _, shard := range catalog.EdgeShards {
		s.auditIndexEdgeShardObjects(ctx, tenantID, catalog.Version, shard, report)
	}
	for _, page := range catalog.EntityPages {
		s.auditIndexEntityPageObjects(ctx, tenantID, catalog.Version, page, expectedRecords, report)
	}
	s.auditEntityRecords(ctx, tenantID, catalog.Version, expectedRecords, report)
}

func (s *TenantStore) auditReverseIndexCatalog(ctx context.Context, tenantID string, manifest Manifest, options IntegrityAuditOptions, report *IntegrityAuditReport) {
	key := s.reverseIndexCatalogKey(tenantID)
	data, _, err := s.Objects.GetWithMeta(ctx, key)
	if errors.Is(err, ErrNotFound) {
		return
	}
	if err != nil {
		report.addIssue("reverse_index_catalog_read_failed", "error", "reverse_index_catalog", "", key, err.Error())
		return
	}
	report.Objects++
	report.Bytes += int64(len(data))
	report.Checks = append(report.Checks, IntegrityObjectCheck{
		Role:   "reverse_index_catalog",
		Key:    key,
		Status: "ok",
		Bytes:  int64(len(data)),
	})
	var catalog ReverseIndexCatalog
	if err := json.Unmarshal(data, &catalog); err != nil {
		report.addIssue("reverse_index_catalog_decode_failed", "error", "reverse_index_catalog", "", key, err.Error())
		return
	}
	if catalog.TenantID != "" && catalog.TenantID != tenantID {
		report.addIssue("reverse_index_catalog_tenant_mismatch", "error", "reverse_index_catalog", "", key, "reverse index catalog tenant does not match")
	}
	if catalog.Version != manifest.Version {
		report.addIssue("reverse_index_stale", "error", "reverse_index_catalog", "", key, "reverse index catalog version does not match manifest")
	}
	if !options.Deep {
		return
	}
	for _, shard := range catalog.EdgeShards {
		s.auditIndexEdgeShardObjects(ctx, tenantID, catalog.Version, shard, report)
	}
}

func (s *TenantStore) auditSecondaryIndexObjects(ctx context.Context, tenantID string, version int64, spec IndexSpec, report *IntegrityAuditReport) {
	for _, object := range spec.Objects {
		data, _, ok := s.auditReadObject(ctx, object.Key, "secondary_index", true, report)
		if !ok {
			continue
		}
		index, err := decodeParquetSecondaryIndex(ctx, data, tenantID, spec.Kind, spec.Field, 0, secondaryIndexSpecUnique(spec))
		if err != nil {
			report.addIssue("secondary_index_decode_failed", "error", "secondary_index", spec.Name, object.Key, err.Error())
			continue
		}
		contentHash := secondaryIndexContentHash(index)
		report.updateLastCheck(secondaryIndexEntryCount(index), contentHash, parquetSecondaryIndexSchemaHash())
		if object.RowCount > 0 && secondaryIndexEntryCount(index) != object.RowCount {
			report.addIssue("secondary_index_row_count_mismatch", "error", "secondary_index", spec.Name, object.Key, "secondary index row count does not match catalog object")
		}
		if object.ContentHash != "" && contentHash != object.ContentHash {
			report.addIssue("secondary_index_content_hash_mismatch", "error", "secondary_index", spec.Name, object.Key, "secondary index content hash does not match catalog object")
		}
		if object.SchemaHash != "" && object.SchemaHash != parquetSecondaryIndexSchemaHash() {
			report.addIssue("secondary_index_schema_hash_mismatch", "error", "secondary_index", spec.Name, object.Key, "secondary index schema hash does not match reader schema")
		}
	}
}

func (s *TenantStore) auditIndexEdgeShardObjects(ctx context.Context, tenantID string, version int64, spec EdgeShard, report *IntegrityAuditReport) {
	resourceID := spec.RelationType + "/" + spec.Shard
	if hasIndexRanges(spec.Objects) {
		if err := validateRangeObjects(spec.Objects, spec.EdgeCount, spec.ContentHash); err != nil {
			report.addIssue("edge_range_manifest_invalid", "error", "edge_shard", resourceID, "", err.Error())
		}
	}
	for _, object := range spec.Objects {
		data, _, ok := s.auditReadObject(ctx, object.Key, "edge_shard", true, report)
		if !ok {
			continue
		}
		shard, err := decodeParquetEdgeShard(ctx, data, tenantID, spec.RelationType, spec.Shard, 0)
		if err != nil {
			report.addIssue("edge_shard_decode_failed", "error", "edge_shard", resourceID, object.Key, err.Error())
			continue
		}
		contentHash := edgeShardContentHash(shard)
		report.updateLastCheck(len(shard.Edges), contentHash, parquetEdgeShardSchemaHash())
		expectedRows := spec.EdgeCount
		if hasIndexRanges(spec.Objects) {
			expectedRows = object.RowCount
		}
		if len(shard.Edges) != expectedRows {
			report.addIssue("edge_shard_row_count_mismatch", "error", "edge_shard", resourceID, object.Key, "edge shard row count does not match catalog")
		}
		if object.ContentHash != "" && contentHash != object.ContentHash {
			report.addIssue("edge_shard_content_hash_mismatch", "error", "edge_shard", resourceID, object.Key, "edge shard content hash does not match catalog object")
		}
	}
	if spec.AdjacencyRoot != nil {
		seen := make(map[string]struct{})
		count := 0
		if err := s.walkAdjacency(ctx, tenantID, *spec.AdjacencyRoot, seen, func(adjacencyKey) error {
			count++
			return nil
		}); err != nil {
			report.addIssue("adjacency_tree_invalid", "error", "adjacency_tree", resourceID, s.adjacencyObjectKey(*spec.AdjacencyRoot), err.Error())
		} else if count != spec.EdgeCount {
			report.addIssue("adjacency_tree_count_mismatch", "error", "adjacency_tree", resourceID, s.adjacencyObjectKey(*spec.AdjacencyRoot), fmt.Sprintf("adjacency tree entry count %d does not match edge shard count %d", count, spec.EdgeCount))
		}
	}
}

func (s *TenantStore) auditIndexEntityPageObjects(ctx context.Context, tenantID string, version int64, spec EntityPageSpec, expected map[string]entityRecordExpectation, report *IntegrityAuditReport) {
	if hasIndexRanges(spec.Objects) {
		if err := validateRangeObjects(spec.Objects, spec.EntityCount, spec.ContentHash); err != nil {
			report.addIssue("entity_range_manifest_invalid", "error", "entity_page", spec.Shard, "", err.Error())
		}
	}
	for _, object := range spec.Objects {
		data, meta, ok := s.auditReadObject(ctx, object.Key, "entity_page", true, report)
		if !ok {
			continue
		}
		page, err := decodeParquetEntityPage(ctx, data, tenantID, spec.Shard, 0)
		if err != nil {
			report.addIssue("entity_page_decode_failed", "error", "entity_page", spec.Shard, object.Key, err.Error())
			continue
		}
		contentHash := entityPageContentHash(page)
		report.updateLastCheck(len(page.Entities), contentHash, parquetEntityPageSchemaHash())
		expectedRows := spec.EntityCount
		if hasIndexRanges(spec.Objects) {
			expectedRows = object.RowCount
		}
		if len(page.Entities) != expectedRows {
			report.addIssue("entity_page_row_count_mismatch", "error", "entity_page", spec.Shard, object.Key, "entity page row count does not match catalog")
		}
		if object.ContentHash != "" && contentHash != object.ContentHash {
			report.addIssue("entity_page_content_hash_mismatch", "error", "entity_page", spec.Shard, object.Key, "entity page content hash does not match catalog object")
		}
		for _, entity := range page.Entities {
			expected[entity.ID] = entityRecordExpectation{Entity: entity, Page: page.Shard, PageHash: contentHash, PageETag: meta.ETag}
		}
	}
}

func (s *TenantStore) auditEntityRecords(ctx context.Context, tenantID string, catalogVersion int64, expected map[string]entityRecordExpectation, report *IntegrityAuditReport) {
	err := scanObjectPrefix(
		ctx,
		s.Objects,
		s.entityRecordPrefix(tenantID),
		func(objects []ObjectInfo) error {
			s.auditEntityRecordPage(
				ctx, tenantID, catalogVersion, expected, objects, report,
			)
			return nil
		},
	)
	if err != nil {
		report.addIssue("entity_record_list_failed", "error", "entity_record", "", s.entityRecordPrefix(tenantID), err.Error())
	}
}

func (s *TenantStore) auditEntityRecordPage(
	ctx context.Context,
	tenantID string,
	catalogVersion int64,
	expected map[string]entityRecordExpectation,
	objects []ObjectInfo,
	report *IntegrityAuditReport,
) {
	for _, object := range objects {
		entityID, ok, err := s.entityIDFromRecordKey(tenantID, object.Key)
		if err != nil {
			report.addIssue("entity_record_key_invalid", "error", "entity_record", "", object.Key, err.Error())
			continue
		}
		if !ok {
			continue
		}
		record, err := s.loadEntityRecordKey(ctx, tenantID, object.Key)
		if errors.Is(err, ErrNotFound) {
			report.addIssue("entity_record_missing", "error", "entity_record", entityID, object.Key, err.Error())
			continue
		}
		if err != nil {
			report.addIssue("entity_record_decode_failed", "error", "entity_record", entityID, object.Key, err.Error())
			continue
		}
		report.Objects++
		report.Bytes += object.Size
		report.Checks = append(report.Checks, IntegrityObjectCheck{
			Role:        "entity_record",
			Key:         object.Key,
			Status:      "ok",
			Bytes:       object.Size,
			RowCount:    1,
			ContentHash: entityRecordContentHash(record),
			SchemaHash:  parquetEntityRecordSchemaHash(),
		})
		s.auditEntityRecordContent(record, object.Key, catalogVersion, expected, report)
	}
}

func (s *TenantStore) auditEntityRecordContent(record EntityRecord, key string, catalogVersion int64, expected map[string]entityRecordExpectation, report *IntegrityAuditReport) {
	if record.ContentHash != "" && entityRecordContentHash(record) != record.ContentHash {
		report.addIssue("entity_record_content_hash_mismatch", "error", "entity_record", record.ID, key, "entity record content hash does not match record")
	}
	if !indexTenantMatches(record.TenantID, report.TenantID) {
		report.addIssue("entity_record_tenant_mismatch", "error", "entity_record", record.ID, key, "entity record tenant does not match")
	}
	if record.Version > catalogVersion {
		report.addIssue("entity_record_version_ahead", "error", "entity_record", record.ID, key, "entity record version is ahead of index catalog")
	}
	expectedRecord, ok := expected[record.ID]
	if record.Deleted {
		if ok {
			report.addIssue("entity_record_deleted_but_indexed", "error", "entity_record", record.ID, key, "entity record is deleted but entity page contains it")
		}
		return
	}
	if !ok {
		report.addIssue("entity_record_stale", "error", "entity_record", record.ID, key, "entity record is not present in current entity pages")
		return
	}
	if record.Page != expectedRecord.Page {
		report.addIssue("entity_record_page_mismatch", "error", "entity_record", record.ID, key, "entity record page does not match entity page")
	}
	if record.Version >= catalogVersion && record.PageHash != "" && record.PageHash != expectedRecord.PageHash {
		report.addIssue("entity_record_page_hash_mismatch", "error", "entity_record", record.ID, key, "entity record page hash does not match entity page")
	}
	if record.Version >= catalogVersion && record.PageETag != "" && expectedRecord.PageETag != "" && record.PageETag != expectedRecord.PageETag {
		report.addIssue("entity_record_page_etag_mismatch", "error", "entity_record", record.ID, key, "entity record page etag does not match entity page")
	}
	if !reflect.DeepEqual(record.Entity, expectedRecord.Entity) || strings.TrimSpace(record.Entity.ID) != record.ID {
		report.addIssue("entity_record_content_mismatch", "error", "entity_record", record.ID, key, "entity record content does not match entity page")
	}
}
