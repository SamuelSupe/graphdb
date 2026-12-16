package storage

import (
	"context"
	"errors"
	"strings"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

func (s *TenantStore) reuseUnchangedIndexCatalogObjects(tenantID string, catalog *IndexCatalog, previous IndexCatalog) {
	previousIndexes := map[string]IndexSpec{}
	for _, spec := range previous.Indexes {
		previousIndexes[graph.IdentityTuple(spec.Kind, spec.Field)] = spec
	}
	for i := range catalog.Indexes {
		spec := &catalog.Indexes[i]
		previousSpec, ok := previousIndexes[graph.IdentityTuple(spec.Kind, spec.Field)]
		if !ok {
			continue
		}
		s.reuseIndexObjects(tenantID, spec.Objects, previousSpec.Objects)
	}

	previousEdges := map[string]EdgeShard{}
	for _, spec := range previous.EdgeShards {
		previousEdges[spec.RelationType+"\x00"+spec.Shard] = spec
	}
	edgePackIDs := edgeShardPackIDs(catalog.EdgeShards)
	changedEdgeGroups := map[string]bool{}
	for i := range catalog.EdgeShards {
		spec := &catalog.EdgeShards[i]
		previousSpec, ok := previousEdges[spec.RelationType+"\x00"+spec.Shard]
		group := edgeCatalogGroup(edgePackIDs, *spec)
		if !ok || spec.ContentHash != previousSpec.ContentHash || spec.SchemaHash != previousSpec.SchemaHash || !indexObjectsReusable(s, tenantID, spec.Objects, previousSpec.Objects) {
			changedEdgeGroups[group] = true
		}
	}
	for i := range catalog.EdgeShards {
		spec := &catalog.EdgeShards[i]
		if changedEdgeGroups[edgeCatalogGroup(edgePackIDs, *spec)] {
			continue
		}
		previousSpec, ok := previousEdges[spec.RelationType+"\x00"+spec.Shard]
		if ok {
			spec.Objects = append([]IndexObject(nil), previousSpec.Objects...)
			if spec.AdjacencyRoot == nil && previousSpec.AdjacencyRoot != nil {
				rootCopy := *previousSpec.AdjacencyRoot
				spec.AdjacencyRoot = &rootCopy
			}
		}
	}

	previousPages := map[string]EntityPageSpec{}
	for _, spec := range previous.EntityPages {
		previousPages[spec.Shard] = spec
	}
	entityPackIDs := entityPagePackIDs(catalog.EntityPages, !s.WriteEntityRecords, s.EntityPagePackMaxBytes)
	changedEntityGroups := map[string]bool{}
	for i := range catalog.EntityPages {
		spec := &catalog.EntityPages[i]
		previousSpec, ok := previousPages[spec.Shard]
		group := entityCatalogGroup(entityPackIDs, *spec)
		if !ok || spec.ContentHash != previousSpec.ContentHash || spec.SchemaHash != previousSpec.SchemaHash || !indexObjectsReusable(s, tenantID, spec.Objects, previousSpec.Objects) {
			changedEntityGroups[group] = true
		}
	}
	for i := range catalog.EntityPages {
		spec := &catalog.EntityPages[i]
		if changedEntityGroups[entityCatalogGroup(entityPackIDs, *spec)] {
			continue
		}
		previousSpec, ok := previousPages[spec.Shard]
		if ok {
			spec.Objects = append([]IndexObject(nil), previousSpec.Objects...)
		}
	}
}

func edgeCatalogGroup(packIDs map[string]string, spec EdgeShard) string {
	key := spec.RelationType + "\x00" + spec.Shard
	if packID := packIDs[key]; packID != "" {
		return spec.RelationType + "\x00" + packID
	}
	return key
}

func entityCatalogGroup(packIDs map[string]string, spec EntityPageSpec) string {
	key := "entities\x00" + spec.Shard
	if packID := packIDs[key]; packID != "" {
		return "entities\x00" + packID
	}
	return key
}

func (s *TenantStore) reuseIndexObjects(tenantID string, objects []IndexObject, previous []IndexObject) {
	previousByRole := map[string]IndexObject{}
	for _, object := range previous {
		previousByRole[object.Role] = object
	}
	for i := range objects {
		previousObject, ok := previousByRole[objects[i].Role]
		if ok && previousObject.ContentHash == objects[i].ContentHash && previousObject.SchemaHash == objects[i].SchemaHash {
			if _, valid := s.parquetObjectSuffix(tenantID, previousObject.Key); valid {
				objects[i] = previousObject
			}
		}
	}
}

func indexObjectsReusable(s *TenantStore, tenantID string, objects []IndexObject, previous []IndexObject) bool {
	if len(objects) == 0 || len(objects) != len(previous) {
		return false
	}
	previousByRole := map[string]IndexObject{}
	for _, object := range previous {
		previousByRole[object.Role] = object
	}
	for _, object := range objects {
		previousObject, ok := previousByRole[object.Role]
		suffix, valid := s.parquetObjectSuffix(tenantID, object.Key)
		previousSuffix, previousValid := s.parquetObjectSuffix(tenantID, previousObject.Key)
		if !ok || !valid || !previousValid || suffix != previousSuffix ||
			object.ContentHash != previousObject.ContentHash || object.SchemaHash != previousObject.SchemaHash {
			return false
		}
		delete(previousByRole, object.Role)
	}
	return true
}

func (s parquetIndexLayout) parquetObjectSuffix(tenantID string, key string) (string, bool) {
	version, ok := s.parquetVersionFromKey(tenantID, key)
	if !ok || version < 0 {
		return "", false
	}
	relative, ok := strings.CutPrefix(key, s.parquetVersionPrefix(tenantID, version)+"/")
	if !ok {
		return "", false
	}
	if strings.HasPrefix(relative, flatIndexObjectPrefix) {
		return decodeFlatIndexObjectName(relative)
	}
	if !validParquetObjectSuffix(relative, true) {
		return "", false
	}
	return relative, true
}

func (s *TenantStore) writeChangedParquetSecondaryIndexesFast(ctx context.Context, tenantID string, indexes []SecondaryIndex, catalog IndexCatalog, version int64) error {
	specs := indexCatalogSpecMap(catalog)
	type secondaryWriteJob struct {
		index   SecondaryIndex
		shardID string
		sharded bool
	}
	var jobs []secondaryWriteJob
	for _, index := range indexes {
		spec, ok := specs[graph.IdentityTuple(index.Kind, index.Field)]
		if !ok {
			continue
		}
		groups := secondaryIndexObjectGroups(index)
		if len(groups) == 0 {
			object, ok := indexObjectByRole(spec.Objects, "postings")
			if !ok || !s.indexObjectUsesVersion(tenantID, object, version) {
				continue
			}
			jobs = append(jobs, secondaryWriteJob{index: index})
			continue
		}
		for _, group := range groups {
			if !s.secondaryIndexGroupUsesVersion(tenantID, spec, group, version) {
				continue
			}
			jobs = append(jobs, secondaryWriteJob{index: group.Index, shardID: group.ID, sharded: true})
		}
	}
	return s.runFileWriteJobs(ctx, len(jobs), func(workCtx context.Context, i int) error {
		job := jobs[i]
		if job.sharded {
			return s.putParquetSecondaryIndexShard(workCtx, tenantID, job.shardID, job.index, false)
		}
		return s.putParquetSecondaryIndex(workCtx, tenantID, job.index, false)
	})
}

func (s *TenantStore) writeIncrementalSecondaryIndexObjects(ctx context.Context, tenantID string, writes []incrementalSecondaryIndexWrite) error {
	return s.runFileWriteJobs(ctx, len(writes), func(workCtx context.Context, index int) error {
		write := writes[index]
		return s.putParquetSecondaryIndexObject(workCtx, write.Key, tenantID, write.Index, false)
	})
}

func (s *TenantStore) secondaryIndexGroupUsesVersion(tenantID string, spec IndexSpec, group secondaryIndexObjectGroup, version int64) bool {
	for _, shardID := range group.Shards {
		object, ok := indexObjectByRole(spec.Objects, secondaryIndexShardRole(shardID))
		if ok && s.indexObjectUsesVersion(tenantID, object, version) {
			return true
		}
	}
	return false
}

func (s *TenantStore) writeChangedParquetEdgeShardsFast(ctx context.Context, tenantID string, shards []EdgeShardData, catalog IndexCatalog, version int64) error {
	specs := edgeShardSpecMap(catalog)
	groups := edgeShardDataPackGroups(shards)
	changed := groups[:0]
	for _, group := range groups {
		if s.edgeShardGroupUsesVersion(tenantID, specs, group, version) {
			changed = append(changed, group)
		}
	}
	return s.writeParquetEdgeShardGroups(ctx, tenantID, changed, false)
}

func (s *TenantStore) edgeShardGroupUsesVersion(tenantID string, specs map[string]EdgeShard, group edgeShardDataPackGroup, version int64) bool {
	for _, shard := range group.Shards {
		spec, ok := specs[edgeShardTargetKey(shard.RelationType, shard.Shard)]
		if !ok {
			continue
		}
		for _, object := range spec.Objects {
			if s.indexObjectUsesVersion(tenantID, object, version) {
				return true
			}
		}
	}
	return false
}

func (s *TenantStore) writeChangedParquetEntityPagesFast(ctx context.Context, tenantID string, pages []EntityPageData, catalog IndexCatalog, before *graph.Graph, after *graph.Graph, changedEntityIDs []string, version int64) error {
	writeRecords := s.WriteEntityRecords
	changed := make(map[string]struct{}, len(changedEntityIDs))
	for _, entityID := range changedEntityIDs {
		changed[entityID] = struct{}{}
	}
	specs := entityPageSpecMap(catalog)
	groups := entityPageDataPackGroups(pages, !writeRecords, s.EntityPagePackMaxBytes)
	changedGroups := groups[:0]
	for _, group := range groups {
		if s.entityPageGroupUsesVersion(tenantID, specs, group, version) {
			changedGroups = append(changedGroups, group)
		}
	}
	metas, err := s.writeParquetEntityPageGroups(ctx, tenantID, changedGroups, false)
	if err != nil || !writeRecords {
		return err
	}
	recordJobs := []entityRecordWriteJob{}
	for index, group := range changedGroups {
		for _, page := range group.Pages {
			pageHash := entityPageContentHash(page)
			for _, entity := range page.Entities {
				if _, ok := changed[entity.ID]; !ok {
					continue
				}
				record := newEntityRecord(tenantID, entity, page.Shard, pageHash, metas[index].ETag, page.Version, page.UpdatedAt)
				recordJobs = append(recordJobs, entityRecordWriteJob{Key: s.entityRecordKey(tenantID, entity.ID), Record: record})
			}
		}
	}
	if err := s.putEntityRecordBatch(ctx, recordJobs); err != nil {
		return err
	}
	return s.tombstoneDeletedEntityRecords(ctx, tenantID, before, after, changedEntityIDs, version)
}

func (s *TenantStore) entityPageGroupUsesVersion(tenantID string, specs map[string]EntityPageSpec, group entityPageDataPackGroup, version int64) bool {
	for _, page := range group.Pages {
		spec, ok := specs[page.Shard]
		if !ok {
			continue
		}
		for _, object := range spec.Objects {
			if s.indexObjectUsesVersion(tenantID, object, version) {
				return true
			}
		}
	}
	return false
}

func (s *TenantStore) tombstoneDeletedEntityRecords(ctx context.Context, tenantID string, before *graph.Graph, after *graph.Graph, changedEntityIDs []string, version int64) error {
	if before == nil || after == nil {
		return nil
	}
	var deletedIDs []string
	for _, id := range changedEntityIDs {
		if _, existed := before.Entities.Get(id); !existed {
			continue
		}
		if _, exists := after.Entities.Get(id); exists {
			continue
		}
		deletedIDs = append(deletedIDs, id)
	}
	if len(deletedIDs) == 0 {
		return nil
	}
	return s.runFileWriteJobs(ctx, len(deletedIDs), func(workCtx context.Context, i int) error {
		id := deletedIDs[i]
		key := s.entityRecordKey(tenantID, id)
		meta, err := objectMeta(workCtx, s.Objects, key)
		if err != nil {
			if errors.Is(err, ErrNotFound) {
				return nil
			}
			return err
		}
		record := EntityRecord{
			LayoutVersion: CurrentObjectLayoutVersion,
			TenantID:      tenantID,
			ID:            id,
			Page:          entityShardID(id),
			Deleted:       true,
			Version:       version,
		}
		stampEntityRecordHash(&record)
		return s.putEntityRecordWithMeta(workCtx, key, record, meta)
	})
}

func (s *TenantStore) indexObjectUsesVersion(tenantID string, object IndexObject, version int64) bool {
	objectVersion, ok := s.parquetVersionFromKey(tenantID, object.Key)
	return ok && objectVersion == version
}

func indexCatalogSpecMap(catalog IndexCatalog) map[string]IndexSpec {
	specs := make(map[string]IndexSpec, len(catalog.Indexes))
	for _, spec := range catalog.Indexes {
		specs[graph.IdentityTuple(spec.Kind, spec.Field)] = spec
	}
	return specs
}
