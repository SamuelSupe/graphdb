package storage

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// A prepared rebuild is a delta against the leader's files. Before applying
// any mutations, resolve the versioned Parquet files referenced by its catalog
// against the delta and this replica. A legacy replica can have the same
// logical pages under the other layout; only reuse those after verification.
func (s *TenantStore) checkPreparedIndexFiles(ctx context.Context, tenant string, task Task, staging string, staged map[string]string, deleted []string, repairBudget int64) ([]string, error) {
	catalogKey := s.indexCatalogKey(tenant)
	source, published := staged[catalogKey]
	if !published && task.Type == TaskTypeIndexRebuild && task.Status == TaskStatusSucceeded {
		return nil, fmt.Errorf("prepared index rebuild is missing its current catalog")
	}
	removed := make(map[string]bool)
	versionRoot := s.parquetVersionRootPrefix(tenant)
	reverseRoot := s.reverseIndexPrefix(tenant)
	reverseCatalogKey := s.reverseIndexCatalogKey(tenant)
	checkForward := published
	checkAdjacency := false
	for _, key := range deleted {
		if key == catalogKey {
			return nil, fmt.Errorf("prepared maintenance removes the current index catalog")
		}
		if key == reverseCatalogKey {
			return nil, fmt.Errorf("prepared maintenance removes the current reverse index catalog")
		}
		if strings.HasPrefix(key, versionRoot) {
			checkForward = true
			checkAdjacency = checkAdjacency || isAdjacencyObjectKey(key)
		} else if !strings.HasPrefix(key, reverseRoot) {
			continue
		}
		removed[key] = true
	}
	if len(removed) != 0 {
		if err := s.checkPreparedEdgeDeletes(ctx, tenant, staged, removed, checkAdjacency); err != nil {
			return nil, err
		}
	}
	if !checkForward {
		return nil, nil
	}
	var data []byte
	var err error
	if published {
		data, err = os.ReadFile(source)
	} else {
		data, err = s.Objects.Get(ctx, catalogKey)
		if errors.Is(err, ErrNotFound) {
			return nil, nil
		}
	}
	if err != nil {
		return nil, err
	}
	catalog, err := decodeIndexCatalogObject(ctx, data)
	if err != nil {
		return nil, err
	}
	if !indexTenantMatches(catalog.TenantID, tenant) || catalog.Version < 0 {
		return nil, fmt.Errorf("invalid prepared index catalog for %q", tenant)
	}
	hash, err := indexCatalogContentHash(catalog)
	if err != nil {
		return nil, err
	}
	layout := s.indexLayoutFor(ctx)
	for _, alias := range append(layout.indexCatalogVersionHashKeys(tenant, catalog.Version, hash), layout.indexCatalogVersionKey(tenant, catalog.Version)) {
		if removed[alias] {
			return nil, fmt.Errorf("prepared maintenance removes current index catalog alias %q", alias)
		}
	}
	refs := s.preparedIndexReferences(tenant, catalog)
	keys := make([]string, 0, len(refs))
	for key := range refs {
		if removed[key] {
			return nil, fmt.Errorf("prepared maintenance removes referenced index file %q", key)
		}
		keys = append(keys, key)
	}
	if !published {
		return nil, nil
	}
	sort.Strings(keys)
	var repaired []string
	for _, key := range keys {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		version, ok := s.parquetVersionFromKey(tenant, key)
		suffix, valid := s.parquetObjectSuffix(tenant, key)
		if !ok || !valid || version > catalog.Version {
			return nil, fmt.Errorf("invalid prepared index reference %q", key)
		}
		if _, included := staged[key]; included {
			continue
		}
		r, err := s.localFileStore().OpenReader(ctx, key)
		if err == nil {
			if err := r.Close(); err != nil {
				return nil, err
			}
			continue
		}
		if !errors.Is(err, ErrNotFound) {
			return nil, err
		}
		alternateLayout := layout
		alternateLayout.WriteIndexFlatLayout = logicalParquetObjectKey(key) == key
		alternate := alternateLayout.parquetVersionObjectKey(tenant, version, suffix)
		if alternate == key || removed[alternate] {
			return nil, fmt.Errorf("prepared index reference %q is missing", key)
		}
		payload, err := s.readPreparedIndexAlternate(ctx, alternate, staged[alternate], repairBudget)
		if err != nil {
			return nil, fmt.Errorf("resolve missing index reference %q from %q: %w", key, alternate, err)
		}
		for _, ref := range refs[key] {
			var item IndexInspectionObject
			s.inspectParquetObject(ctx, payload, tenant, ref, &item)
			if item.InspectionError != "" || !item.HashMatches || item.RowCount != ref.RowCount {
				return nil, fmt.Errorf("alternate index file %q does not match catalog reference %q", alternate, key)
			}
		}
		path := filepath.Join(staging, fmt.Sprintf("index-%d", len(repaired)))
		if err := os.WriteFile(path, payload, 0600); err != nil {
			return nil, err
		}
		staged[key] = path
		repaired = append(repaired, key)
		repairBudget -= int64(len(payload))
	}
	// A follower may also lack the leader's immutable catalog alias. Its
	// contents are exactly the staged catalog. Preserve all earlier snapshots.
	alias := layout.indexCatalogVersionHashKey(tenant, catalog.Version, hash)
	if _, ok := staged[alias]; !ok {
		r, err := s.localFileStore().OpenReader(ctx, alias)
		if errors.Is(err, ErrNotFound) {
			staged[alias] = source
			repaired = append(repaired, alias)
		} else if err != nil {
			return nil, err
		} else if err := r.Close(); err != nil {
			return nil, err
		}
	}
	return repaired, nil
}

func (s *TenantStore) readPreparedIndexAlternate(ctx context.Context, key, stagedPath string, budget int64) ([]byte, error) {
	var r fileReader
	var err error
	if stagedPath != "" {
		r, err = os.Open(stagedPath)
	} else {
		r, err = s.localFileStore().OpenReader(ctx, key)
	}
	if err != nil {
		return nil, err
	}
	defer r.Close()
	size, err := r.Seek(0, io.SeekEnd)
	if err != nil {
		return nil, err
	}
	if size > budget {
		return nil, ErrReplicationSnapshotTooLarge
	}
	data := make([]byte, size)
	_, err = io.ReadFull(io.NewSectionReader(r, 0, size), data)
	return data, err
}

func (s *TenantStore) preparedIndexReferences(tenant string, catalog IndexCatalog) map[string][]IndexObject {
	refs := make(map[string][]IndexObject)
	legacy := s.parquetIndexLayout
	legacy.WriteIndexFlatLayout = false
	for _, spec := range catalog.Indexes {
		objects := spec.Objects
		if len(objects) == 0 && specFormat(spec.Format) == IndexFormatParquet {
			objects = []IndexObject{{Key: legacy.parquetSecondaryIndexVersionKey(tenant, catalog.Version, spec.Kind, spec.Field), Codec: parquetSecondaryIndexCodec, RowCount: spec.EntryCount, ContentHash: spec.ContentHash}}
		}
		for _, obj := range uniqueIndexObjects(objects) {
			if obj.Codec == "" {
				obj.Codec = parquetSecondaryIndexCodec
			}
			obj.inspectKind, obj.inspectField, obj.inspectUnique = spec.Kind, spec.Field, secondaryIndexSpecUnique(spec)
			refs[obj.Key] = append(refs[obj.Key], obj)
		}
	}
	for _, spec := range catalog.EntityPages {
		objects := spec.Objects
		if specFormat(spec.Format) == IndexFormatParquet && (len(objects) == 0 || len(objects) == 1 && objects[0].Key == "") {
			objects = []IndexObject{{Key: legacy.parquetEntityPageVersionKey(tenant, catalog.Version, spec.Shard), Codec: parquetEntityPageCodec, RowCount: spec.EntityCount, ContentHash: spec.ContentHash}}
		}
		for _, obj := range objects {
			obj.inspectShard = spec.Shard
			refs[obj.Key] = append(refs[obj.Key], obj)
		}
	}
	for _, spec := range catalog.EdgeShards {
		objects := spec.Objects
		if spec.AdjacencyRoot == nil && specFormat(spec.Format) == IndexFormatParquet && (len(objects) == 0 || len(objects) == 1 && objects[0].Key == "") {
			objects = []IndexObject{{Key: legacy.parquetEdgeShardVersionKey(tenant, catalog.Version, spec.RelationType, spec.Shard), Codec: parquetEdgeShardCodec, RowCount: spec.EdgeCount, ContentHash: spec.ContentHash}}
		}
		for _, obj := range objects {
			if obj.Codec == "" {
				obj.Codec = parquetEdgeShardCodec
			}
			obj.inspectRelationType, obj.inspectShard = spec.RelationType, spec.Shard
			refs[obj.Key] = append(refs[obj.Key], obj)
		}
	}
	return refs
}
