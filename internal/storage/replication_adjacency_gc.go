package storage

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
)

// Read the replica as it would look after publication. A tombstone reached
// through a retained root invalidates the whole delta before any file changes.
type preparedIndexObjects struct {
	ObjectStore
	staged  map[string]string
	removed map[string]bool
}

func (o preparedIndexObjects) GetWithMeta(ctx context.Context, key string) ([]byte, ObjectMeta, error) {
	if err := ctx.Err(); err != nil {
		return nil, ObjectMeta{}, err
	}
	if o.removed[key] {
		return nil, ObjectMeta{}, fmt.Errorf("prepared maintenance removes referenced adjacency node %q", key)
	}
	if staged, ok := o.staged[key]; ok {
		data, err := os.ReadFile(staged)
		return data, ObjectMeta{Key: key, Exists: err == nil}, err
	}
	return o.ObjectStore.GetWithMeta(ctx, key)
}

func (s *TenantStore) checkPreparedEdgeDeletes(ctx context.Context, tenant string, staged map[string]string, removed map[string]bool, checkAdjacency bool) error {
	// Bypass live caches so neither previously loaded nodes nor old catalog
	// contents can hide a staged change. Share tree visits across all roots.
	view := &TenantStore{
		Objects:            preparedIndexObjects{ObjectStore: s.Objects, staged: staged, removed: removed},
		parquetIndexLayout: s.parquetIndexLayout,
	}
	reverse, _, err := view.getReverseIndexCatalogWithMeta(ctx, tenant)
	if err != nil && !errors.Is(err, ErrNotFound) {
		return err
	}
	for _, shard := range reverse.EdgeShards {
		if len(shard.Objects) == 0 {
			key := s.parquetEdgeShardVersionKey(tenant, reverse.Version, shard.RelationType, shard.Shard)
			if removed[key] {
				return fmt.Errorf("prepared maintenance removes referenced reverse index file %q", key)
			}
			continue
		}
		for _, object := range shard.Objects {
			key := object.Key
			if key == "" {
				// Readers of a legacy single shard resolve an implicit nested key.
				key = firstIndexObjectKey(shard.Objects, "shard", s.parquetEdgeShardVersionKey(tenant, reverse.Version, shard.RelationType, shard.Shard))
			}
			if removed[key] {
				return fmt.Errorf("prepared maintenance removes referenced reverse index file %q", key)
			}
		}
	}
	if !checkAdjacency {
		return nil
	}
	current, _, err := view.getIndexCatalogWithMeta(ctx, tenant)
	if err != nil && !errors.Is(err, ErrNotFound) {
		return err
	}
	keep := make(map[string]struct{})
	if err := view.markAdjacencyCatalog(ctx, tenant, current.EdgeShards, keep); err != nil {
		return err
	}
	if err := view.markAdjacencyCatalog(ctx, tenant, reverse.EdgeShards, keep); err != nil {
		return err
	}
	prefix := s.parquetVersionRootPrefix(tenant)
	for key := range staged {
		if strings.HasPrefix(key, prefix) && isVersionedIndexCatalogKey(key) {
			if err := view.markHistoricalAdjacencyCatalog(ctx, tenant, key, keep); err != nil {
				return err
			}
		}
	}
	// Only snapshots that survive the delta protect their trees. Enumerate
	// local files once for this publication, including replica-only snapshots.
	ctx = context.WithValue(ctx, fileListDirectoriesKey{}, newFileListDirectories())
	return s.visitHistoricalIndexCatalogs(ctx, tenant, func(key string) error {
		if removed[key] || staged[key] != "" {
			return nil
		}
		return view.markHistoricalAdjacencyCatalog(ctx, tenant, key, keep)
	})
}
