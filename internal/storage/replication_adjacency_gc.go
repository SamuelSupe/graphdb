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
type preparedAdjacencyObjects struct {
	ObjectStore
	staged  map[string]string
	removed map[string]bool
}

func (o preparedAdjacencyObjects) GetWithMeta(ctx context.Context, key string) ([]byte, ObjectMeta, error) {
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

func (s *TenantStore) checkPreparedAdjacencyDeletes(ctx context.Context, tenant string, staged map[string]string, removed map[string]bool) error {
	// Bypass live caches so neither previously loaded nodes nor old catalog
	// contents can hide a staged change. Share tree visits across all roots.
	view := &TenantStore{
		Objects:            preparedAdjacencyObjects{ObjectStore: s.Objects, staged: staged, removed: removed},
		parquetIndexLayout: s.parquetIndexLayout,
	}
	current, _, err := view.getIndexCatalogWithMeta(ctx, tenant)
	if err != nil && !errors.Is(err, ErrNotFound) {
		return err
	}
	keep := make(map[string]struct{})
	if err := view.markCurrentAdjacencyCatalogs(ctx, tenant, current, keep); err != nil {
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
	ctx = context.WithValue(ctx, fileListDirectoriesKey{}, make(fileListDirectories))
	return s.visitHistoricalIndexCatalogs(ctx, tenant, func(key string) error {
		if removed[key] || staged[key] != "" {
			return nil
		}
		return view.markHistoricalAdjacencyCatalog(ctx, tenant, key, keep)
	})
}
