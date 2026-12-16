package storage

import (
	"context"
	"strings"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"github.com/SamuelSupe/graphdb/v3/internal/storage/parquetio"
)

// StringSortKeys returns one verified scalar per candidate, in input
// order. A missing, multivalued or non-string key requires the normal
// entity read. A lagging overlay can change individual sort keys and must
// not inherit this lookup from the base catalog.
func (l *PersistedIndexLookup) StringSortKeys(ctx context.Context, kind, field string, ids []string, keep, maxEntries int) ([]string, bool, error) {
	if l == nil || l.Store == nil || !l.Store.s3IndexOptimizations || !l.Store.ReadOnly || l.Catalog.Version != l.Version || l.Catalog.contentHash == "" || keep <= 0 || len(l.Catalog.EntityPages) <= keep {
		return nil, false, nil
	}
	spec, ok := l.catalogFieldSpec(kind, field)
	if !ok || specFormat(spec.Format) != IndexFormatParquet || spec.ContentHash == "" || spec.EntryCount <= 0 || spec.EntryCount > min(65536, maxEntries, 12*len(ids)) {
		return nil, false, nil
	}
	cache := l.Store.fieldLookupCache
	if cache == nil || cache.max <= 0 || cache.maxBytes < int64(spec.EntryCount)*128 {
		return nil, false, nil
	}
	cacheKey := "sort-key:" + l.TenantID + "\x00" + l.Catalog.contentHash + "\x00" + graph.IdentityTuple(kind, field)
	byID, ok, err := cache.load(ctx, cacheKey, func() (map[string][]string, bool, error) {
		return l.loadStringSortKeys(ctx, spec, ids, keep)
	})
	if err != nil || !ok {
		return nil, false, ctx.Err()
	}
	result := make([]string, len(ids))
	for i, id := range ids {
		value := byID[id]
		if len(value) != 1 {
			return nil, false, nil
		}
		result[i] = value[0]
	}
	return result, true, ctx.Err()
}

// Only cold pages contribute to the saving. Several logical shards can
// share a single physical object. Count one page per retained ID against
// the proposed plan even if some will hit the same page.
func (l *PersistedIndexLookup) sortIndexCheaper(ids []string, keep int, objects []IndexObject) bool {
	if len(objects)+keep >= len(l.Catalog.EntityPages) || l.compileCatalog() != nil {
		return false
	}
	budget := int64(4 << 20)
	for _, o := range objects {
		if o.Size <= 0 || o.Size > budget {
			return false
		}
		budget -= o.Size
	}
	visited := make(map[string]bool)
	physical := make(map[string]bool)
	for _, id := range ids {
		shard := entityShardID(id)
		if visited[shard] {
			continue
		}
		visited[shard] = true
		spec := l.compiled.entitySpecs[shard]
		if spec == nil || len(spec.pages) != 1 || len(spec.Objects) != 1 {
			return false
		}
		if _, due, ok := l.Store.entityPageCache.borrow(spec.pages[0].cacheKey, l.Version); ok && !due {
			continue
		}
		physical[spec.Objects[0].Key] = true
		if len(physical) > len(objects)+keep {
			return true
		}
	}
	return false
}

func (l *PersistedIndexLookup) loadStringSortKeys(ctx context.Context, spec IndexSpec, ids []string, keep int) (map[string][]string, bool, error) {
	objects, ok := secondaryIndexShardObjects(spec.Objects)
	if !ok {
		return nil, false, nil
	}
	for _, o := range objects {
		shard, ok := secondaryIndexShardIDFromRole(o.Role)
		if !ok || !strings.HasPrefix(shard, "s_") || o.ContentHash == "" || o.SchemaHash == "" || o.Key == "" {
			return nil, false, nil
		}
	}
	objects = uniqueIndexObjects(objects)
	if !l.sortIndexCheaper(ids, keep, objects) {
		return nil, false, nil
	}
	indexes := make([]SecondaryIndex, len(objects))
	err := runBoundedJobs(ctx, len(objects), parquetio.BatchLookupConcurrency(ctx, 8), func(c context.Context, i int) error {
		v, ok, err := l.Store.loadParquetSecondaryIndexShardObject(c, l.TenantID, l.Version, spec, objects[i])
		if err != nil {
			return err
		}
		if !ok {
			return ErrNotFound
		}
		indexes[i] = v
		return nil
	})
	if err != nil {
		return nil, false, err
	}
	index := mergeSecondaryIndexShards(indexes)
	if !fieldIndexMatchesCatalog(index, spec, l.Version) {
		return nil, false, nil
	}
	// Keep the inverse map in the existing byte-bounded postings cache.
	// Shard names are case folded and cannot provide the actual order.
	values := make([]string, spec.EntryCount)
	out := make(map[string][]string, len(values))
	for key, list := range index.Values {
		value, ok := strings.CutPrefix(key, "s:")
		if !ok {
			return nil, false, nil
		}
		for _, id := range list {
			k := len(out)
			if k >= len(values) || out[id] != nil {
				return nil, false, nil
			}
			values[k] = value
			out[id] = values[k : k+1 : k+1]
		}
	}
	return out, len(out) == len(values), ctx.Err()
}
