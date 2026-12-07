package storage

import (
	"context"
	"strconv"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
	"gitlab.jiagouyun.com/guance/graphdb/internal/query"
)

func estimateFieldLookupBytes(values map[string][]string) int64 {
	size := int64(128)
	for value, ids := range values {
		size += 64 + int64(len(value))
		for _, id := range ids {
			size += 24 + int64(len(id))
		}
	}
	return size
}

func (l *PersistedIndexLookup) VisitFieldIndex(ctx context.Context, kind, field string, values []any, startID string, visit func(string) (bool, error)) (bool, error) {
	return l.visitFieldIndex(ctx, kind, field, values, startID, l.fieldPostings, visit)
}

func (l *PersistedIndexLookup) fieldPostings(ctx context.Context, spec IndexSpec, object IndexObject, sharded bool) (map[string][]string, bool, error) {
	key, hash, schema := object.Key, object.ContentHash, object.SchemaHash
	if !sharded {
		key = firstIndexObjectKey(spec.Objects, "postings", "")
		hash, schema = spec.ContentHash, spec.SchemaHash
	}
	cacheKey := l.TenantID + "\x00" + strconv.FormatInt(indexObjectVersion(l.Version, key), 10) + "\x00" + spec.Kind + "\x00" + spec.Field + "\x00" + key + "\x00" + hash + "\x00" + schema + "\x00" + strconv.FormatBool(secondaryIndexSpecUnique(spec))
	loaded := false
	postings, found, loadErr := l.Store.fieldLookupCache.load(ctx, cacheKey, func() (map[string][]string, bool, error) {
		loaded = true
		return l.loadFieldPostings(ctx, spec, object, sharded)
	})
	if found && !loaded {
		l.Store.recordIndexCache(l.TenantID, "secondary_index", "hit")
	}
	return postings, found, loadErr
}

func (l *PersistedIndexLookup) VisitFilteredFieldIndex(ctx context.Context, kind, field string, filters []query.Filter, startID string, visit func(string) (bool, error)) (bool, error) {
	if l == nil || l.Catalog.Version != l.Version {
		return false, nil
	}
	spec, ok := l.catalogFieldSpec(kind, field)
	if !ok || specFormat(spec.Format) != IndexFormatParquet || spec.ContentHash == "" {
		return false, nil
	}
	objects, sharded := secondaryIndexShardObjectsForFilters(spec.Objects, filters)
	if !sharded {
		objects = []IndexObject{{}}
	}
	match := query.IndexScanKeyMatcher(filters)
	var buckets [][]string
	for _, object := range uniqueIndexObjects(objects) {
		postings, ok, err := l.fieldPostings(ctx, spec, object, sharded)
		if err != nil {
			if ctx.Err() != nil {
				return false, err
			}
			return false, nil
		}
		if !ok {
			return false, nil
		}
		for key, ids := range postings {
			if err := ctx.Err(); err != nil {
				return false, err
			}
			if match(key) {
				buckets = append(buckets, ids)
			}
		}
	}
	return true, graph.VisitSortedIDs(buckets, startID, func(id string) (bool, error) {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		return visit(id)
	})
}

// Materialized matches use the object cache and its revalidation/metrics.
// Visitors may also reuse decoded postings between pages. Both group by file.
func (l *PersistedIndexLookup) visitFieldIndex(ctx context.Context, kind, field string, values []any, startID string,
	load func(context.Context, IndexSpec, IndexObject, bool) (map[string][]string, bool, error),
	visit func(string) (bool, error),
) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if l == nil || l.Catalog.Version != l.Version {
		return false, nil
	}
	spec, ok := l.catalogFieldSpec(kind, field)
	if !ok || specFormat(spec.Format) != IndexFormatParquet || spec.ContentHash == "" {
		return false, nil
	}
	// Several logical shards (and several query values) can point to one pack.
	// Keep only the requested postings when moving on to the next physical file.
	type fileLookup struct {
		object IndexObject
		keys   map[string]struct{}
	}
	files := make(map[[2]string]*fileLookup)
	add := func(object IndexObject, key string) {
		id := [2]string{object.Key, object.ContentHash}
		file := files[id]
		if file == nil {
			file = &fileLookup{object: object, keys: make(map[string]struct{})}
			files[id] = file
		}
		file.keys[key] = struct{}{}
	}
	shards, sharded := secondaryIndexShardObjectMap(spec.Objects)
	for _, value := range values {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		keys, supported := secondaryIndexLookupKeys(value)
		if !supported {
			return false, nil
		}
		for _, key := range keys {
			if !sharded {
				add(IndexObject{}, key)
				continue
			}
			for shard, object := range shards {
				if secondaryIndexShardMayContainValue(shard, key) {
					add(object, key)
				}
			}
		}
	}
	var buckets [][]string
	for _, file := range files {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		postings, ok, err := load(ctx, spec, file.object, sharded)
		if err != nil || !ok {
			return false, ctx.Err()
		}
		for key := range file.keys {
			buckets = append(buckets, postings[key])
		}
	}
	err := graph.VisitSortedIDs(buckets, startID, func(id string) (bool, error) {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		return visit(id)
	})
	return true, err
}

func (l *PersistedIndexLookup) loadFieldPostings(ctx context.Context, spec IndexSpec, object IndexObject, sharded bool) (map[string][]string, bool, error) {
	if sharded {
		index, ok, err := l.Store.loadParquetSecondaryIndexShardObject(ctx, l.TenantID, l.Version, spec, object)
		return index.Values, ok, err
	}
	index, ok, err := l.Store.loadParquetSecondaryIndexObject(ctx, l.TenantID, l.Version, spec)
	return index.Values, ok && indexTenantMatches(index.TenantID, l.TenantID) && fieldIndexMatchesCatalog(index, spec, l.Version), err
}
