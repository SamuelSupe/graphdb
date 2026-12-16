package storage

import (
	"context"
	"strconv"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"github.com/SamuelSupe/graphdb/v3/internal/query"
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
	buckets, ok, err := l.fieldIndexBuckets(ctx, kind, field, values, l.fieldPostings)
	if err != nil || !ok {
		return false, err
	}
	return true, visitFieldBuckets(ctx, buckets, startID, visit)
}

func (l *PersistedIndexLookup) fieldPostings(ctx context.Context, spec IndexSpec, object IndexObject, sharded bool) (map[string][]string, bool, error) {
	return l.cachedFieldPostings(ctx, spec, object, sharded, "")
}

// MatchFieldIndex also serves sorted and aggregated queries. Keep the
// object's revalidation deadline even when decoded postings are available.
// A packed object is verified separately for each logical content hash.
func (l *PersistedIndexLookup) matchFieldPostings(ctx context.Context, spec IndexSpec, object IndexObject, sharded bool) (map[string][]string, bool, error) {
	s := l.Store
	if sharded && s.s3IndexOptimizations && object.Key != "" && object.ContentHash != "" && object.SchemaHash != "" {
		version := s.indexObjectCacheVersion(l.TenantID, l.Version, object.Key)
		cacheKey := indexObjectCacheKey("secondary_index", l.TenantID, version, object.Key, object.ContentHash, object.SchemaHash)
		if s.indexCache.freshVerifiedContent(cacheKey, object.ContentHash) {
			// Bind the decoded result to the catalog upper bound, too.
			return l.cachedFieldPostings(ctx, spec, object, true, "match:"+strconv.FormatInt(l.Version, 10)+"\x00")
		}
	}
	return l.loadFieldPostings(ctx, spec, object, sharded)
}

func (l *PersistedIndexLookup) cachedFieldPostings(ctx context.Context, spec IndexSpec, object IndexObject, sharded bool, scope string) (map[string][]string, bool, error) {
	key, hash, schema := object.Key, object.ContentHash, object.SchemaHash
	if !sharded {
		key = firstIndexObjectKey(spec.Objects, "postings", "")
		hash, schema = spec.ContentHash, spec.SchemaHash
	}
	cacheKey := scope + l.TenantID + "\x00" + strconv.FormatInt(indexObjectVersion(l.Version, key), 10) + "\x00" + graph.IdentityTuple(spec.Kind, spec.Field) + "\x00" + key + "\x00" + hash + "\x00" + schema + "\x00" + strconv.FormatBool(secondaryIndexSpecUnique(spec))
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
	buckets, ok, err := l.filteredFieldBuckets(ctx, kind, field, filters)
	if err != nil || !ok {
		return ok, err
	}
	return true, visitFieldBuckets(ctx, buckets, startID, visit)
}

func (l *PersistedIndexLookup) filteredFieldBuckets(ctx context.Context, kind, field string, filters []query.Filter) ([][]string, bool, error) {
	if l == nil || l.Catalog.Version != l.Version {
		return nil, false, nil
	}
	spec, ok := l.catalogFieldSpec(kind, field)
	if !ok || specFormat(spec.Format) != IndexFormatParquet || spec.ContentHash == "" {
		return nil, false, nil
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
				return nil, false, err
			}
			return nil, false, nil
		}
		if !ok {
			return nil, false, nil
		}
		for key, ids := range postings {
			if err := ctx.Err(); err != nil {
				return nil, false, err
			}
			if match(key) {
				buckets = append(buckets, ids)
			}
		}
	}
	return buckets, true, nil
}

func visitFieldBuckets(ctx context.Context, buckets [][]string, startID string, visit func(string) (bool, error)) error {
	return graph.VisitSortedIDs(buckets, startID, func(id string) (bool, error) {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		return visit(id)
	})
}

// Materialized matches use the object cache and its revalidation/metrics.
// Visitors may also reuse decoded postings between pages. Both group by file.
func (l *PersistedIndexLookup) fieldIndexBuckets(ctx context.Context, kind, field string, values []any,
	load func(context.Context, IndexSpec, IndexObject, bool) (map[string][]string, bool, error),
) ([][]string, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	if l == nil || l.Catalog.Version != l.Version {
		return nil, false, nil
	}
	spec, ok := l.catalogFieldSpec(kind, field)
	if !ok || specFormat(spec.Format) != IndexFormatParquet || spec.ContentHash == "" {
		return nil, false, nil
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
			return nil, false, err
		}
		keys, supported := secondaryIndexLookupKeys(value)
		if !supported {
			return nil, false, nil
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
			return nil, false, err
		}
		postings, ok, err := load(ctx, spec, file.object, sharded)
		if err != nil || !ok {
			return nil, false, ctx.Err()
		}
		for key := range file.keys {
			buckets = append(buckets, postings[key])
		}
	}
	return buckets, true, nil
}

func (l *PersistedIndexLookup) loadFieldPostings(ctx context.Context, spec IndexSpec, object IndexObject, sharded bool) (map[string][]string, bool, error) {
	if sharded {
		index, ok, err := l.Store.loadParquetSecondaryIndexShardObject(ctx, l.TenantID, l.Version, spec, object)
		return index.Values, ok, err
	}
	index, ok, err := l.Store.loadParquetSecondaryIndexObject(ctx, l.TenantID, l.Version, spec)
	return index.Values, ok && indexTenantMatches(index.TenantID, l.TenantID) && fieldIndexMatchesCatalog(index, spec, l.Version), err
}
