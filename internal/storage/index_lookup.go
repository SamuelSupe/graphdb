package storage

import (
	"context"
	"errors"
	"reflect"
	"sort"
	"sync"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

type PersistedIndexLookup struct {
	reverseOnce     sync.Once
	reverseErr      error
	reverseCompiled *compiledScanCatalog
	compiledOnce    sync.Once
	compiled        *compiledScanCatalog
	compiledErr     error
	Store           *TenantStore
	TenantID        string
	Version         int64
	Catalog         IndexCatalog
	ReverseCatalog  *ReverseIndexCatalog

	pageMu    sync.Mutex
	pageCache map[string]EntityPageData
	pageMeta  map[string]ObjectMeta

	recordMu    sync.Mutex
	recordCache map[string]EntityRecord

	edgeMu    sync.Mutex
	edgeCache map[string]map[string][]graph.Edge

	edgeCatalogMu         sync.Mutex
	edgeCatalogByShard    map[string]edgeShardCatalog
	reverseCatalogMu      sync.Mutex
	reverseCatalogByShard map[string]edgeShardCatalog
	entityCatalogMu       sync.Mutex
	entityCatalogByShard  map[string]EntityPageSpec
	fieldCatalogMu        sync.Mutex
	fieldCatalogByKey     map[string]IndexSpec
}

func (l *PersistedIndexLookup) MatchFieldIndex(ctx context.Context, kind string, field string, values []any) ([]string, bool, error) {
	return l.matchFieldIDs(ctx, kind, field, values, false)
}

func (l *PersistedIndexLookup) BorrowFieldIndex(ctx context.Context, kind, field string, values []any) ([]string, bool, error) {
	return l.matchFieldIDs(ctx, kind, field, values, true)
}

func (l *PersistedIndexLookup) matchFieldIDs(ctx context.Context, kind, field string, values []any, borrow bool) ([]string, bool, error) {
	buckets, ok, err := l.fieldIndexBuckets(ctx, kind, field, values, l.matchFieldPostings)
	if err != nil || !ok {
		return nil, ok, err
	}
	if borrow {
		if ids, err := singleFieldPosting(ctx, buckets); ids != nil || err != nil {
			return ids, true, err
		}
	}
	ids := make([]string, 0, fieldMatchCapacity(buckets))
	if err := visitFieldBuckets(ctx, buckets, "", func(id string) (bool, error) {
		ids = append(ids, id)
		return true, nil
	}); err != nil {
		return nil, true, err
	}
	return ids, true, nil
}

// Scalar aliases can add empty lists. Fall back to the standard merge for
// multiple lists or repeated IDs, even within a single list.
func singleFieldPosting(ctx context.Context, buckets [][]string) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var ids []string
	for _, bucket := range buckets {
		if len(bucket) == 0 {
			continue
		}
		if ids != nil {
			return nil, nil
		}
		ids = bucket
	}
	last := ""
	for _, id := range ids {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if id <= last {
			return nil, nil
		}
		last = id
	}
	return ids[:len(ids):len(ids)], nil
}

// Do not add overlapping postings or reserve an unbounded result before
// checking cancellation during the merge.
func fieldMatchCapacity(buckets [][]string) int {
	largest := 0
	for _, bucket := range buckets {
		largest = max(largest, len(bucket))
	}
	return min(largest, 4096)
}

func (l *PersistedIndexLookup) OutEdges(ctx context.Context, from string, allowed map[string]struct{}) ([]graph.Edge, bool, error) {
	if l == nil || l.Catalog.Version != l.Version {
		return nil, false, nil
	}
	edges := make([]graph.Edge, 0)
	ok, err := l.visitRangeEdges(ctx, from, allowed, "", "out", func(edge graph.Edge, _ string) (bool, error) { edges = append(edges, edge); return true, nil })
	if err != nil || !ok {
		return nil, ok, err
	}
	return edges, true, nil
}

func (l *PersistedIndexLookup) InEdges(ctx context.Context, to string, allowed map[string]struct{}) ([]graph.Edge, bool, error) {
	if l == nil || l.ReverseCatalog == nil || l.ReverseCatalog.Version != l.Version {
		return nil, false, nil
	}
	edges := make([]graph.Edge, 0)
	ok, err := l.visitRangeEdges(ctx, to, allowed, "", "in", func(edge graph.Edge, _ string) (bool, error) { edges = append(edges, edge); return true, nil })
	if err != nil || !ok {
		return nil, ok, err
	}
	return edges, true, nil
}

func (l *PersistedIndexLookup) GetEntity(ctx context.Context, id string, fields []string) (graph.Entity, bool, error) {
	if l == nil || l.Catalog.Version != l.Version {
		return graph.Entity{}, false, nil
	}
	if err := ctx.Err(); err != nil {
		return graph.Entity{}, false, err
	}
	if err := l.compileCatalog(); err != nil {
		return graph.Entity{}, false, nil
	}
	for _, shard := range indexShardIDCandidates(id) {
		if spec, ok := l.catalogEntityPageSpec(shard); ok && hasIndexRanges(spec.Objects) {
			entity, found, err := l.getEntityFromRangePage(ctx, id, fields, spec)
			if err != nil || found {
				return entity, found, err
			}
		}
	}
	if l.Store.UseEntityRecordsForRead {
		record, err := l.loadEntityRecord(ctx, id)
		if err != nil && ctx.Err() != nil {
			return graph.Entity{}, false, err
		}
		if err == nil && l.entityRecordMatchesCatalog(record, id) {
			if spec, ok := l.catalogEntityPageSpec(record.Page); ok && !hasIndexRanges(spec.Objects) && specFormat(spec.Format) == IndexFormatParquet {
				entity, found, err := l.getEntityFromParquetPage(ctx, record, fields, spec)
				if err != nil || found {
					return entity, found, err
				}
			}
		}
	}
	for _, shard := range indexShardIDCandidates(id) {
		if spec, ok := l.catalogEntityPageSpec(shard); ok && !hasIndexRanges(spec.Objects) {
			entity, found, err := l.getEntityByIDFromParquetPage(ctx, id, fields, spec)
			if err != nil || found {
				return entity, found, err
			}
		}
	}
	return graph.Entity{}, false, nil
}

func (l *PersistedIndexLookup) loadEntityRecord(ctx context.Context, id string) (EntityRecord, error) {
	l.recordMu.Lock()
	if record, ok := l.recordCache[id]; ok {
		l.recordMu.Unlock()
		return record, nil
	}
	l.recordMu.Unlock()

	record, err := l.Store.loadEntityRecord(ctx, l.TenantID, id)
	if err != nil {
		return EntityRecord{}, err
	}
	if record.Deleted {
		return EntityRecord{}, ErrNotFound
	}

	l.recordMu.Lock()
	if l.recordCache == nil {
		l.recordCache = map[string]EntityRecord{}
	}
	l.recordCache[id] = record
	l.recordMu.Unlock()
	return record, nil
}

func (l *PersistedIndexLookup) catalogFieldSpec(kind string, field string) (IndexSpec, bool) {
	l.fieldCatalogMu.Lock()
	defer l.fieldCatalogMu.Unlock()
	if l.fieldCatalogByKey == nil {
		l.fieldCatalogByKey = make(map[string]IndexSpec, len(l.Catalog.Indexes))
		for _, index := range l.Catalog.Indexes {
			if index.Status == "ready" {
				l.fieldCatalogByKey[graph.IdentityTuple(index.Kind, index.Field)] = index
			}
		}
	}
	index, ok := l.fieldCatalogByKey[graph.IdentityTuple(kind, field)]
	return index, ok
}

func fieldIndexMatchesCatalog(index SecondaryIndex, spec IndexSpec, version int64) bool {
	if index.Version > version || index.Kind != spec.Kind || index.Field != spec.Field {
		return false
	}
	if !index.cacheVerified && !secondaryIndexSpecContentHashMatches(index, spec) {
		return false
	}
	entryCount, distinctValues := secondaryIndexCounts(index)
	if entryCount != spec.EntryCount || distinctValues != spec.DistinctValues {
		return false
	}
	return indexTopValuesMatchCatalog(index, spec.TopValues)
}

func edgeShardMatchesCatalog(shard EdgeShardData, spec EdgeShard, version int64) bool {
	if shard.Version > version || shard.RelationType != spec.RelationType || shard.Shard != spec.Shard || len(shard.Edges) != spec.EdgeCount {
		return false
	}
	return shard.cacheVerified || (spec.ContentHash != "" && edgeShardContentHash(shard) == spec.ContentHash)
}

func (l *PersistedIndexLookup) entityRecordMatchesCatalog(record EntityRecord, id string) bool {
	_, pageExists := l.catalogEntityPageSpec(record.Page)
	return !record.Deleted &&
		record.Version <= l.Version &&
		indexTenantMatches(record.TenantID, l.TenantID) &&
		record.ID == id &&
		record.Entity.ID == id &&
		indexShardIDMatches(id, record.Page) &&
		pageExists
}

func (l *PersistedIndexLookup) entityRecordMatchesPage(ctx context.Context, record EntityRecord) (bool, error) {
	if ok, done, err := l.entityRecordMatchesPageHash(ctx, record); done || err != nil {
		return ok, err
	}
	page, err := l.loadEntityPage(ctx, record.Page)
	if errors.Is(err, ErrNotFound) {
		return false, nil
	}
	if err != nil {
		if ctx.Err() != nil {
			return false, err
		}
		return false, nil
	}
	if page.Shard != record.Page || page.Version > l.Version || !indexTenantMatches(page.TenantID, l.TenantID) {
		return false, nil
	}
	if spec, ok := l.catalogEntityPageSpec(record.Page); !ok || spec.ContentHash == "" || entityPageContentHash(page) != spec.ContentHash {
		return false, nil
	}
	entity, ok := page.findEntity(record.ID)
	if !ok {
		return false, nil
	}
	return reflect.DeepEqual(entity, record.Entity), nil
}

func (l *PersistedIndexLookup) entityRecordMatchesPageHash(ctx context.Context, record EntityRecord) (bool, bool, error) {
	if record.PageHash == "" || record.PageETag == "" || record.ContentHash == "" {
		return false, false, nil
	}
	if entityRecordContentHash(record) != record.ContentHash {
		return false, true, nil
	}
	spec, ok := l.catalogEntityPageSpec(record.Page)
	if !ok || spec.ContentHash == "" {
		return false, true, nil
	}
	if record.PageHash != spec.ContentHash {
		return false, true, nil
	}
	meta, err := l.loadEntityPageMeta(ctx, record.Page)
	if errors.Is(err, ErrNotFound) {
		return false, true, nil
	}
	if err != nil {
		if ctx.Err() != nil {
			return false, true, err
		}
		return false, true, nil
	}
	return meta.ETag == record.PageETag, true, nil
}

func (l *PersistedIndexLookup) loadEntityPageMeta(ctx context.Context, shard string) (ObjectMeta, error) {
	l.pageMu.Lock()
	if meta, ok := l.pageMeta[shard]; ok {
		l.pageMu.Unlock()
		return meta, nil
	}
	l.pageMu.Unlock()

	spec, ok := l.catalogEntityPageSpec(shard)
	if !ok || specFormat(spec.Format) != IndexFormatParquet {
		return ObjectMeta{}, ErrNotFound
	}
	key := l.Store.entityPageObjectKey(l.TenantID, l.Version, spec)
	meta, err := objectMeta(ctx, l.Store.Objects, key)
	if err != nil {
		return meta, err
	}

	l.pageMu.Lock()
	if l.pageMeta == nil {
		l.pageMeta = map[string]ObjectMeta{}
	}
	l.pageMeta[shard] = meta
	l.pageMu.Unlock()
	return meta, nil
}

func indexTenantMatches(objectTenantID string, tenantID string) bool {
	return objectTenantID == "" || objectTenantID == tenantID
}

func (l *PersistedIndexLookup) catalogEntityPageSpec(shard string) (EntityPageSpec, bool) {
	if l.Store != nil && l.compileCatalog() == nil {
		return l.compiled.entitySpec(shard)
	}
	l.entityCatalogMu.Lock()
	defer l.entityCatalogMu.Unlock()
	if l.entityCatalogByShard == nil {
		l.entityCatalogByShard = make(map[string]EntityPageSpec, len(l.Catalog.EntityPages))
		for _, page := range l.Catalog.EntityPages {
			l.entityCatalogByShard[page.Shard] = page
		}
	}
	page, ok := l.entityCatalogByShard[shard]
	return page, ok
}

func (l *PersistedIndexLookup) loadEntityPage(ctx context.Context, shard string) (EntityPageData, error) {
	l.pageMu.Lock()
	if page, ok := l.pageCache[shard]; ok {
		l.pageMu.Unlock()
		return page, nil
	}
	l.pageMu.Unlock()

	if spec, ok := l.catalogEntityPageSpec(shard); ok && specFormat(spec.Format) == IndexFormatParquet {
		loaded, _, ok, err := l.Store.borrowValidatedParquetEntityPageObject(ctx, l.TenantID, l.Version, spec)
		if err != nil || !ok {
			if err != nil {
				return EntityPageData{}, err
			}
			return EntityPageData{}, ErrNotFound
		}
		page := loaded
		l.pageMu.Lock()
		if l.pageCache == nil {
			l.pageCache = map[string]EntityPageData{}
		}
		l.pageCache[shard] = page
		l.pageMu.Unlock()
		return page, nil
	}
	return EntityPageData{}, ErrNotFound
}

// Both page decoders and ordered range assembly produce immutable rows in
// ID order. A point lookup need not allocate a second index for the whole page.
func (page EntityPageData) findEntity(id string) (graph.Entity, bool) {
	return findPageEntity(page.Entities, id)
}

func findPageEntity(rows []graph.Entity, id string) (graph.Entity, bool) {
	n := sort.Search(len(rows), func(i int) bool { return rows[i].ID >= id })
	if n == len(rows) || rows[n].ID != id {
		return graph.Entity{}, false
	}
	return rows[n], true
}

func indexTopValuesMatchCatalog(index SecondaryIndex, expected []IndexValueStat) bool {
	actual := secondaryIndexTopValues(index, len(expected))
	if len(actual) != len(expected) {
		return false
	}
	for i := range expected {
		if actual[i] != expected[i] {
			return false
		}
	}
	return true
}

func secondaryIndexTopValues(index SecondaryIndex, limit int) []IndexValueStat {
	if limit <= 0 {
		return nil
	}
	values := make([]IndexValueStat, 0, len(index.Values))
	for value, ids := range index.Values {
		if len(ids) > 0 {
			values = append(values, IndexValueStat{Value: value, Count: len(ids)})
		}
	}
	sort.Slice(values, func(i, j int) bool {
		if values[i].Count == values[j].Count {
			return values[i].Value < values[j].Value
		}
		return values[i].Count > values[j].Count
	})
	if len(values) > limit {
		values = values[:limit]
	}
	return values
}

func relationAllowedForLookup(relationType string, allowed map[string]struct{}) bool {
	if len(allowed) == 0 {
		return true
	}
	_, ok := allowed[relationType]
	return ok
}

func (l *PersistedIndexLookup) compileCatalog() error {
	l.compiledOnce.Do(func() { l.compiled, l.compiledErr = l.Store.compiledScanCatalog(l.TenantID, l.Catalog, "") })
	return l.compiledErr
}
