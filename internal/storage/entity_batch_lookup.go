package storage

import (
	"context"
	"errors"
	"sort"
	"sync"

	"github.com/SamuelSupe/graphdb/v2/internal/graph"
	"github.com/SamuelSupe/graphdb/v2/internal/storage/parquetio"
)

const entityBatchLookupConcurrency = 16

func (l *PersistedIndexLookup) GetEntities(ctx context.Context, ids []string, fields []string) (map[string]graph.Entity, bool, error) {
	if l == nil || l.Catalog.Version != l.Version {
		return nil, false, nil
	}
	if len(ids) == 0 {
		return map[string]graph.Entity{}, true, nil
	}
	if err := l.compileCatalog(); err != nil {
		return nil, false, nil
	}
	pages := entityBatchPages{}
	for _, id := range ids {
		for _, shard := range indexShardIDCandidates(id) {
			if spec, exists := l.catalogEntityPageSpec(shard); exists {
				pages.add(spec, id)
			}
		}
	}
	out := make(map[string]graph.Entity, len(ids))
	if err := l.readEntityBatch(ctx, pages, fields, out, false); err != nil {
		if errors.Is(err, ErrNotFound) {
			return nil, false, nil
		}
		return nil, false, err
	}
	for _, id := range ids {
		if _, exists := out[id]; !exists {
			return nil, false, nil
		}
	}
	return out, true, nil
}

type entityBatchPage struct {
	spec       EntityPageSpec
	rangeIndex int
	ids        []string
}

type entityBatchPages map[string]*entityBatchPage

func (pages entityBatchPages) add(spec EntityPageSpec, id string) {
	key, n := spec.Shard, -1
	if hasIndexRanges(spec.Objects) {
		n = rangeObjectIndex(spec.Objects, id)
		key = spec.Objects[n].Key
	}
	page := pages[key]
	if page == nil {
		page = &entityBatchPage{spec: spec, rangeIndex: n}
		pages[key] = page
	}
	page.ids = append(page.ids, id)
}

// A missing ID in a readable page is omitted. An unreadable page cannot prove
// absence, so leave the decision to fall back or fail to the caller.
func (l *PersistedIndexLookup) readEntityBatch(ctx context.Context, pages entityBatchPages, fields []string, out map[string]graph.Entity, retainPages bool) error {
	loadShard := func(shard string) (EntityPageData, error) {
		group := pages[shard]
		var page EntityPageData
		var available bool
		var err error
		if group.rangeIndex >= 0 {
			page, available, err = l.Store.borrowEntityRange(ctx, l.TenantID, l.Version, group.spec, group.rangeIndex)
		} else {
			page, _, available, err = l.Store.borrowValidatedParquetEntityPageObject(ctx, l.TenantID, l.Version, group.spec)
		}
		if !available && err == nil {
			err = ErrNotFound
		}
		if err == nil && retainPages {
			l.pageMu.Lock()
			if l.pageCache == nil {
				l.pageCache = make(map[string]EntityPageData)
			}
			l.pageCache[shard] = page
			l.pageMu.Unlock()
		}
		return page, err
	}
	collectShard := func(page EntityPageData, shardIDs []string, dst map[string]graph.Entity) {
		for _, id := range shardIDs {
			n := sort.Search(len(page.Entities), func(n int) bool { return page.Entities[n].ID >= id })
			if n == len(page.Entities) || page.Entities[n].ID != id {
				continue
			}
			dst[id] = trimEntityFields(page.Entities[n], fields)
		}
	}

	// Serve already-cached pages synchronously first without spawning workers,
	// and sort uncached misses so concurrent queries coalesce on singleflight.
	var misses []string
	for shard, group := range pages {
		if retainPages {
			l.pageMu.Lock()
			page, found := l.pageCache[shard]
			l.pageMu.Unlock()
			if found {
				collectShard(page, group.ids, out)
				continue
			}
		}
		spec := group.spec
		if group.rangeIndex >= 0 {
			spec = entityRangeSpec(spec, spec.Objects[group.rangeIndex])
		}
		objKey := firstIndexObjectKey(spec.Objects, "page", l.Store.parquetEntityPageVersionKey(l.TenantID, l.Version, spec.Shard))
		if l.Store.hasFastCachedEntityPage(l.TenantID, l.Version, objKey, spec.ContentHash, spec.SchemaHash) {
			page, err := loadShard(shard)
			if err != nil {
				return err
			}
			collectShard(page, group.ids, out)
			continue
		}
		misses = append(misses, shard)
	}
	sort.Strings(misses)

	if len(misses) == 1 {
		shard := misses[0]
		page, err := loadShard(shard)
		if err != nil {
			return err
		}
		collectShard(page, pages[shard].ids, out)
	} else if len(misses) > 1 {
		workers := min(len(misses), entityBatchLookupConcurrency)
		if retainPages {
			workers = parquetio.ExistenceLookupConcurrency(workers)
		} else {
			workers = parquetio.BatchLookupConcurrency(ctx, workers)
		}
		jobs := make(chan string, len(misses))
		for _, shard := range misses {
			jobs <- shard
		}
		close(jobs)

		var mu sync.Mutex
		var wg sync.WaitGroup
		var firstErr error
		shouldStop := func() bool {
			mu.Lock()
			stop := firstErr != nil
			mu.Unlock()
			return stop
		}
		setErr := func(err error) {
			mu.Lock()
			if firstErr == nil || errors.Is(firstErr, ErrNotFound) {
				firstErr = err
			}
			mu.Unlock()
		}

		wg.Add(workers)
		for range workers {
			go func() {
				defer wg.Done()
				for shard := range jobs {
					if shouldStop() {
						return
					}
					if err := ctx.Err(); err != nil {
						setErr(err)
						return
					}
					page, err := loadShard(shard)
					if err != nil {
						setErr(err)
						return
					}
					local := make(map[string]graph.Entity, len(pages[shard].ids))
					collectShard(page, pages[shard].ids, local)
					mu.Lock()
					for id, entity := range local {
						out[id] = entity
					}
					mu.Unlock()
				}
			}()
		}
		wg.Wait()
		return firstErr
	}
	return nil
}
