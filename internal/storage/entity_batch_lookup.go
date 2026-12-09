package storage

import (
	"context"
	"errors"
	"sort"
	"sync"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"github.com/SamuelSupe/graphdb/v3/internal/storage/parquetio"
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
	groups := map[string][]string{}
	specs := map[string]EntityPageSpec{}
	parents := map[string]EntityPageSpec{}
	rangeIndexes := map[string]int{}
	for _, id := range ids {
		for _, shard := range indexShardIDCandidates(id) {
			spec, exists := l.catalogEntityPageSpec(shard)
			if !exists {
				continue
			}
			key := shard
			if hasIndexRanges(spec.Objects) {
				n := rangeObjectIndex(spec.Objects, id)
				object := spec.Objects[n]
				key = object.Key
				parents[key] = spec
				rangeIndexes[key] = n
				spec = entityRangeSpec(spec, object)
			}
			specs[key] = spec
			groups[key] = append(groups[key], id)
		}
	}

	out := make(map[string]graph.Entity, len(ids))
	loadShard := func(shard string) (EntityPageData, bool, error) {
		if parent, ranged := parents[shard]; ranged {
			return l.Store.borrowEntityRange(ctx, l.TenantID, l.Version, parent, rangeIndexes[shard])
		}
		page, _, available, err := l.Store.borrowValidatedParquetEntityPageObject(ctx, l.TenantID, l.Version, specs[shard])
		return page, available, err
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
	for shard, shardIDs := range groups {
		spec, ok := specs[shard]
		if !ok {
			return nil, false, nil
		}
		objKey := firstIndexObjectKey(spec.Objects, "page", l.Store.parquetEntityPageVersionKey(l.TenantID, l.Version, spec.Shard))
		if !hasIndexRanges(spec.Objects) && l.Store.hasFastCachedEntityPage(l.TenantID, l.Version, objKey, spec.ContentHash, spec.SchemaHash) {
			page, available, err := loadShard(shard)
			if !available && err == nil {
				err = ErrNotFound
			}
			if errors.Is(err, ErrNotFound) {
				return nil, false, nil
			}
			if err != nil {
				return nil, false, err
			}
			collectShard(page, shardIDs, out)
			continue
		}
		misses = append(misses, shard)
	}
	sort.Strings(misses)

	if len(misses) == 1 {
		shard := misses[0]
		page, available, err := loadShard(shard)
		if !available && err == nil {
			err = ErrNotFound
		}
		if errors.Is(err, ErrNotFound) {
			return nil, false, nil
		}
		if err != nil {
			return nil, false, err
		}
		collectShard(page, groups[shard], out)
	} else if len(misses) > 1 {
		workers := min(len(misses), parquetio.BatchLookupConcurrency(ctx, entityBatchLookupConcurrency))
		jobs := make(chan string, len(misses))
		for _, shard := range misses {
			jobs <- shard
		}
		close(jobs)

		var mu sync.Mutex
		var wg sync.WaitGroup
		var firstErr error
		unavailable := false
		shouldStop := func() bool {
			mu.Lock()
			stop := firstErr != nil || unavailable
			mu.Unlock()
			return stop
		}
		setUnavailable := func() {
			mu.Lock()
			unavailable = true
			mu.Unlock()
		}
		setErr := func(err error) {
			mu.Lock()
			if firstErr == nil {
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
					page, available, err := loadShard(shard)
					if !available && err == nil {
						err = ErrNotFound
					}
					if errors.Is(err, ErrNotFound) {
						setUnavailable()
						return
					}
					if err != nil {
						setErr(err)
						return
					}
					local := make(map[string]graph.Entity, len(groups[shard]))
					collectShard(page, groups[shard], local)
					mu.Lock()
					for id, entity := range local {
						out[id] = entity
					}
					mu.Unlock()
				}
			}()
		}
		wg.Wait()
		if firstErr != nil {
			return nil, false, firstErr
		}
		if unavailable {
			return nil, false, nil
		}
	}
	for _, id := range ids {
		if _, exists := out[id]; !exists {
			return nil, false, nil
		}
	}
	return out, true, nil
}
