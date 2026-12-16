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
	out := make(map[string]graph.Entity, len(ids))
	ok, err := l.visitEntityBatch(ctx, ids, func(i int, entity graph.Entity) {
		out[ids[i]] = trimEntityFields(entity, fields)
	})
	if err != nil || !ok {
		return nil, false, err
	}
	return out, true, nil
}

// BorrowEntities preserves input order and repetitions, sharing immutable
// contents of validated pages. A missing candidate invalidates the whole batch.
func (l *PersistedIndexLookup) BorrowEntities(ctx context.Context, ids []string, out []graph.Entity) (bool, error) {
	if len(out) != len(ids) {
		return false, nil
	}
	return l.visitEntityBatch(ctx, ids, func(i int, entity graph.Entity) {
		out[i] = entity
	})
}

type compiledEntitySpec struct {
	EntityPageSpec
	pages []entityBatchPage
}

type entityBatchPage struct {
	spec     *EntityPageSpec
	part     int // -1 for a whole shard
	key      string
	cacheKey string
}

// Compile only immutable routing data. The decoded page and its freshness
// are still looked up on every read, under the shared cache's byte budget.
func (s *TenantStore) compileEntitySpec(tenant string, version int64, spec EntityPageSpec) (*compiledEntitySpec, int64) {
	ranged := hasIndexRanges(spec.Objects)
	n := 1
	if ranged {
		n = len(spec.Objects)
	}
	route := &compiledEntitySpec{EntityPageSpec: spec, pages: make([]entityBatchPage, n)}
	bytes := int64(64 * n)
	for i := range route.pages {
		target := &route.pages[i]
		target.spec = &route.EntityPageSpec
		key, hash, schema := "", spec.ContentHash, spec.SchemaHash
		if ranged {
			object := spec.Objects[i]
			target.part, target.key = i, object.Key
			key, hash, schema = object.Key, object.ContentHash, object.SchemaHash
		} else {
			target.part, target.key = -1, spec.Shard
			key = s.entityPageObjectKey(tenant, version, spec)
			if s.s3IndexOptimizations && isImmutableDataPlaneKey(key) {
				target.key = key
			}
		}
		if key != "" && hash != "" && schema != "" {
			target.cacheKey = s.entityPageObjectCacheKey(tenant, version, key, hash, schema)
			bytes += int64(len(target.cacheKey))
		}
	}
	return route, bytes
}

// The callback is serialized across physical pages, including legacy shard
// candidates that may cover the same ID. Discard all output on a miss.
func (l *PersistedIndexLookup) visitEntityBatch(ctx context.Context, ids []string, visit func(int, graph.Entity)) (bool, error) {
	if l == nil || l.Catalog.Version != l.Version {
		return false, nil
	}
	if len(ids) == 0 {
		return true, nil
	}
	if err := l.compileCatalog(); err != nil {
		return false, nil
	}
	type pageGroup struct {
		*entityBatchPage
		positions []int
	}
	// Keep validated rows only for this call. Logical pages may share an
	// object, so key by shard/range descriptor, not the physical object key.
	// Only a cache miss needs a positions list and a subsequent scatter.
	count := min(len(ids), len(l.compiled.entitySpecs))
	warm := make(map[*entityBatchPage][]graph.Entity, count)
	var pending map[*entityBatchPage]*pageGroup
	var misses []*pageGroup
	found := make([]bool, len(ids))
	collect := func(rows []graph.Entity, i int) {
		if entity, ok := findPageEntity(rows, ids[i]); ok {
			visit(i, entity)
			found[i] = true
		}
	}
	for i, id := range ids {
		for _, shard := range indexShardIDCandidates(id) {
			spec := l.compiled.entitySpecs[shard]
			if spec == nil {
				continue
			}
			n := 0
			if len(spec.pages) > 1 {
				n = rangeObjectIndex(spec.Objects, id)
			}
			page := &spec.pages[n]
			if rows, ok := warm[page]; ok {
				collect(rows, i)
				continue
			}
			if group := pending[page]; group != nil {
				group.positions = append(group.positions, i)
				continue
			}
			entry, revalidate, ok := l.Store.entityPageCache.borrow(page.cacheKey, l.Version)
			if !ok || revalidate || entry.page.Shard != page.spec.Shard {
				if pending == nil {
					pending = make(map[*entityBatchPage]*pageGroup)
				}
				group := &pageGroup{page, []int{i}}
				pending[page] = group
				misses = append(misses, group)
				continue
			}
			if stats := entityPageVisitTraceStatsFromContext(ctx); stats != nil {
				stats.decodedCacheHits++
			}
			if page.part >= 0 {
				if err := validateEntityRange(entry.page, page.spec.Objects[page.part]); err != nil {
					return false, err
				}
			}
			warm[page] = entry.page.Entities
			collect(entry.page.Entities, i)
		}
	}
	loadShard := func(g *pageGroup, pack *entityBatchRead) (EntityPageData, bool, error) {
		if g.part >= 0 {
			return l.Store.borrowEntityRange(ctx, l.TenantID, l.Version, *g.spec, g.part)
		}
		page, _, available, err := l.Store.borrowEntityPageInBatch(ctx, l.TenantID, l.Version, *g.spec, pack)
		return page, available, err
	}
	collectShard := func(page EntityPageData, positions []int) {
		for _, i := range positions {
			collect(page.Entities, i)
		}
	}
	// Submit misses in a stable order so concurrent queries can share loads.
	sort.Slice(misses, func(i, j int) bool {
		if misses[i].key != misses[j].key {
			return misses[i].key < misses[j].key
		}
		return misses[i].spec.Shard < misses[j].spec.Shard
	})

	if len(misses) == 1 {
		shard := misses[0]
		page, available, err := loadShard(shard, nil)
		if !available && err == nil {
			err = ErrNotFound
		}
		if errors.Is(err, ErrNotFound) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		collectShard(page, shard.positions)
	} else if len(misses) > 1 {
		// Read different physical objects concurrently. Keep shards of one
		// immutable pack together, even when the persistent caches are off.
		jobs := make(chan []*pageGroup, len(misses))
		for len(misses) > 0 {
			first := misses[0]
			n := 1
			if first.part < 0 && l.Store.s3IndexOptimizations && isImmutableDataPlaneKey(first.key) {
				for n < len(misses) && misses[n].key == first.key && misses[n].part < 0 {
					n++
				}
			}
			jobs <- misses[:n]
			misses = misses[n:]
		}
		close(jobs)
		workers := min(len(jobs), parquetio.BatchLookupConcurrency(ctx, entityBatchLookupConcurrency))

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
				for group := range jobs {
					var pack *entityBatchRead
					if len(group) > 1 {
						pack = &entityBatchRead{key: group[0].key}
					}
					for _, shard := range group {
						if shouldStop() {
							return
						}
						if err := ctx.Err(); err != nil {
							setErr(err)
							return
						}
						page, available, err := loadShard(shard, pack)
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
						mu.Lock()
						collectShard(page, shard.positions)
						mu.Unlock()
					}
				}
			}()
		}
		wg.Wait()
		if firstErr != nil {
			return false, firstErr
		}
		if unavailable {
			return false, nil
		}
	}
	for _, ok := range found {
		if !ok {
			return false, nil
		}
	}
	return true, nil
}
