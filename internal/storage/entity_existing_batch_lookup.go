package storage

import (
	"context"
	"sync"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
)

// GetExistingEntities proves absence against the selected version's complete
// entity-page catalog. Missing catalog entries/IDs are absent entities; failure
// to load a catalogued page is an error. It does not change GetEntities' legacy
// all-IDs-required contract.
func (l *PersistedIndexLookup) GetExistingEntities(ctx context.Context, ids, fields []string) (map[string]graph.Entity, bool, error) {
	if l == nil || l.Catalog.Version != l.Version {
		return nil, false, nil
	}
	out := make(map[string]graph.Entity, len(ids))
	// Prefer current shards and consult legacy shards only for unresolved IDs,
	// matching GetEntity's deterministic compatibility order.
	for pass := 0; pass < 2; pass++ {
		groups := map[string][]string{}
		for _, id := range ids {
			if _, found := out[id]; found {
				continue
			}
			candidates := indexShardIDCandidates(id)
			if pass >= len(candidates) {
				continue
			}
			shard := candidates[pass]
			if _, ok := l.catalogEntityPageSpec(shard); ok {
				groups[shard] = append(groups[shard], id)
			}
		}
		var wg sync.WaitGroup
		var mu sync.Mutex
		var firstErr error
		sem := make(chan struct{}, entityBatchLookupConcurrency)
		for shard, shardIDs := range groups {
			wg.Add(1)
			go func() {
				defer wg.Done()
				select {
				case sem <- struct{}{}:
					defer func() { <-sem }()
				case <-ctx.Done():
					mu.Lock()
					if firstErr == nil {
						firstErr = ctx.Err()
					}
					mu.Unlock()
					return
				}
				page, err := l.loadEntityPage(ctx, shard)
				if err != nil {
					mu.Lock()
					if firstErr == nil {
						firstErr = err
					}
					mu.Unlock()
					return
				}
				local := map[string]graph.Entity{}
				for _, id := range shardIDs {
					if entity, found := l.entityFromCachedPage(shard, id, page); found {
						local[id] = trimEntityFields(entity, fields)
					}
				}
				mu.Lock()
				for id, entity := range local {
					out[id] = entity
				}
				mu.Unlock()
			}()
		}
		wg.Wait()
		if firstErr != nil {
			return nil, false, firstErr
		}
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
	}
	return out, true, nil
}
