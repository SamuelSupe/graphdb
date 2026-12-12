package storage

import (
	"context"

	"github.com/SamuelSupe/graphdb/v2/internal/graph"
)

// GetExistingEntities proves absence against the selected version's complete
// entity-page catalog. Missing catalog entries/IDs are absent entities; failure
// to load a catalogued page is an error. It does not change GetEntities' legacy
// all-IDs-required contract.
func (l *PersistedIndexLookup) GetExistingEntities(ctx context.Context, ids, fields []string) (map[string]graph.Entity, bool, error) {
	if l == nil || l.Catalog.Version != l.Version {
		return nil, false, nil
	}
	if err := l.compileCatalog(); err != nil {
		return nil, false, err
	}
	out := make(map[string]graph.Entity, len(ids))
	// Prefer current shards and consult legacy shards only for unresolved IDs,
	// matching GetEntity's deterministic compatibility order.
	for pass := 0; pass < 2; pass++ {
		pages := entityBatchPages{}
		for _, id := range ids {
			if _, found := out[id]; found {
				continue
			}
			candidates := indexShardIDCandidates(id)
			if pass >= len(candidates) {
				continue
			}
			if spec, ok := l.catalogEntityPageSpec(candidates[pass]); ok {
				if specFormat(spec.Format) != IndexFormatParquet {
					return nil, false, ErrNotFound
				}
				pages.add(spec, id)
			}
		}
		// Distinct-neighbor queries check targets in small batches. Keep only
		// the physical pages touched by this lookup across those batches.
		if err := l.readEntityBatch(ctx, pages, fields, out, true); err != nil {
			return nil, false, err
		}
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
	}
	return out, true, nil
}
