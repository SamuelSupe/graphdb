package query

import (
	"cmp"
	"context"
	"slices"
	"strings"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

// A successful lookup returns the exact string sort key of every candidate,
// in input order, from the same immutable view as the filter. Missing or
// multivalued keys require the ordinary entity-based selection.
type stringSortLookup interface {
	StringSortKeys(ctx context.Context, kind, field string, ids []string, keep, maxEntries int) ([]string, bool, error)
}

// Preserve the query's candidate budget even when discarded rows never
// need to leave object storage. The ordinary result path still validates
// filters, orders ties by identity and verifies the pagination cursor.
func (b *budget) orderedMatchIDs(r Request, plan Plan, ids []string, keep int) ([]string, error) {
	if keep <= 0 || keep >= len(ids) || b.readOnlyMatchReader(r) == nil || !fieldIndexFullySatisfiesRequest(r, plan) {
		return ids, nil
	}
	if err := b.checkAdditionalCost(len(ids)); err != nil {
		return nil, err
	}
	discarded := len(ids) - keep
	kind, field := classifySortField(r.Sort[0].Field)
	switch kind {
	case sortFieldID:
		if _, ok := b.lookup.(ReadOnlyFieldIndexLookup); !ok || !slices.IsSorted(ids) {
			return ids, nil
		}
		if r.Sort[0].Desc {
			ids = ids[discarded:]
		} else {
			ids = ids[:keep]
		}
	case sortFieldPlain:
		reader, ok := b.lookup.(stringSortLookup)
		if !ok || len(ids) < 256 || len(ids)/4 < keep {
			return ids, nil
		}
		keys, ok, err := reader.StringSortKeys(b.ctx, r.Kind, field, ids, keep, b.limit-b.cost-len(ids))
		if err != nil {
			return nil, err
		}
		if !ok || len(keys) != len(ids) {
			return ids, nil
		}
		top := newTopKHeap(keep, func(a, b int) bool {
			if keys[a] == keys[b] {
				return ids[a] < ids[b]
			}
			if r.Sort[0].Desc {
				return keys[a] > keys[b]
			}
			return keys[a] < keys[b]
		})
		for i := range keys {
			if i%1024 == 0 {
				if err := b.check(); err != nil {
					return nil, err
				}
			}
			top.Add(i)
		}
		selected := make([]string, 0, keep)
		for _, i := range top.items {
			selected = append(selected, ids[i])
		}
		ids = selected
	default:
		return ids, nil
	}
	return ids, nil
}

func (b *budget) materializeOrderedMatch(g *graph.Graph, r Request, plan Plan, ids []string, keep int) ([]graph.Entity, error) {
	selected, err := b.orderedMatchIDs(r, plan, ids, keep)
	if err != nil {
		return nil, err
	}
	rows, err := materializeEntities(g, selected, r, b)
	if err != nil || len(selected) == len(ids) {
		return rows, err
	}
	if len(rows) != len(selected) {
		return nil, ErrIndexUnavailable
	}
	for i := range rows {
		if rows[i].ID != selected[i] || !requestEntityMatches(&r, &rows[i]) {
			// An inexact filter cannot bound the number of candidates
			// needed for this page. Fall back before charging any rows.
			return materializeEntities(g, ids, r, b)
		}
	}
	discarded := len(ids) - len(selected)
	if err := b.add(discarded); err != nil {
		return nil, err
	}
	b.scanned += discarded
	return rows, nil
}

func lazyEntityPageOrder(budget *budget) string {
	pager, ok := entityPageLookup(budget)
	if !ok {
		return EntityPageOrderIdentity
	}
	ordered, ok := pager.(EntityPageOrderLookup)
	if !ok || !validCursorOrder(ordered.EntityPageOrder()) {
		return EntityPageOrderIdentity
	}
	return ordered.EntityPageOrder()
}

func matchPageOrder(cursor cursorState, fallback string) string {
	if validCursorOrder(cursor.Order) {
		return cursor.Order
	}
	return fallback
}

func compareEntityPageOrder(left, right, order string) int {
	if order == EntityPageOrderShard {
		leftShard := entityPageShard(left)
		rightShard := entityPageShard(right)
		if leftShard < rightShard {
			return -1
		}
		if leftShard > rightShard {
			return 1
		}
	}
	return strings.Compare(left, right)
}

func entityPageShard(id string) byte {
	return graph.EntityStorageShardIndex(id)
}

func orderByShard[T any](items []T, order string, idOf func(T) string) []T {
	if order != EntityPageOrderShard || len(items) < 2 {
		return items
	}
	type keyed struct {
		shard byte
		id    string
		value T
	}
	wrapped := make([]keyed, len(items))
	for i, item := range items {
		id := idOf(item)
		wrapped[i] = keyed{shard: entityPageShard(id), id: id, value: item}
	}
	slices.SortFunc(wrapped, func(a, b keyed) int {
		if c := cmp.Compare(a.shard, b.shard); c != 0 {
			return c
		}
		return strings.Compare(a.id, b.id)
	})
	ordered := make([]T, len(wrapped))
	for i, item := range wrapped {
		ordered[i] = item.value
	}
	return ordered
}

func orderEntityIDs(ids []string, order string) []string {
	return orderByShard(ids, order, func(id string) string { return id })
}

func orderEntities(entities []graph.Entity, order string) []graph.Entity {
	return orderByShard(entities, order, func(entity graph.Entity) string { return entity.ID })
}

func orderResults(results []Result, order string) []Result {
	if order != EntityPageOrderShard || len(results) < 2 {
		return results
	}
	type keyedResult struct {
		hasEntity bool
		shard     byte
		key       string
		identity  string
		result    Result
	}
	items := make([]keyedResult, len(results))
	for i, res := range results {
		if res.Entity != nil {
			items[i] = keyedResult{
				hasEntity: true,
				shard:     entityPageShard(res.Entity.ID),
				key:       res.Entity.ID,
				result:    res,
			}
		} else {
			items[i] = keyedResult{
				identity: resultIdentity(res),
				result:   res,
			}
		}
	}
	slices.SortFunc(items, func(a, b keyedResult) int {
		if a.hasEntity && b.hasEntity {
			if c := cmp.Compare(a.shard, b.shard); c != 0 {
				return c
			}
			return strings.Compare(a.key, b.key)
		}
		la := a.identity
		if la == "" {
			la = resultIdentity(a.result)
		}
		lb := b.identity
		if lb == "" {
			lb = resultIdentity(b.result)
		}
		return strings.Compare(la, lb)
	})
	ordered := make([]Result, len(items))
	for i, item := range items {
		ordered[i] = item.result
	}
	return ordered
}
