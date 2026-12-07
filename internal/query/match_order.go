package query

import (
	"cmp"
	"slices"
	"strings"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
)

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
