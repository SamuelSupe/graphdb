package graph

import (
	"container/heap"
	"maps"
	"sort"
)

type fieldIndexOrderKey struct {
	kind  string
	field string
	value string
}

// Avoid retaining a cache entry for point-lookup buckets that are cheaper to
// sort than to keep for the lifetime of the graph snapshot.
const minCachedFieldIndexOrder = 32

func (g *Graph) MatchEntityIDs(kind string) []string {
	ids := g.sortedEntityIDs(kind)
	return append([]string(nil), ids...)
}

// VisitEntitiesByID visits the selected kind in stable ID order. The callback
// must treat the entity as read-only and must not retain it after returning.
func (g *Graph) VisitEntitiesByID(kind string, afterID string, visit func(Entity) (bool, error)) error {
	if visit == nil {
		return nil
	}
	ids := g.sortedEntityIDs(kind)
	start := 0
	if afterID != "" {
		start = sort.SearchStrings(ids, afterID)
		for start < len(ids) && ids[start] <= afterID {
			start++
		}
	}
	for _, id := range ids[start:] {
		entity, ok := g.Entities.Get(id)
		if !ok {
			continue
		}
		keepGoing, err := visit(entity)
		if err != nil || !keepGoing {
			return err
		}
	}
	return nil
}

func (g *Graph) sortedEntityIDs(kind string) []string {
	g.entityOrderMu.Lock()
	if ids, ok := g.entityOrder[kind]; ok {
		g.entityOrderMu.Unlock()
		return ids
	}
	g.entityOrderMu.Unlock()
	ids := make([]string, 0, g.KindCount(kind))
	if kind == "" {
		for id := range g.Entities.Keys() {
			ids = append(ids, id)
		}
	} else if g.kindEntityIDs.Len() == 0 && g.Entities.Len() > 0 {
		// Raw, deliberately unindexed graphs remain a supported scan fallback.
		for id, entity := range g.Entities.All() {
			if entity.Kind == kind {
				ids = append(ids, id)
			}
		}
	} else {
		for id := range g.kindEntityIDs.At(kind).Keys() {
			ids = append(ids, id)
		}
	}
	sort.Strings(ids)
	g.entityOrderMu.Lock()
	defer g.entityOrderMu.Unlock()
	if existing, ok := g.entityOrder[kind]; ok {
		return existing
	}
	entryBytes := stringSliceBytes(ids)
	if entryBytes > maxReadOrderCacheBytes {
		return ids
	}
	if g.entityOrder == nil || g.entityOrderBytes+entryBytes > maxReadOrderCacheBytes {
		g.entityOrder = map[string][]string{}
		g.entityOrderBytes = 0
		g.entityOrderShared = false
	} else if g.entityOrderShared {
		g.entityOrder = maps.Clone(g.entityOrder)
		g.entityOrderShared = false
	}
	g.entityOrder[kind] = ids
	g.entityOrderBytes += entryBytes
	return ids
}

const maxReadOrderCacheBytes = 32 << 20

func stringSliceBytes(items []string) int64 {
	total := int64(len(items)) * 16
	for _, s := range items {
		total += int64(len(s))
	}
	return total
}

func fieldValueOrderSize(order fieldValueOrder) int64 {
	total := int64(len(order.text)+len(order.numeric)+len(order.nonNumeric)) * 40
	for _, v := range order.text {
		total += int64(len(v.key) + len(v.text))
	}
	return total
}

func (g *Graph) invalidateEntityOrder() {
	g.entityOrderMu.Lock()
	g.entityOrder = nil
	g.entityOrderBytes = 0
	g.entityOrderShared = false
	g.entityOrderMu.Unlock()
}

func (g *Graph) invalidateFieldIndexOrder() {
	g.fieldIndexOrderMu.Lock()
	g.fieldIndexOrder = nil
	g.fieldIndexOrderBytes = 0
	g.fieldIndexOrderShared = false
	g.fieldValueOrder = nil
	g.fieldValueOrderBytes = 0
	g.fieldValueOrderShared = false
	g.fieldIndexOrderMu.Unlock()
}

func (g *Graph) inheritReadOrder(source *Graph) {
	source.neighborOrderMu.Lock()
	var neighborOrder map[string][]neighborRef
	var neighborOrderBytes int64
	neighborShared := false
	if len(source.neighborOrder) > 0 {
		source.neighborOrderShared = true
		neighborOrder = source.neighborOrder
		neighborOrderBytes = source.neighborOrderBytes
		neighborShared = true
	}
	source.neighborOrderMu.Unlock()

	source.entityOrderMu.Lock()
	var entityOrder map[string][]string
	var entityOrderBytes int64
	entityShared := false
	if len(source.entityOrder) > 0 {
		source.entityOrderShared = true
		entityOrder = source.entityOrder
		entityOrderBytes = source.entityOrderBytes
		entityShared = true
	}
	source.entityOrderMu.Unlock()

	source.fieldIndexOrderMu.Lock()
	var fieldOrder map[fieldIndexOrderKey][]string
	var fieldOrderBytes int64
	fieldShared := false
	if len(source.fieldIndexOrder) > 0 {
		source.fieldIndexOrderShared = true
		fieldOrder = source.fieldIndexOrder
		fieldOrderBytes = source.fieldIndexOrderBytes
		fieldShared = true
	}
	var valueOrder map[fieldValueOrderKey]fieldValueOrder
	var valueOrderBytes int64
	valueShared := false
	if len(source.fieldValueOrder) > 0 {
		source.fieldValueOrderShared = true
		valueOrder = source.fieldValueOrder
		valueOrderBytes = source.fieldValueOrderBytes
		valueShared = true
	}
	source.fieldIndexOrderMu.Unlock()

	// Cached maps and slices are shared copy-on-write and cloned lazily on first write.
	g.entityOrderMu.Lock()
	g.entityOrder = entityOrder
	g.entityOrderBytes = entityOrderBytes
	g.entityOrderShared = entityShared
	g.entityOrderMu.Unlock()
	g.fieldIndexOrderMu.Lock()
	g.fieldIndexOrder = fieldOrder
	g.fieldIndexOrderBytes = fieldOrderBytes
	g.fieldIndexOrderShared = fieldShared
	g.fieldValueOrder = valueOrder
	g.fieldValueOrderBytes = valueOrderBytes
	g.fieldValueOrderShared = valueShared
	g.fieldIndexOrderMu.Unlock()
	g.neighborOrderMu.Lock()
	g.neighborOrder = neighborOrder
	g.neighborOrderBytes = neighborOrderBytes
	g.neighborOrderShared = neighborShared
	g.neighborOrderMu.Unlock()
}

// HasEntityOrder reports whether visiting a kind can reuse its sorted IDs.
func (g *Graph) HasEntityOrder(kind string) bool {
	g.entityOrderMu.Lock()
	_, ok := g.entityOrder[kind]
	g.entityOrderMu.Unlock()
	return ok
}

func (g *Graph) invalidateFieldKeyOrder(kind, field string) {
	g.fieldIndexOrderMu.Lock()
	if len(g.fieldValueOrder) > 0 {
		key := fieldValueOrderKey{kind: kind, field: field}
		if existing, ok := g.fieldValueOrder[key]; ok {
			if g.fieldValueOrderShared {
				g.fieldValueOrder = maps.Clone(g.fieldValueOrder)
				g.fieldValueOrderShared = false
			}
			g.fieldValueOrderBytes = max(0, g.fieldValueOrderBytes-fieldValueOrderSize(existing))
			delete(g.fieldValueOrder, key)
		}
	}
	g.fieldIndexOrderMu.Unlock()
}

func (g *Graph) invalidateEntityKindOrder(kind string) {
	g.entityOrderMu.Lock()
	if len(g.entityOrder) > 0 {
		for _, k := range [2]string{"", kind} {
			if existing, ok := g.entityOrder[k]; ok {
				if g.entityOrderShared {
					g.entityOrder = maps.Clone(g.entityOrder)
					g.entityOrderShared = false
				}
				g.entityOrderBytes = max(0, g.entityOrderBytes-stringSliceBytes(existing))
				delete(g.entityOrder, k)
			}
		}
	}
	g.entityOrderMu.Unlock()
}

func (g *Graph) invalidateFieldValueOrder(kind, field, value string) {
	g.fieldIndexOrderMu.Lock()
	if len(g.fieldIndexOrder) > 0 {
		key := fieldIndexOrderKey{kind: kind, field: field, value: value}
		if existing, ok := g.fieldIndexOrder[key]; ok {
			if g.fieldIndexOrderShared {
				g.fieldIndexOrder = maps.Clone(g.fieldIndexOrder)
				g.fieldIndexOrderShared = false
			}
			g.fieldIndexOrderBytes = max(0, g.fieldIndexOrderBytes-stringSliceBytes(existing))
			delete(g.fieldIndexOrder, key)
		}
	}
	g.fieldIndexOrderMu.Unlock()
}

func (g *Graph) sortedFieldIndexIDs(kind, field, value string) []string {
	valueIDs := g.fieldIndex[kind][field].At(value)
	if valueIDs.Len() < minCachedFieldIndexOrder {
		return sortedFieldIDs(valueIDs)
	}

	cacheKey := fieldIndexOrderKey{kind: kind, field: field, value: value}
	g.fieldIndexOrderMu.Lock()
	if ids, ok := g.fieldIndexOrder[cacheKey]; ok {
		g.fieldIndexOrderMu.Unlock()
		return ids
	}
	g.fieldIndexOrderMu.Unlock()
	ids := sortedFieldIDs(valueIDs)
	g.fieldIndexOrderMu.Lock()
	defer g.fieldIndexOrderMu.Unlock()
	if existing, ok := g.fieldIndexOrder[cacheKey]; ok {
		return existing
	}
	entryBytes := stringSliceBytes(ids)
	if entryBytes > maxReadOrderCacheBytes {
		return ids
	}
	if g.fieldIndexOrder == nil || len(g.fieldIndexOrder) >= 1024 || g.fieldIndexOrderBytes+entryBytes > maxReadOrderCacheBytes {
		g.fieldIndexOrder = map[fieldIndexOrderKey][]string{}
		g.fieldIndexOrderBytes = 0
		g.fieldIndexOrderShared = false
	} else if g.fieldIndexOrderShared {
		g.fieldIndexOrder = maps.Clone(g.fieldIndexOrder)
		g.fieldIndexOrderShared = false
	}
	g.fieldIndexOrder[cacheKey] = ids
	g.fieldIndexOrderBytes += entryBytes
	return ids
}

func sortedFieldIDs(values *ShardedMap[struct{}]) []string {
	ids := make([]string, 0, values.Len())
	for id := range values.Keys() {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}

func (g *Graph) MatchFieldIndexIDs(kind string, field string, values []any) []string {
	keys := distinctScalarKeys(values)
	if len(keys) == 0 {
		return nil
	}
	if len(keys) == 1 {
		return append([]string(nil), g.sortedFieldIndexIDs(kind, field, keys[0])...)
	}
	count := 0
	for _, key := range keys {
		count += g.fieldIndex[kind][field].At(key).Len()
	}
	ids := make([]string, 0, count)
	for _, key := range keys {
		ids = append(ids, g.sortedFieldIndexIDs(kind, field, key)...)
	}
	sort.Strings(ids)
	return ids
}

// VisitFieldIndexIDs visits matching IDs in the same stable order returned by
// MatchFieldIndexIDs without allocating a result-sized slice for each query.
func (g *Graph) VisitFieldIndexIDs(kind string, field string, values []any, visit func(string) error) (int, error) {
	if visit == nil {
		return 0, nil
	}
	keys := distinctScalarKeys(values)
	buckets := make([][]string, 0, len(keys))
	for _, key := range keys {
		if ids := g.sortedFieldIndexIDs(kind, field, key); len(ids) > 0 {
			buckets = append(buckets, ids)
		}
	}
	visited := 0
	err := VisitSortedIDs(buckets, "", func(id string) (bool, error) {
		visited++
		if err := visit(id); err != nil {
			return false, err
		}
		return true, nil
	})
	return visited, err
}

type fieldIndexIDCursor struct {
	ids    []string
	offset int
}

type fieldIndexIDHeap []fieldIndexIDCursor

// VisitSortedIDs merges immutable sorted postings, seeking each list to startID
// (inclusive) and releasing no result-sized copies. Duplicate IDs are visited once.
func VisitSortedIDs(buckets [][]string, startID string, visit func(string) (bool, error)) error {
	if visit == nil || len(buckets) == 0 {
		return nil
	}
	if len(buckets) == 1 {
		ids := buckets[0]
		offset := 0
		if startID != "" {
			offset = sort.SearchStrings(ids, startID)
		}
		last := ""
		for _, id := range ids[offset:] {
			if id == last {
				continue
			}
			last = id
			more, err := visit(id)
			if err != nil || !more {
				return err
			}
		}
		return nil
	}
	if len(buckets) == 2 {
		leftIDs, rightIDs := buckets[0], buckets[1]
		left, right := 0, 0
		if startID != "" {
			left = sort.SearchStrings(leftIDs, startID)
			right = sort.SearchStrings(rightIDs, startID)
		}
		last := ""
		for left < len(leftIDs) || right < len(rightIDs) {
			var id string
			if right >= len(rightIDs) || (left < len(leftIDs) && leftIDs[left] <= rightIDs[right]) {
				id = leftIDs[left]
				left++
			} else {
				id = rightIDs[right]
				right++
			}
			if id == last {
				continue
			}
			last = id
			more, err := visit(id)
			if err != nil || !more {
				return err
			}
		}
		return nil
	}
	queue := make(fieldIndexIDHeap, 0, len(buckets))
	for _, ids := range buckets {
		offset := 0
		if startID != "" {
			offset = sort.SearchStrings(ids, startID)
		}
		if offset < len(ids) {
			queue = append(queue, fieldIndexIDCursor{ids: ids, offset: offset})
		}
	}
	if len(queue) == 0 {
		return nil
	}
	if len(queue) == 1 {
		last := ""
		for _, id := range queue[0].ids[queue[0].offset:] {
			if id == last {
				continue
			}
			last = id
			more, err := visit(id)
			if err != nil || !more {
				return err
			}
		}
		return nil
	}
	heap.Init(&queue)
	last := ""
	for len(queue) > 0 {
		id := queue[0].ids[queue[0].offset]
		queue[0].offset++
		if queue[0].offset < len(queue[0].ids) {
			heap.Fix(&queue, 0)
		} else {
			heap.Pop(&queue)
		}
		if id == last {
			continue
		}
		last = id
		more, err := visit(id)
		if err != nil || !more {
			return err
		}
	}
	return nil
}

// VisitMatchingFieldIDs lends matching IDs in identity order from startID,
// including that ID so callers can validate cursor membership.
func (g *Graph) VisitMatchingFieldIDs(kind, field string, values []any, startID string, visit func(string) (bool, error)) error {
	var buckets [][]string
	for _, key := range distinctScalarKeys(values) {
		buckets = append(buckets, g.sortedFieldIndexIDs(kind, field, key))
	}
	return VisitSortedIDs(buckets, startID, visit)
}

func (values fieldIndexIDHeap) Len() int { return len(values) }

func (values fieldIndexIDHeap) Less(left, right int) bool {
	return values[left].ids[values[left].offset] < values[right].ids[values[right].offset]
}

func (values fieldIndexIDHeap) Swap(left, right int) {
	values[left], values[right] = values[right], values[left]
}

func (values *fieldIndexIDHeap) Push(value any) {
	*values = append(*values, value.(fieldIndexIDCursor))
}

func (values *fieldIndexIDHeap) Pop() any {
	items := *values
	last := len(items) - 1
	value := items[last]
	items[last] = fieldIndexIDCursor{}
	*values = items[:last]
	return value
}

func (g *Graph) ScanFieldIndexIDs(
	kind string,
	field string,
	match func(string) (bool, error),
) ([]string, error) {
	if match == nil {
		return nil, nil
	}
	ids := make([]string, 0)
	for value, valueIDs := range g.fieldIndex[kind][field].All() {
		matched, err := match(value)
		if err != nil {
			return nil, err
		}
		if !matched {
			continue
		}
		for id := range valueIDs.Keys() {
			ids = append(ids, id)
		}
	}
	sort.Strings(ids)
	return ids, nil
}
