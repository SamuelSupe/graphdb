package query

import (
	"slices"
	"strings"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
)

const (
	maxCachedEntitySortKeys = 4096
	maxInitialPageCap       = 1024
)

func boundedInitialCap(keep int) int {
	if keep <= 0 {
		return 0
	}
	if keep > maxInitialPageCap {
		return maxInitialPageCap
	}
	return keep
}

type entityHeapSlot struct {
	idx int
	key any
}

// boundedEntities retains the top `keep` entities using a slab pool and a
// max-heap of lightweight slots so heap sifts swap 24-byte slots instead of
// full graph.Entity structs and avoid interface boxing.
type boundedEntities struct {
	keep      int
	specs     []SortSpec
	cacheKeys bool
	pool      []graph.Entity
	slots     []entityHeapSlot
}

func newBoundedEntities(specs []SortSpec, keep int) *boundedEntities {
	if keep < 0 {
		keep = 0
	}
	initCap := boundedInitialCap(keep)
	return &boundedEntities{
		keep:      keep,
		specs:     specs,
		cacheKeys: len(specs) > 0 && keep <= maxCachedEntitySortKeys,
		pool:      make([]graph.Entity, 0, initCap),
		slots:     make([]entityHeapSlot, 0, initCap),
	}
}

func (e *boundedEntities) Add(entity *graph.Entity) {
	if e == nil || e.keep == 0 {
		return
	}
	if len(e.slots) < e.keep {
		idx := len(e.pool)
		e.pool = append(e.pool, *entity)
		var key any
		if e.cacheKeys {
			key = entityValue(&e.pool[idx], e.specs[0].Field)
		}
		e.slots = append(e.slots, entityHeapSlot{idx: idx, key: key})
		e.siftUp(len(e.slots) - 1)
		return
	}
	var firstKey any
	if e.cacheKeys {
		firstKey = entityValue(entity, e.specs[0].Field)
	}
	if e.compareIncomingWithRoot(entity, firstKey) >= 0 {
		return
	}
	root := e.slots[0]
	e.pool[root.idx] = *entity
	e.slots[0].key = firstKey
	e.siftDown(0)
}

func (e *boundedEntities) Len() int {
	if e == nil {
		return 0
	}
	return len(e.slots)
}

func (e *boundedEntities) Sorted() []graph.Entity {
	if e == nil {
		return nil
	}
	slices.SortStableFunc(e.slots, func(a, b entityHeapSlot) int {
		return e.compareSlots(a, b)
	})
	out := make([]graph.Entity, len(e.slots))
	for i, slot := range e.slots {
		out[i] = e.pool[slot.idx]
	}
	return out
}

func (e *boundedEntities) sortValue(slot entityHeapSlot, specIndex int) any {
	if specIndex == 0 && e.cacheKeys {
		return slot.key
	}
	return entityValue(&e.pool[slot.idx], e.specs[specIndex].Field)
}

func (e *boundedEntities) compareSlots(a, b entityHeapSlot) int {
	for k, spec := range e.specs {
		cmp := compareAny(e.sortValue(a, k), e.sortValue(b, k))
		if cmp != 0 {
			if spec.Desc {
				return -cmp
			}
			return cmp
		}
	}
	return strings.Compare(e.pool[a.idx].ID, e.pool[b.idx].ID)
}

func (e *boundedEntities) compareIncomingWithRoot(entity *graph.Entity, firstKey any) int {
	root := e.slots[0]
	for k, spec := range e.specs {
		var lv any
		if k == 0 && e.cacheKeys {
			lv = firstKey
		} else {
			lv = entityValue(entity, spec.Field)
		}
		cmp := compareAny(lv, e.sortValue(root, k))
		if cmp == 0 {
			continue
		}
		if spec.Desc {
			return -cmp
		}
		return cmp
	}
	return strings.Compare(entity.ID, e.pool[root.idx].ID)
}

func (e *boundedEntities) siftUp(i int) {
	for i > 0 {
		parent := (i - 1) / 2
		if e.compareSlots(e.slots[parent], e.slots[i]) >= 0 {
			break
		}
		e.slots[parent], e.slots[i] = e.slots[i], e.slots[parent]
		i = parent
	}
}

func (e *boundedEntities) siftDown(i int) {
	n := len(e.slots)
	for {
		left := 2*i + 1
		if left >= n {
			break
		}
		worst := left
		if right := left + 1; right < n && e.compareSlots(e.slots[left], e.slots[right]) < 0 {
			worst = right
		}
		if e.compareSlots(e.slots[i], e.slots[worst]) >= 0 {
			break
		}
		e.slots[i], e.slots[worst] = e.slots[worst], e.slots[i]
		i = worst
	}
}
