package query

import (
	"slices"
	"strings"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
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

type sortFieldKind uint8

const (
	sortFieldGeneral sortFieldKind = iota
	sortFieldID
	sortFieldPlain
)

type entityHeapSlot struct {
	idx    int
	key    any
	strKey string
	isStr  bool
}

// boundedEntities retains the top `keep` entities using a slab pool and a
// max-heap of lightweight slots so heap sifts swap lightweight slots instead of
// full graph.Entity structs and avoid interface boxing on common string fields.
type boundedEntities struct {
	keep           int
	specs          []SortSpec
	cacheKeys      bool
	firstKind      sortFieldKind
	firstFieldName string
	firstDesc      bool
	pool           []graph.Entity
	slots          []entityHeapSlot
}

func classifySortField(field string) (sortFieldKind, string) {
	switch field {
	case "", "id":
		return sortFieldID, ""
	case "kind", "source", "external_id", "confidence", "source_priority", "created_at", "updated_at", "labels":
		return sortFieldGeneral, ""
	}
	if strings.HasPrefix(field, "identity.") {
		return sortFieldGeneral, ""
	}
	if strings.HasPrefix(field, "fields.") {
		name := strings.TrimPrefix(field, "fields.")
		if name == "" {
			return sortFieldGeneral, ""
		}
		return sortFieldPlain, name
	}
	return sortFieldPlain, field
}

func newBoundedEntities(specs []SortSpec, keep int) *boundedEntities {
	return newBoundedSelection(specs, keep, make([]graph.Entity, 0, boundedInitialCap(keep)))
}

func newBoundedSelection(specs []SortSpec, keep int, rows []graph.Entity) *boundedEntities {
	if keep < 0 {
		keep = 0
	}
	initCap := boundedInitialCap(keep)
	b := &boundedEntities{
		keep:      keep,
		specs:     specs,
		cacheKeys: len(specs) > 0 && keep <= maxCachedEntitySortKeys,
		pool:      rows,
		slots:     make([]entityHeapSlot, 0, initCap),
	}
	if len(specs) > 0 {
		b.firstKind, b.firstFieldName = classifySortField(specs[0].Field)
		b.firstDesc = specs[0].Desc
	}
	return b
}

func (e *boundedEntities) extractFirstKey(entity *graph.Entity) (any, string, bool) {
	switch e.firstKind {
	case sortFieldID:
		return nil, entity.ID, true
	case sortFieldPlain:
		v := entity.Fields[e.firstFieldName]
		if s, ok := v.(string); ok {
			return nil, s, true
		}
		return v, "", false
	default:
		v := entityValue(entity, e.specs[0].Field)
		if s, ok := v.(string); ok {
			return nil, s, true
		}
		return v, "", false
	}
}

func (e *boundedEntities) Add(entity *graph.Entity) {
	e.add(entity, -1)
}

func (e *boundedEntities) addAt(idx int) { e.add(&e.pool[idx], idx) }

// Rows from a scan have to be copied. A batch already holds every candidate
// until selection finishes, so use its row number without rewriting the source.
func (e *boundedEntities) add(entity *graph.Entity, idx int) {
	if e == nil || e.keep == 0 {
		return
	}
	if len(e.slots) < e.keep {
		if idx < 0 {
			idx = len(e.pool)
			e.pool = append(e.pool, *entity)
		}
		var slot entityHeapSlot
		slot.idx = idx
		if e.cacheKeys {
			slot.key, slot.strKey, slot.isStr = e.extractFirstKey(&e.pool[idx])
		}
		e.slots = append(e.slots, slot)
		e.siftUp(len(e.slots) - 1)
		return
	}
	var firstKey any
	var firstStr string
	var firstIsStr bool
	if e.cacheKeys {
		firstKey, firstStr, firstIsStr = e.extractFirstKey(entity)
	}
	if e.compareIncomingWithRoot(entity, firstKey, firstStr, firstIsStr) >= 0 {
		return
	}
	if idx < 0 {
		e.pool[e.slots[0].idx] = *entity
	} else {
		e.slots[0].idx = idx
	}
	e.slots[0].key = firstKey
	e.slots[0].strKey = firstStr
	e.slots[0].isStr = firstIsStr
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
	slots := e.sortedSlots()
	out := make([]graph.Entity, len(slots))
	for i, slot := range slots {
		out[i] = e.pool[slot.idx]
	}
	return out
}

func (e *boundedEntities) sortedSlots() []entityHeapSlot {
	slices.SortStableFunc(e.slots, e.compareSlots)
	return e.slots
}

func (e *boundedEntities) sortValue(slot entityHeapSlot, specIndex int) any {
	if specIndex == 0 && e.cacheKeys {
		if slot.isStr {
			return slot.strKey
		}
		return slot.key
	}
	return entityValue(&e.pool[slot.idx], e.specs[specIndex].Field)
}

func (e *boundedEntities) compareSlots(a, b entityHeapSlot) int {
	start := 0
	if e.cacheKeys && len(e.specs) > 0 {
		if a.isStr && b.isStr {
			if cmp := strings.Compare(a.strKey, b.strKey); cmp != 0 {
				if e.firstDesc {
					return -cmp
				}
				return cmp
			}
			start = 1
		}
	}
	for k := start; k < len(e.specs); k++ {
		spec := e.specs[k]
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

func (e *boundedEntities) compareIncomingWithRoot(entity *graph.Entity, firstKey any, firstStr string, firstIsStr bool) int {
	root := e.slots[0]
	start := 0
	if e.cacheKeys && len(e.specs) > 0 {
		if firstIsStr && root.isStr {
			if cmp := strings.Compare(firstStr, root.strKey); cmp != 0 {
				if e.firstDesc {
					return -cmp
				}
				return cmp
			}
			start = 1
		}
	}
	for k := start; k < len(e.specs); k++ {
		spec := e.specs[k]
		var lv any
		if k == 0 && e.cacheKeys {
			if firstIsStr {
				lv = firstStr
			} else {
				lv = firstKey
			}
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
