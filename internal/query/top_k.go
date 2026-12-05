package query

import "slices"

// topKHeap maintains the smallest `keep` elements according to `less(a, b)`
// (where `less(a, b)` means `a` comes before `b` in the final ascending order).
// Internally it is a max-heap ordered by the inverse of `less`, so index 0 is
// always the worst retained element. Using a generic heap avoids container/heap
// interface boxing on every push/pop.
type topKHeap[T any] struct {
	keep  int
	items []T
	less  func(a, b T) bool
}

func newTopKHeap[T any](keep int, less func(a, b T) bool) *topKHeap[T] {
	if keep < 0 {
		keep = 0
	}
	return &topKHeap[T]{
		keep:  keep,
		items: make([]T, 0, boundedInitialCap(keep)),
		less:  less,
	}
}

func (h *topKHeap[T]) Len() int {
	if h == nil {
		return 0
	}
	return len(h.items)
}

func (h *topKHeap[T]) Add(item T) {
	if h == nil || h.keep == 0 {
		return
	}
	if len(h.items) < h.keep {
		h.items = append(h.items, item)
		h.siftUp(len(h.items) - 1)
		return
	}
	if !h.less(item, h.items[0]) {
		return
	}
	h.items[0] = item
	h.siftDown(0)
}

func (h *topKHeap[T]) Sorted() []T {
	if h == nil {
		return nil
	}
	slices.SortStableFunc(h.items, func(a, b T) int {
		if h.less(a, b) {
			return -1
		}
		if h.less(b, a) {
			return 1
		}
		return 0
	})
	return h.items
}

func (h *topKHeap[T]) siftUp(i int) {
	for i > 0 {
		parent := (i - 1) / 2
		// Max-heap: parent must be worse than child (i.e. less(child, parent)).
		if !h.less(h.items[parent], h.items[i]) {
			break
		}
		h.items[parent], h.items[i] = h.items[i], h.items[parent]
		i = parent
	}
}

func (h *topKHeap[T]) siftDown(i int) {
	n := len(h.items)
	for {
		left := 2*i + 1
		if left >= n {
			break
		}
		worst := left
		if right := left + 1; right < n && h.less(h.items[left], h.items[right]) {
			worst = right
		}
		if !h.less(h.items[i], h.items[worst]) {
			break
		}
		h.items[i], h.items[worst] = h.items[worst], h.items[i]
		i = worst
	}
}

type orderedShardItem[T any] struct {
	shard byte
	id    string
	value T
}

func newBoundedShardItems[T any](keep int, order string) *topKHeap[orderedShardItem[T]] {
	if order == EntityPageOrderShard {
		return newTopKHeap(keep, func(a, b orderedShardItem[T]) bool {
			if a.shard != b.shard {
				return a.shard < b.shard
			}
			return a.id < b.id
		})
	}
	return newTopKHeap(keep, func(a, b orderedShardItem[T]) bool {
		return a.id < b.id
	})
}

func makeOrderedShardItem[T any](id string, value T, order string) orderedShardItem[T] {
	if order == EntityPageOrderShard {
		return orderedShardItem[T]{shard: entityPageShard(id), id: id, value: value}
	}
	return orderedShardItem[T]{id: id, value: value}
}
