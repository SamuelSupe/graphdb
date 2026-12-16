package storage

import "hash/maphash"

// Partition the existing lookup tables by physical object, independently of
// LRU sharding. All blocks of an object in a shard now occupy the same
// bucket. Invalidating one key need only examine that bucket. Hash collisions
// cost comparisons, never an eviction of a different object.
type immutableEntries[K comparable, V any] struct {
	buckets []map[K]*V
	seed    maphash.Seed
	count   int
}

func newImmutableEntries[K comparable, V any](n int) immutableEntries[K, V] {
	return immutableEntries[K, V]{buckets: make([]map[K]*V, n), seed: maphash.MakeSeed()}
}

func (t *immutableEntries[K, V]) slot(object string) int {
	return int(maphash.String(t.seed, object) % uint64(len(t.buckets)))
}

func (t *immutableEntries[K, V]) get(object string, key K) *V {
	return t.buckets[t.slot(object)][key]
}

func (t *immutableEntries[K, V]) add(object string, key K, v *V) {
	i := t.slot(object)
	if t.buckets[i] == nil {
		t.buckets[i] = make(map[K]*V)
	}
	t.buckets[i][key] = v
	t.count++
}

func (t *immutableEntries[K, V]) remove(object string, key K) {
	delete(t.buckets[t.slot(object)], key)
	t.count--
}

// An empty key selects all buckets for prefix invalidation.
func (t *immutableEntries[K, V]) selectBuckets(key string) []map[K]*V {
	if key == "" {
		return t.buckets
	}
	i := t.slot(key)
	return t.buckets[i : i+1]
}
