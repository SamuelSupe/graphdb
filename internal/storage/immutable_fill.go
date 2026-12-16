package storage

import (
	"context"
	"hash/maphash"
)

// Stripes bound the memory used to fence in-flight fills, even for an
// unbounded stream of unique page names. A collision can skip a fill but
// cannot evict another key. Never hold a stripe over an object store call.
type immutableFill struct {
	cacheFill
	cache *ImmutableBlockCache
	key   string
}

func (c *ImmutableBlockCache) beginFill(key string) immutableFill {
	if c == nil || !isImmutableDataPlaneKey(key) {
		return immutableFill{}
	}
	stripe := &c.fills[maphash.String(c.objectSeed, key)%uint64(len(c.fills))]
	return immutableFill{cacheFill: stripe.observe(), cache: c, key: key}
}

func (f immutableFill) object(data []byte, etag string) {
	f.publish(func() { f.cache.PutObjectWithETag(f.key, data, etag) })
}

func (f immutableFill) afterConditionalPut(ctx context.Context, data []byte, etag string) {
	if f.epoch == nil {
		return
	}
	f.replace(data, etag, !isIndexPageWrite(ctx, f.key))
}

// Even an out-of-order PUT response must evict all cached ranges. Only
// write through when no other mutation has finished since the PUT began.
func (f immutableFill) replace(data []byte, etag string, admit bool) {
	if f.epoch == nil {
		return
	}
	f.epoch.invalidate(func() {
		f.cache.invalidateMatch(f.key, func(k string) bool { return k == f.key })
		if admit && f.version == f.epoch.version.Load() {
			f.cache.PutObjectWithETag(f.key, data, etag)
		}
	})
}
