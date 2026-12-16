package storage

import (
	"sync"
	"sync/atomic"
)

// cacheEpoch fences fills, never the origin read or decoding. Invalidation
// waits only for a local publication that has already passed the version check.
type cacheEpoch struct {
	mu      sync.RWMutex
	version atomic.Uint64
}

type cacheFill struct {
	epoch   *cacheEpoch
	version uint64
}

func (e *cacheEpoch) observe() cacheFill {
	return cacheFill{epoch: e, version: e.version.Load()}
}

func (e *cacheEpoch) invalidate(evict func()) {
	e.mu.Lock()
	defer e.mu.Unlock()
	evict()
	e.version.Add(1)
}

// A read started before deletion, repair or restore may finish, but may
// not repopulate either tier after the invalidation has completed.
func (f cacheFill) publish(store func()) {
	if f.epoch == nil {
		return
	}
	f.epoch.mu.RLock()
	defer f.epoch.mu.RUnlock()
	if f.epoch.version.Load() == f.version {
		store()
	}
}
