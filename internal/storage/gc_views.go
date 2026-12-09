package storage

import (
	"errors"
	"time"
)

type gcViewKey struct{}

var errGCViewPinned = errors.New("gc file is pinned by a read view")

// GCReadViewBarrier is a process-local scheduling hint, never permission to
// delete an object. Once these old readers finish, GC still reloads all roots.
type GCReadViewBarrier struct {
	runtime *viewRuntime
	gate    *localViewGate
	epoch   uint64
}

func (b *GCReadViewBarrier) Pending() bool {
	if b == nil || b.runtime == nil || b.gate == nil {
		return false
	}
	b.runtime.mu.Lock()
	defer b.runtime.mu.Unlock()
	for active := range b.gate.active {
		if active <= b.epoch {
			return true
		}
	}
	return false
}

func (b *GCReadViewBarrier) Merge(other *GCReadViewBarrier) *GCReadViewBarrier {
	if b == nil {
		return other
	}
	if other == nil {
		return b
	}
	if b.gate != other.gate || b.runtime != other.runtime {
		return nil
	}
	if other.epoch < b.epoch {
		return other
	}
	return b
}

type gcDeletionBlock uint8

const (
	gcDeletionAllowed gcDeletionBlock = iota
	gcDeletionReadView
	gcDeletionRootChanged
)

type gcView struct {
	runtime        *viewRuntime
	gate           *localViewGate
	rootGeneration uint64
}

func (v *gcView) canDelete(key string) bool {
	blocked, _ := v.deletionBlock(key)
	return blocked == gcDeletionAllowed
}

func (v *gcView) deletionBlock(key string) (gcDeletionBlock, uint64) {
	if v == nil || v.runtime == nil || v.gate == nil {
		return gcDeletionAllowed, 0
	}
	r := v.runtime
	r.mu.Lock()
	defer r.mu.Unlock()
	g := v.gate
	if g.rootGeneration != v.rootGeneration {
		return gcDeletionRootChanged, 0
	}
	epoch, exists := g.retired[key]
	if !exists {
		epoch = g.clock
	}
	for active := range g.active {
		if active <= epoch {
			if !exists && len(g.retired) < 16384 {
				if g.retired == nil {
					g.retired = make(map[string]uint64)
				}
				g.retired[key] = epoch
			}
			return gcDeletionReadView, epoch
		}
	}
	return gcDeletionAllowed, 0
}

func (v *gcView) stale() bool {
	if v == nil || v.runtime == nil || v.gate == nil {
		return false
	}
	r := v.runtime
	r.mu.Lock()
	stale := v.gate.rootGeneration != v.rootGeneration
	r.mu.Unlock()
	return stale
}

func (s *TenantStore) gcView(tenant string) *gcView {
	r := s.ensureViewRuntime()
	r.mu.Lock()
	defer r.mu.Unlock()
	g := r.views[s.tenantObjectPrefix(tenant)]
	if g == nil {
		return nil
	}
	return &gcView{runtime: r, gate: g, rootGeneration: g.rootGeneration}
}

func (s *TenantStore) protectCatalogObjects(tenant string, catalog IndexCatalog) {
	r := s.ensureViewRuntime()
	r.mu.Lock()
	defer r.mu.Unlock()
	g := r.views[s.tenantObjectPrefix(tenant)]
	if g == nil || len(g.retired) == 0 {
		return
	}
	for _, shard := range catalog.EdgeShards {
		if shard.AdjacencyRoot == nil {
			continue
		}
		for key := range g.retired {
			if isAdjacencyObjectKey(key) {
				delete(g.retired, key)
			}
		}
		break
	}
	for _, index := range catalog.Indexes {
		for _, object := range index.Objects {
			delete(g.retired, object.Key)
		}
	}
	for _, page := range catalog.EntityPages {
		for _, object := range page.Objects {
			delete(g.retired, object.Key)
		}
	}
	for _, shard := range catalog.EdgeShards {
		for _, object := range shard.Objects {
			delete(g.retired, object.Key)
		}
	}
}

// gcObjectWithinGracePeriod defers deletion of newly written/retired objects
// on shared object storage so stateless remote readers that opened an immutable
// page or snapshot right before a root flip never encounter transient 404s.
func gcObjectWithinGracePeriod(lastModified time.Time, now time.Time, grace time.Duration) bool {
	if grace <= 0 || lastModified.IsZero() {
		return false
	}
	if lastModified.After(now) {
		return true
	}
	return now.Sub(lastModified) < grace
}
