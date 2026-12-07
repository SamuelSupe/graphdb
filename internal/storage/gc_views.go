package storage

import (
	"context"
	"errors"
	"strings"
)

type gcViewKey struct{}

var errGCViewPinned = errors.New("gc file is pinned by a read view")

// GCReadViewBarrier is a process-local scheduling hint, never permission to
// delete a file. Once these old readers finish, GC must still reload all roots.
// It retains one epoch per tenant rather than a list of millions of file keys.
type GCReadViewBarrier struct {
	files *FileStore
	gate  *localViewGate
	epoch uint64
}

func (b *GCReadViewBarrier) Pending() bool {
	if b == nil {
		return false
	}
	b.files.runtime.mu.Lock()
	defer b.files.runtime.mu.Unlock()
	for active := range b.gate.active {
		if active <= b.epoch {
			return true
		}
	}
	return false
}

// Merge waits only for the earliest blocked retirement epoch. Later readers
// must not continually extend a completed pass's retry barrier.
func (b *GCReadViewBarrier) Merge(other *GCReadViewBarrier) *GCReadViewBarrier {
	if b == nil {
		return other
	}
	if other == nil {
		return b
	}
	if b.gate != other.gate || b.files != other.files {
		// Tenant replacement changed the view domain; force revalidation.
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
	files          *FileStore
	gate           *localViewGate
	rootGeneration uint64
}

// Retire only files already proven unreachable by the current roots. A view
// admitted before that proof may still open an old file later. New views cannot
// discover an orphan through a current manifest/catalog. Queued index work pins
// its inputs before creating or publishing files, just like foreground reads.
// Root publication during a batch invalidates the proof, including same-version
// catalog rebuilds. File replacement also removes the old retirement marker.
func (v *gcView) canDelete(key string) bool {
	blocked, _ := v.deletionBlock(key)
	return blocked == gcDeletionAllowed
}

func (v *gcView) deletionBlock(key string) (gcDeletionBlock, uint64) {
	if v == nil {
		return gcDeletionAllowed, 0
	}
	r := v.files.runtime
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
	// Keep the retirement epoch through preflight and deletion checks. The
	// actual file mutation clears it; clearing it here would make a newer
	// reader pin this orphan again before Delete reaches the filesystem.
	return gcDeletionAllowed, 0
}

func (v *gcView) stale() bool {
	if v == nil {
		return false
	}
	r := v.files.runtime
	r.mu.Lock()
	stale := v.gate.rootGeneration != v.rootGeneration
	r.mu.Unlock()
	return stale
}

func (s *TenantStore) gcView(tenant string) *gcView {
	files := s.localFileStore()
	if files == nil {
		return nil
	}
	r := files.runtime
	r.mu.Lock()
	defer r.mu.Unlock()
	g := r.views[s.tenantObjectPrefix(tenant)]
	if g == nil {
		return nil
	}
	return &gcView{files: files, gate: g, rootGeneration: g.rootGeneration}
}

func (s *TenantStore) protectCatalogObjects(tenant string, catalog IndexCatalog) {
	files := s.localFileStore()
	if files == nil {
		return
	}
	r := files.runtime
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
		// COW children can become reachable again without rewriting their
		// files. Clear their old retirement proofs without walking the tree
		// on every commit. This bounded retirement table is conservative; GC
		// still recursively marks current and retained roots before deletion.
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

func gcRootFile(key, tenantRelative string) (root, historical bool) {
	if tenantRelative == "manifest.parquet" || tenantRelative == "metadata.parquet" {
		return true, false
	}
	if strings.HasPrefix(tenantRelative, "indexes/parquet/versions/") {
		return isVersionedIndexCatalogKey(key) || strings.HasSuffix(tenantRelative, "/catalog.json"), true
	}
	root = strings.HasSuffix(tenantRelative, "/catalog.parquet") || strings.HasSuffix(tenantRelative, "/catalog.json")
	return root, root && strings.HasPrefix(tenantRelative, "snapshots/sharded/")
}

func (r *fileRuntime) invalidateViewFile(key string, removed bool) {
	for end := strings.LastIndexByte(key, '/'); end >= 0; end = strings.LastIndexByte(key[:end], '/') {
		view := r.views[key[:end+1]]
		if view == nil {
			continue
		}
		delete(view.retired, key)
		// Removing historical catalogs cannot introduce a reference. Keep
		// publication invalidation, including version aliases and failed writes.
		if root, historical := gcRootFile(key, key[end+1:]); root && !(historical && removed) {
			view.rootGeneration++
		}
	}
}

func (s *TenantStore) lockGCReadViews(ctx context.Context, tenantID string) (func(), error) {
	// GC is a lifecycle reader, but not a consumer of retired graph versions.
	return s.lockReadViews(ctx, tenantID, false)
}
