package storage

import "github.com/SamuelSupe/graphdb/v3/internal/storage/backend"

type (
	StoreCapabilities  = backend.StoreCapabilities
	CapabilityProvider = backend.CapabilityProvider
	ObjectLevel        = backend.ObjectLevel
	LevelLister        = backend.LevelLister
	StrictPageLister   = backend.StrictPageLister
)

// BlockCacheProvider may be implemented by ObjectStore backends that attach an
// ImmutableBlockCache directly.
type BlockCacheProvider interface {
	BlockCache() *ImmutableBlockCache
}

// ResolveStoreCapabilities walks an ObjectStore wrapper chain and returns the
// capabilities advertised by the outermost CapabilityProvider. Backends that
// do not implement CapabilityProvider fall back to baseline ObjectStore
// semantics (conditional writes and batch delete enabled, remote-only fast
// paths disabled).
func ResolveStoreCapabilities(objects ObjectStore) StoreCapabilities {
	cur := objects
	for cur != nil {
		if provider, ok := cur.(CapabilityProvider); ok {
			return provider.StoreCapabilities()
		}
		u, ok := cur.(objectStoreUnwrapper)
		if !ok {
			break
		}
		next := u.UnwrapObjectStore()
		if next == nil || next == cur {
			break
		}
		cur = next
	}
	return StoreCapabilities{
		ConditionalWrites: true,
		BatchDelete:       true,
		RangeRead:         hasRandomAccessObjectStore(objects),
	}
}
