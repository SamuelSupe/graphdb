package storage

import (
	"context"
	"errors"
	"hash/maphash"
	"strings"
	"sync/atomic"
)

// The reader keeps only an identity, not the manifest body or a freshness
// deadline. Each version probe still has to reach the object store. Collisions
// and late fills can cost a full GET but cannot validate a version locally.
type manifestVersionHint struct {
	key, etag          string
	version            int64
	commitID, dataHash string
}

type manifestVersionHints struct {
	seed  maphash.Seed
	slots [256]atomic.Pointer[manifestVersionHint]
}

type manifestConditionKey struct{}

func (s *TenantStore) readerHeadReplaced(tenant string, hint *manifestVersionHint, head Manifest) bool {
	differs := func(v int64, id, hash string) bool {
		return v > head.Version || v == head.Version && ((id != "" && head.HeadCommitID != "" && id != head.HeadCommitID) ||
			(hash != "" && head.DataHash != "" && hash != head.DataHash))
	}
	if hint != nil && differs(hint.version, hint.commitID, hint.dataHash) {
		return true
	}
	// A reader can load a graph without first populating a version slot.
	for _, cache := range s.readerCaches() {
		cache.mu.RLock()
		entry, ok := cache.entries[tenant]
		cache.mu.RUnlock()
		if ok && differs(entry.manifest.Version, entry.manifest.HeadCommitID, entry.manifest.DataHash) {
			return true
		}
	}
	return false
}

var errManifestNotModified = errors.New("manifest version confirmed by object store")

func manifestCondition(ctx context.Context, key string) string {
	if ctx != nil {
		if hint, _ := ctx.Value(manifestConditionKey{}).(*manifestVersionHint); hint != nil && hint.key == key {
			return hint.etag
		}
	}
	return ""
}

// A successful conditional GET yields only an identity. Only a full head
// carries the immutable object references needed to reconstruct a graph.
type manifestObservation struct {
	Manifest
	meta       ObjectMeta
	generation uint64
}

func (p *manifestObservation) validFor(s *TenantStore, tenantID string, generation uint64) bool {
	return p != nil && p.Version > 0 && p.generation == generation && p.meta.Exists &&
		p.meta.ETag != "" && p.meta.Key == s.manifestKey(tenantID)
}

func (p *manifestObservation) complete() bool {
	return len(p.CommitSegments) > 0 || len(p.CommitKeys) > 0 || p.SnapshotCatalogKey != "" || p.SnapshotKey != ""
}

func (s *TenantStore) readerVersionProbe(ctx context.Context, tenantID string) (manifestObservation, error) {
	key := s.manifestKey(tenantID)
	cache := s.manifestVersions
	slot := &cache.slots[maphash.String(cache.seed, key)%uint64(len(cache.slots))]
	initial := slot.Load()
	hint := initial
	if hint != nil && hint.key != key {
		hint = nil
	}
	generation := s.readGeneration(tenantID)
	manifest, meta, err := s.readManifestWithHint(ctx, tenantID, false, hint)
	if err != nil {
		return manifestObservation{}, err
	}
	// An older response can finish after a concurrent read has observed
	// a new commit. Recheck the apparent rollback once before evicting a
	// newer graph. A real restore must still invalidate the prior lineage.
	if current := slot.Load(); current != initial && current != nil && current.key == key &&
		current.etag != meta.ETag && current.version >= manifest.Version {
		initial, hint = current, current
		generation = s.readGeneration(tenantID)
		manifest, meta, err = s.readManifestWithHint(ctx, tenantID, false, hint)
		if err != nil {
			return manifestObservation{}, err
		}
	}
	observed := manifestObservation{Manifest: manifest, meta: meta, generation: generation}
	// A restore may reuse a version number. A 304 verifies the remembered
	// head, but not a graph populated independently of the version probe.
	if s.readerHeadReplaced(tenantID, hint, manifest) {
		s.InvalidateTenantCaches(tenantID)
	}
	if hint != nil && hint.etag == meta.ETag && hint.version == manifest.Version {
		return observed, nil
	}
	// Send only a single opaque tag. Never let an object supply a wildcard
	// or a list of validators for subsequent requests.
	if meta.Exists && meta.ETag != "" && len(meta.ETag) <= 256 && !strings.ContainsAny(meta.ETag, "\"*,\\ \r\n\t") {
		v := &manifestVersionHint{key: key, etag: meta.ETag, version: manifest.Version}
		if len(manifest.HeadCommitID) <= 256 && len(manifest.DataHash) <= 128 {
			v.commitID, v.dataHash = strings.Clone(manifest.HeadCommitID), strings.Clone(manifest.DataHash)
		}
		if hint == nil {
			// Without the previous validator, the same version may belong
			// to a different restore. Drop only this reader's unproven
			// pointers. Detaching an in-flight load prevents a late fill.
			s.lockMu.Lock()
			current := slot.Load()
			if current == nil || current.key != key || current.etag != v.etag {
				delete(s.indexCatalogCache, tenantID)
				delete(s.indexCatalogLoads, tenantID)
				s.invalidateReverseIndexCatalogLocked(tenantID)
			}
			slot.CompareAndSwap(initial, v)
			s.lockMu.Unlock()
		} else {
			slot.CompareAndSwap(initial, v)
		}
	}
	return observed, nil
}
