package storage

import (
	"context"
	"errors"
	"strings"
)

func (s *TenantStore) cleanupReverseIndexOrphans(ctx context.Context, tenantID string, checkpoint *gcCheckpointRunner) error {
	prefix := s.reverseIndexPrefix(tenantID)
	if _, skip := checkpoint.pageCursor(prefix); skip && checkpoint.options.remoteCandidates {
		// This cursor can no longer delete reverse pages, even on retries.
		checkpoint.addPrefix(prefix)
		delete(checkpoint.options.listings, prefix)
		return nil
	}
	// Peel only *WriterObjectCache so 3.0 CoordinatedObjectStore reads remain
	// authoritative instead of falling through to stale/missing S3 legacy catalogs.
	catalog, _, err := s.readReverseIndexCatalog(ctx, unwrapWriterObjectCache(s.Objects), tenantID)
	if errors.Is(err, ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	referenced := map[string]struct{}{s.reverseIndexCatalogKey(tenantID): {}}
	for _, shard := range catalog.EdgeShards {
		for _, object := range shard.Objects {
			referenced[object.Key] = struct{}{}
		}
	}
	grace := checkpoint.options.MinObjectAge
	if grace == 0 {
		grace = s.GCGracePeriod
	}
	now := mutationTime(ctx)
	objects, next, skip, err := checkpoint.listPage(ctx, s.Objects, prefix)
	if err != nil || skip {
		return err
	}
	for len(objects) > 0 {
		wave, err := checkpoint.visitImmutable(objects, 32)
		if err != nil {
			return err
		}
		objects = objects[len(wave):]
		keys := make([]string, 0, len(wave))
		for _, object := range wave {
			if _, keep := referenced[object.Key]; keep {
				s.clearGCRetiredKey(object.Key)
				checkpoint.recordObject(object.Key, "kept_referenced")
				continue
			}
			version, ok := versionFromObjectKey(prefix, object.Key)
			if !ok || version >= catalog.Version || !strings.HasSuffix(object.Key, ".parquet") {
				continue
			}
			if deferred, protected, err := checkpoint.deferIndexOrphan(s, object, catalog.Version, now, grace); err != nil {
				return err
			} else if protected {
				// A subsequent pass must start a fresh grace period for
				// every live object even if we skipped its listing page.
				s.clearReferencedRetirements(referenced)
				return nil
			} else if deferred {
				continue
			}
			keys = append(keys, object.Key)
		}
		if _, err := s.deleteImmutableWave(ctx, checkpoint, keys); err != nil {
			return err
		}
	}
	return checkpoint.pauseAfterPage(next)
}
