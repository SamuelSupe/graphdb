package storage

import (
	"context"
	"errors"
	"strings"
)

func (s *TenantStore) cleanupReverseIndexOrphans(ctx context.Context, tenantID string, checkpoint *gcCheckpointRunner) error {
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
	prefix := s.reverseIndexPrefix(tenantID)
	objects, next, skip, err := checkpoint.listPage(ctx, s.Objects, prefix)
	if err != nil || skip {
		return err
	}
	wm := checkpoint.options.readerWatermark
	for _, object := range objects {
		if err := checkpoint.visit(object); err != nil {
			return err
		}
		if _, keep := referenced[object.Key]; keep {
			s.clearGCRetiredKey(object.Key)
			checkpoint.recordObject(object.Key, "kept_referenced")
			continue
		}
		version, ok := versionFromObjectKey(prefix, object.Key)
		if !ok || version >= catalog.Version || !strings.HasSuffix(object.Key, ".parquet") {
			continue
		}
		if wm.active && wm.version > 0 && wm.version < catalog.Version {
			checkpoint.recordObject(object.Key, "kept_reader_watermark")
			checkpoint.deferRecheck(object.Key)
			continue
		}
		if s.gcObjectWithinRetirementGrace(object.Key, object.LastModified, now, grace, checkpoint.options.DryRun) {
			checkpoint.deferRecheck(object.Key)
			continue
		}
		if !checkpoint.options.view.canDelete(object.Key) {
			checkpoint.checkpoint.ScannedKeys++
			checkpoint.checkpoint.LastKey = object.Key
			checkpoint.checkpoint.DeferredFiles++
			if checkpoint.options.view.stale() {
				checkpoint.pause()
				return errGCPaused
			}
			continue
		}
		if deleted, err := checkpoint.deleteKey(ctx, s.Objects, object.Key); err != nil {
			return err
		} else if deleted {
			s.clearGCRetiredKey(object.Key)
		}
	}
	return checkpoint.pauseAfterPage(next)
}
