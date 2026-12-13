package storage

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
)

func (s *TenantStore) cleanupIndexOrphansLocked(ctx context.Context, tenantID string, checkpoint *gcCheckpointRunner, report *GCReport) error {
	// Prefix order must match the exclusive object-key cursor used by GC.
	if err := s.cleanupReverseIndexOrphans(ctx, tenantID, checkpoint); err != nil {
		return err
	}
	if (!s.WriteEntityRecords || !s.UseEntityRecordsForRead) && !checkpoint.options.SkipEntityRecordCleanup {
		deleted, _, err := s.cleanupEntityRecordsLocked(ctx, tenantID, checkpoint)
		report.DeletedEntityRecords += deleted
		if err != nil {
			return err
		}
	}
	prefix := s.parquetVersionRootPrefix(tenantID)
	objects, next, skip, err := checkpoint.listPage(ctx, s.Objects, prefix)
	if err != nil || skip {
		return err
	}
	catalog, catalogMeta, err := s.getIndexCatalogWithMeta(ctx, tenantID)
	if errors.Is(err, ErrNotFound) {
		report.IndexCleanupSkippedReason = "catalog_missing"
		return checkpoint.pauseAfterPage(next)
	}
	if err != nil {
		return err
	}
	// A directory-only page has no deletion candidates. Do not traverse every
	// retained adjacency root just to persist its directory continuation.
	if len(objects) == 0 {
		return checkpoint.pauseAfterPage(next)
	}
	keep := indexObjectKeys(s, tenantID, catalog)
	markAdjacency := false
	for _, spec := range catalog.EdgeShards {
		markAdjacency = markAdjacency || spec.AdjacencyRoot != nil
	}
	for _, o := range objects {
		markAdjacency = markAdjacency || isAdjacencyObjectKey(o.Key)
	}
	if markAdjacency {
		adjacency, err := s.cachedRetainedAdjacencyKeys(ctx, tenantID, catalog, catalogMeta.ETag, checkpoint.options.retainedAdjacency)
		if err != nil {
			return err
		}
		for key := range adjacency {
			keep[key] = struct{}{}
		}
	}
	grace := checkpoint.options.MinObjectAge
	if grace == 0 {
		grace = s.GCGracePeriod
	}
	now := mutationTime(ctx)
	wm := checkpoint.options.readerWatermark
	for _, object := range objects {
		if err := checkpoint.visit(object); err != nil {
			return err
		}
		if _, referenced := keep[object.Key]; referenced {
			s.clearGCRetiredKey(object.Key)
			checkpoint.recordObject(object.Key, "kept_referenced")
			continue
		}
		version, ok := s.parquetVersionFromKey(tenantID, object.Key)
		if !ok || (!strings.HasSuffix(object.Key, ".parquet") && !isAdjacencyObjectKey(object.Key)) {
			checkpoint.recordObject(object.Key, "kept_unrecognized")
			continue
		}
		if version >= catalog.Version {
			checkpoint.recordObject(object.Key, "kept_current_or_future")
			continue
		}
		// Fail closed whenever any active reader lags behind catalog.Version,
		// because incremental indexing copies forward unchanged older-version
		// shard files whose filename version is < wm.version (P0-R7-19).
		if wm.active && wm.version > 0 && wm.version < catalog.Version {
			checkpoint.recordObject(object.Key, "kept_reader_watermark")
			checkpoint.deferRecheck(object.Key)
			continue
		}
		if s.gcObjectWithinRetirementGrace(object.Key, object.LastModified, now, grace, checkpoint.options.DryRun) {
			checkpoint.deferRecheck(object.Key)
			continue
		}
		// A pinned orphan cannot be removed in this pass. Retire it before
		// decoding so active queries do not pay for repeated, unusable GC work.
		// Delete rechecks the view in case roots change during validation.
		if checkpoint.deferPinnedKey(object.Key) {
			checkpoint.checkpoint.ScannedKeys++
			checkpoint.checkpoint.LastKey = object.Key
			if checkpoint.options.view.stale() {
				// Reacquire the roots for the next key. A later GC pass can
				// reconsider this file even under repeated root publication.
				checkpoint.pause()
				return errGCPaused
			}
			continue
		}
		if isAdjacencyObjectKey(object.Key) {
			if deleted, err := checkpoint.deleteKey(ctx, s.Objects, object.Key); err != nil {
				return err
			} else if deleted {
				s.clearGCRetiredKey(object.Key)
			}
			continue
		}
		safe, err := s.listedParquetFileSafeToDelete(ctx, tenantID, object.Key, version, catalog.Version)
		if errors.Is(err, ErrNotFound) {
			s.clearGCRetiredKey(object.Key)
			continue
		}
		if err != nil {
			return err
		}
		if !safe {
			if err := ctx.Err(); err != nil {
				return err
			}
			checkpoint.recordObject(object.Key, "kept_validation")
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

// Only shared by sequential batches in one GC run. Keyed on live catalog ETag,
// reverse catalog ETag, and store change generation so S3/CoordinatedObjectStore
// (which do not fire local OnChange callbacks) never reuse stale mark sets across
// same-version rebuilds or reverse-index updates.
type gcAdjacencyCache struct {
	generation       atomic.Uint64
	markedGeneration uint64
	version          int64
	catalogETag      string
	reverseETag      string
	keys             map[string]struct{}
}

func (s *TenantStore) cachedRetainedAdjacencyKeys(ctx context.Context, tenant string, catalog IndexCatalog, catalogETag string, cache *gcAdjacencyCache) (map[string]struct{}, error) {
	if cache == nil {
		return s.retainedAdjacencyKeys(ctx, tenant, catalog)
	}
	revETag := ""
	if _, revMeta, revErr := s.getReverseIndexCatalogWithMeta(ctx, tenant); revErr == nil {
		revETag = revMeta.ETag
	}
	generation := cache.generation.Load()
	if cache.keys != nil &&
		cache.version == catalog.Version &&
		cache.markedGeneration == generation &&
		catalogETag != "" && cache.catalogETag == catalogETag &&
		cache.reverseETag == revETag {
		return cache.keys, nil
	}
	keys, err := s.retainedAdjacencyKeys(ctx, tenant, catalog)
	if err == nil && cache.generation.Load() == generation && catalogETag != "" {
		cache.keys = keys
		cache.markedGeneration = generation
		cache.version = catalog.Version
		cache.catalogETag = catalogETag
		cache.reverseETag = revETag
	}
	return keys, err
}
