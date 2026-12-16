package storage

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"time"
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
	type check struct {
		object  ObjectInfo
		version int64
		safe    bool
		err     error
	}
	for len(objects) > 0 {
		wave, err := checkpoint.visitImmutable(objects, 6)
		if err != nil {
			return err
		}
		objects = objects[len(wave):]
		checks := make([]check, 0, len(wave))
		for _, object := range wave {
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
			if deferred, protected, err := checkpoint.deferIndexOrphan(s, object, catalog.Version, now, grace); err != nil {
				return err
			} else if protected {
				// A subsequent pass must start a fresh grace period for
				// every live object even if we skipped its listing page.
				s.clearReferencedRetirements(keep)
				return nil
			} else if deferred {
				continue
			}
			checks = append(checks, check{object: object, version: version})
		}
		validate := func(readCtx context.Context, i int) error {
			c := &checks[i]
			if isAdjacencyObjectKey(c.object.Key) {
				c.safe = true
				return nil
			}
			if checkpoint.options.remoteCandidates {
				readCtx = withObjectSizeHint(readCtx, c.object.Key, c.object.Size)
			}
			c.safe, _, c.err = s.inspectListedParquetFile(readCtx, tenantID, c.object.Key, c.version, catalog.Version)
			if errors.Is(c.err, ErrNotFound) {
				return nil
			}
			return c.err
		}
		if err := runGCChecks(ctx, len(checks), validate); err != nil {
			return err
		}
		keys := make([]string, 0, len(checks))
		for _, c := range checks {
			if errors.Is(c.err, ErrNotFound) {
				s.clearGCRetiredKey(c.object.Key)
				continue
			}
			if !c.safe {
				if err := ctx.Err(); err != nil {
					return err
				}
				checkpoint.recordObject(c.object.Key, "kept_validation")
				continue
			}
			keys = append(keys, c.object.Key)
		}
		if _, err := s.deleteImmutableWave(ctx, checkpoint, keys); err != nil {
			return err
		}
	}
	return checkpoint.pauseAfterPage(next)
}

// A catalog may carry old-version pages forward. Protect every orphan if
// a reader lags the current catalog, even when the filename predates it.
func (r *gcCheckpointRunner) deferIndexOrphan(s *TenantStore, object ObjectInfo, version int64, now time.Time, grace time.Duration) (deferFile, deferPrefix bool, err error) {
	// Keep the original local decision order. Remote sweeps can reject
	// grace and read-view deferrals without listing reader heartbeats.
	if !r.options.remoteCandidates {
		if keep, err := r.laggingIndexReader(object.Key, version); err != nil || keep {
			return keep, false, err
		}
	}
	if r.deferRetiring(s, object.Key, object.LastModified, now, grace) {
		return true, false, nil
	}
	if r.deferPinnedKey(object.Key) {
		r.checkpoint.ScannedKeys++
		r.checkpoint.LastKey = object.Key
		if r.options.view.stale() {
			r.pause()
			return true, false, errGCPaused
		}
		return true, false, nil
	}
	if r.options.remoteCandidates {
		// All remaining orphans in this prefix share this catalog and
		// reader watermark. Defer the prefix only in automatic sweeps:
		// explicit runs still account for every protected object.
		blocked, err := r.laggingIndexReader(object.Key, version)
		return blocked, blocked && r.options.automatic && !r.options.DryRun, err
	}
	return false, false, nil
}

func (r *gcCheckpointRunner) laggingIndexReader(key string, version int64) (bool, error) {
	wm, err := r.readerWatermark()
	if err != nil {
		return false, err
	}
	if wm.active && wm.version > 0 && wm.version < version {
		r.recordObject(key, "kept_reader_watermark")
		r.deferRecheck(key)
		return true, nil
	}
	return false, nil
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
