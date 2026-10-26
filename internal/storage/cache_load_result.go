package storage

import (
	"context"
	"time"

	"go.opentelemetry.io/otel/attribute"
)

// completedLoadEntry is only used by callers that joined this load. Its result
// is not another retained cache: TTL and capacity govern future requests, not
// delivery of a snapshot already read for these waiters. Invalidation and a
// caller's version floor still apply, including to oversized uncached results.
// load's fields are immutable after done closes; callers must wait first.
func (c *ReaderCache) completedLoadEntry(ctx context.Context, tenantID string, minVersion int64, load *cacheLoad) (entry cacheEntry, usable bool, err error) {
	_, span := startStorageSpan(ctx, "graphdb.storage.reader_cache.load_result", tenantTraceAttr(tenantID))
	reason := "no_result"
	defer func() {
		span.SetAttributes(
			attribute.String("graphdb.reader_cache.result_reason", reason),
			attribute.Bool("graphdb.reader_cache.result_reused", usable),
			attribute.Int64("graphdb.reader_cache.required_version", minVersion),
			attribute.Int64("graphdb.reader_cache.loaded_version", load.result.manifest.Version),
			attribute.Int64("graphdb.reader_cache.returned_version", entry.manifest.Version),
		)
		endStorageSpan(span, err)
	}()
	if err = ctx.Err(); err != nil {
		reason = "canceled"
		return cacheEntry{}, false, err
	}
	c.mu.Lock()
	if err = ctx.Err(); err != nil {
		c.mu.Unlock()
		reason = "canceled"
		return cacheEntry{}, false, err
	}
	if c.Store.readGeneration(tenantID) != load.generation {
		reason = "generation_changed"
	} else if !load.hasResult || load.result.graph == nil {
		reason = "no_result"
	} else if load.result.manifest.Version < minVersion {
		reason = "version_behind"
	} else {
		entry = load.result
		current, resident := c.entries[tenantID]
		now := time.Now()
		switch {
		case resident && cacheEntryNewerThanLoaded(current, loadedGraph{Manifest: entry.manifest, Meta: entry.meta}):
			// Do not regress a known newer graph or coordinator revision. An
			// expired newer entry must be revalidated by the normal load loop.
			if cacheEntryFresh(current, now, minVersion) {
				entry, usable, reason = current, true, "newer_entry"
			} else {
				reason = "newer_entry_expired"
			}
		case load.bypass:
			usable, reason = true, "uncached"
		case !resident:
			usable, reason = true, "evicted"
		case !cacheEntryFresh(current, now, minVersion):
			usable, reason = true, "expired"
		default:
			usable, reason = true, "resident"
		}
		if usable && resident && current.graph == entry.graph {
			current.lastAccess = now
			c.entries[tenantID] = current
		}
	}
	c.mu.Unlock()
	if usable {
		status := "load_result"
		if load.bypass {
			status = "miss_uncached"
		}
		c.recordCache(tenantID, status)
		c.recordVisible(tenantID, entry.manifest.Version)
	} else {
		entry = cacheEntry{}
		c.recordCache(tenantID, "load_retry_"+reason)
	}
	return entry, usable, nil
}

// Call outside ReaderCache.mu, while still holding load admission. A graph's
// first size calculation can encode/hash all entities and edges.
func prepareReaderCacheEntryBytes(ctx context.Context, tenantID string, loaded loadedGraph) int64 {
	_, span := startStorageSpan(ctx, "graphdb.storage.reader_cache.prepare_entry", tenantTraceAttr(tenantID))
	started := time.Now()
	bytes := readerCacheEntryBytes(loaded)
	span.SetAttributes(
		attribute.Int64("graphdb.reader_cache.entry_bytes", bytes),
		attribute.Int64("graphdb.reader_cache.prepare_ms", time.Since(started).Milliseconds()),
	)
	endStorageSpan(span, nil)
	return bytes
}
