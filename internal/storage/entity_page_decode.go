package storage

import (
	"context"
	"errors"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
)

const maxEntityPageDecodeCalls = 128

type entityPageDecodeCall struct {
	done    chan struct{}
	page    EntityPageData
	err     error
	waiters int
}

type entityPageDecodeGroup struct {
	mu    sync.Mutex
	calls map[string]*entityPageDecodeCall
}

// do shares an immutable page only while its decode is in flight. It does not
// retain another cache or start detached goroutines. A waiter can cancel without
// canceling the leader; live waiters retry a canceled leader once.
func (g *entityPageDecodeGroup) do(ctx context.Context, key string, fn func() (EntityPageData, error)) (EntityPageData, bool, error) {
	for attempt := 0; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return EntityPageData{}, false, err
		}
		g.mu.Lock()
		if call := g.calls[key]; key != "" && call != nil {
			call.waiters++
			g.mu.Unlock()
			waitStarted := time.Now()
			select {
			case <-ctx.Done():
			case <-call.done:
			}
			g.mu.Lock()
			call.waiters--
			g.mu.Unlock()
			if stats := entityPageVisitTraceStatsFromContext(ctx); stats != nil {
				stats.decodeSharedWait += time.Since(waitStarted)
			}
			if err := ctx.Err(); err != nil {
				return EntityPageData{}, true, err
			}
			if attempt == 0 && (errors.Is(call.err, context.Canceled) || errors.Is(call.err, context.DeadlineExceeded)) {
				continue
			}
			return call.page, true, call.err
		}
		if key == "" || len(g.calls) >= maxEntityPageDecodeCalls {
			g.mu.Unlock()
			page, err := fn()
			return page, false, err
		}
		call := &entityPageDecodeCall{done: make(chan struct{})}
		if g.calls == nil {
			g.calls = make(map[string]*entityPageDecodeCall)
		}
		g.calls[key] = call
		g.mu.Unlock()
		func() {
			completed := false
			defer func() {
				// Unblock followers even if the leader panics or exits. Preserve the
				// leader's panic rather than turning it into a successful empty page.
				if !completed {
					call.err = errors.New("entity page decode interrupted")
				}
				g.mu.Lock()
				delete(g.calls, key)
				close(call.done)
				g.mu.Unlock()
			}()
			call.page, call.err = fn()
			completed = true
		}()
		return call.page, false, call.err
	}
}

// decodeAndCacheEntityPage is shared by point lookups and entity scans. The raw
// object/candidate scan can be request-local, but decoding a full logical page
// is independent of the query's kind, fields and cursor. Returned pages are
// immutable; public/read results must retain their existing defensive copies.
func (s *TenantStore) decodeAndCacheEntityPage(ctx context.Context, tenantID string, version int64, spec EntityPageSpec, object entityPageBytes) (EntityPageData, error) {
	data, meta := object.data, object.meta
	key := s.entityPageObjectKey(tenantID, version, spec)
	flightKey := ""
	if spec.ContentHash != "" && spec.SchemaHash != "" && meta.ETag != "" {
		// Keep requested versions separate in flight: validation against an older
		// catalog must not borrow a result validated for a newer one. The long-lived
		// cache still reuses unchanged immutable objects across catalog versions.
		flightKey = entityPageCacheKey(tenantID, version, key, spec.ContentHash, spec.SchemaHash) + "\x00" + spec.Shard + "\x00" + meta.ETag
	}
	spanName := "graphdb.storage.entity_page.decode"
	validationSpanName := "graphdb.storage.entity_page.validate_page"
	if entityPageVisitSessionFromContext(ctx) != nil {
		spanName = "graphdb.storage.index_lookup.visit_entities.decode_page"
		validationSpanName = "graphdb.storage.index_lookup.visit_entities.validate_page"
	}
	ctx, span := startStorageSpan(ctx, spanName,
		attribute.String("graphdb.index_lookup.shard", spec.Shard),
		attribute.Int("graphdb.index_lookup.object_bytes", len(data)),
	)
	stats := entityPageVisitTraceStatsFromContext(ctx)
	cacheReused := false
	page, shared, err := s.entityPageDecodes.do(ctx, flightKey, func() (EntityPageData, error) {
		// A previous decode may have completed after the caller's cache miss.
		// Never bypass expiry or an ETag change with this second cache check.
		if entry, revalidate, ok := s.borrowCachedEntityPage(tenantID, version, key, spec.ContentHash, spec.SchemaHash); ok && !revalidate && meta.ETag != "" && entry.etag == meta.ETag && entry.page.Shard == spec.Shard {
			cacheReused = true
			return entry.page, nil
		}
		decodeStarted := time.Now()
		page, err := decodeParquetEntityPage(ctx, data, tenantID, spec.Shard, 0)
		if stats != nil {
			stats.parquetDecodes++
			stats.parquetDecodeDuration += time.Since(decodeStarted)
		}
		if err != nil {
			return EntityPageData{}, err
		}
		// Compute once for validation, cache admission and subsequent readers.
		_, validationSpan := startStorageSpan(ctx, validationSpanName)
		page.logicalContentHash = entityPageContentHash(page)
		endStorageSpan(validationSpan, nil)
		if entityPageReadable(page, tenantID, version, spec) {
			object.fill.publish(func() {
				s.putCachedIndexObject("entity_page", tenantID, version, key, spec.ContentHash, spec.SchemaHash, data, meta)
				s.putOwnedCachedEntityPage(tenantID, version, key, spec.ContentHash, spec.SchemaHash, page, meta.ETag)
			})
		}
		return page, nil
	})
	if stats != nil && err == nil && (shared || cacheReused) {
		stats.decodeReuses++
	}
	span.SetAttributes(
		attribute.Bool("graphdb.index_lookup.decode_shared", shared),
		attribute.Bool("graphdb.index_lookup.decode_cache_reused", cacheReused),
		attribute.Int("graphdb.index_lookup.decoded_entities", len(page.Entities)),
		attribute.Bool("graphdb.index_lookup.page_readable", err == nil && entityPageReadable(page, tenantID, version, spec)),
	)
	endStorageSpan(span, err)
	return page, err
}
