package storage

import (
	"context"
	"time"
)

// One speculative physical page per scan; share the existing global admission
// limit, but keep cancellation and joining tied to this scan's lifetime.
type rangeScanPrefetch struct {
	store  *TenantStore
	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}
}

func (p *rangeScanPrefetch) close() {
	if p.cancel != nil {
		p.cancel()
		<-p.done
		p.cancel = nil
		p.done = nil
	}
}

// Prefetch when the scan might need another object, including the extra row
// used to decide whether there is another page. Counts only guide speculation.
// A filter or a cursor inside the current object makes its yield uncertain.
func (p *rangeScanPrefetch) needNext(rows, remaining int, partial bool) bool {
	return !p.store.s3IndexOptimizations || partial || rows <= remaining
}

func (p *rangeScanPrefetch) entity(tenant string, version int64, spec EntityPageSpec, n int, next bool) error {
	if !next {
		return p.wait()
	}
	cached := false
	if n+1 < len(spec.Objects) {
		o := spec.Objects[n+1]
		_, _, cached = p.store.borrowCachedEntityPage(tenant, version, o.Key, o.ContentHash, o.SchemaHash)
	}
	return p.advance("entity_page", tenant, version, spec.Objects, n, cached)
}

func (p *rangeScanPrefetch) edge(tenant string, version int64, spec EdgeShard, n int, next bool) error {
	if !next {
		return p.wait()
	}
	cached := n+1 < len(spec.Objects) && p.store.edgeLookupCache.has(edgeRangeRowsCacheKey(tenant, version, spec, spec.Objects[n+1]))
	return p.advance("edge_shard", tenant, version, spec.Objects, n, cached)
}

// Always join the read started by the previous iteration, even when this
// object should finish the scan.
func (p *rangeScanPrefetch) wait() error {
	if p.done != nil {
		select {
		case <-p.done:
		case <-p.ctx.Done():
			return p.ctx.Err()
		}
		p.close()
	}
	return p.ctx.Err()
}

func (p *rangeScanPrefetch) advance(kind, tenant string, version int64, objects []IndexObject, n int, decoded bool) error {
	if err := p.wait(); err != nil {
		return err
	}
	s := p.store
	if decoded || n+1 >= len(objects) || s.indexCache == nil || s.indexCache.max == 0 {
		return nil
	}
	object := objects[n+1]
	bounds, err := objectIndexRange(object)
	if err != nil || bounds.Bytes > indexPageMaxBytes || bounds.Bytes > s.indexCache.maxBytes {
		return nil
	}
	key := indexObjectCacheKey(kind, tenant, version, object.Key, object.ContentHash, object.SchemaHash)
	cache := s.indexCache
	if cache.has(key) {
		return nil
	}
	fill := s.indexFills.observe()
	gen, started := cache.beginPrefetchGeneration(key)
	if !started {
		return nil
	}
	timeout := s.IndexPrefetchTimeout
	if timeout <= 0 {
		timeout = defaultIndexObjectPrefetchTimeout
	}
	ctx, cancel := context.WithTimeout(p.ctx, timeout)
	done := make(chan struct{})
	p.cancel, p.done = cancel, done
	go func() {
		defer close(done)
		defer cache.finishPrefetch(key)
		defer cancel()
		data, meta, err := s.Objects.GetWithMeta(ctx, object.Key)
		if err == nil && ctx.Err() == nil {
			fill.publish(func() {
				cache.putIfGeneration(gen, key, cachedIndexObject{data: data, meta: meta, validatedAt: time.Now()})
			})
		}
	}()
	return nil
}
