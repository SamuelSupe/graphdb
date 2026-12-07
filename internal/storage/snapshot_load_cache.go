package storage

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

type snapshotLoadResult struct {
	page  EntityPageData
	shard EdgeShardData
	stats snapshotPartLoadStats
}

type snapshotLoadCall struct {
	done   chan struct{}
	result snapshotLoadResult
	err    error
}

type snapshotLoadGroup struct {
	mu    sync.Mutex
	calls map[string]*snapshotLoadCall
}

// do shares immutable decode results without starting extra goroutines. Waiting
// callers may cancel independently; a canceled leader is retried once by live
// followers. The registry is bounded even when tenants/versions churn rapidly.
func (g *snapshotLoadGroup) do(ctx context.Context, key string, fn func() (snapshotLoadResult, error)) (snapshotLoadResult, error) {
	for attempt := 0; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return snapshotLoadResult{}, err
		}
		g.mu.Lock()
		if call := g.calls[key]; call != nil {
			g.mu.Unlock()
			started := time.Now()
			select {
			case <-ctx.Done():
				return snapshotLoadResult{}, ctx.Err()
			case <-call.done:
			}
			if attempt == 0 && ctx.Err() == nil && (errors.Is(call.err, context.Canceled) || errors.Is(call.err, context.DeadlineExceeded)) {
				continue
			}
			result := call.result
			result.stats = snapshotPartLoadStats{shared: true, sharedWait: time.Since(started)}
			return result, call.err
		}
		if len(g.calls) >= 128 || key == "" {
			g.mu.Unlock()
			return fn()
		}
		call := &snapshotLoadCall{done: make(chan struct{})}
		if g.calls == nil {
			g.calls = make(map[string]*snapshotLoadCall)
		}
		g.calls[key] = call
		g.mu.Unlock()
		func() {
			defer func() {
				if recovered := recover(); recovered != nil {
					call.err = fmt.Errorf("snapshot decode panic: %v", recovered)
				}
				g.mu.Lock()
				delete(g.calls, key)
				close(call.done)
				g.mu.Unlock()
			}()
			call.result, call.err = fn()
		}()
		return call.result, call.err
	}
}

func snapshotEdgeCacheKey(tenantID string, version int64, spec SnapshotEdgeShardSpec) string {
	return "edge\x00" + entityPageCacheKey(tenantID, version, spec.Key, spec.ContentHash, parquetEdgeShardSchemaHash()) + "\x00" + spec.RelationType + "\x00" + spec.Shard
}

func (s *TenantStore) borrowedSnapshotEdgeShard(key string) (EdgeShardData, bool) {
	if s.entityPageCache != nil {
		entry, ok := s.entityPageCache.get(key)
		if ok && entry.edgeShard != nil {
			return *entry.edgeShard, true
		}
	}
	return EdgeShardData{}, false
}

func (s *TenantStore) putSnapshotEdgeShard(key string, shard EdgeShardData) {
	if s.entityPageCache == nil || s.entityPageCache.max <= 0 {
		return
	}
	size := estimateSnapshotEdgeShardBytes(shard, key)
	if size <= s.entityPageCache.maxBytes {
		shard.Edges = copyEdgeSlice(shard.Edges)
	}
	s.entityPageCache.put(key, cachedEntityPage{edgeShard: &shard, size: size})
}
