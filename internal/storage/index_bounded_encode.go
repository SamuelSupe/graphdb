package storage

import (
	"context"
	"runtime"
	"sync"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
)

func balancedRangeBoundary(count int, weight func(int) int64) int {
	var total, prefix int64
	for i := 0; i < count; i++ {
		total += weight(i)
	}
	middle, best := count/2, int64(1<<63-1)
	for i := 1; i < count; i++ {
		prefix += weight(i - 1)
		difference := total - 2*prefix
		if difference < 0 {
			difference = -difference
		}
		if difference < best {
			middle, best = i, difference
		}
	}
	return middle
}

type rangeEncodeBudgetKey struct{}

func (s *TenantStore) rangeEncodeContext(ctx context.Context) context.Context {
	if s.localFileStore() == nil {
		return ctx
	}
	return context.WithValue(ctx, rangeEncodeBudgetKey{}, s.maintenance.encodes)
}

func rangeEncodedData(ctx context.Context, encode func() ([]byte, error)) ([]byte, error) {
	if slots, ok := ctx.Value(rangeEncodeBudgetKey{}).(chan struct{}); ok {
		if !acquireTaskSlot(ctx, slots) {
			return nil, ctx.Err()
		}
		defer releaseTaskSlot(slots)
	}
	return encode()
}

// Probe the actual encoding before publication. Splitting by payload first
// bounds temporary encoder memory even for records near the ingest limit.
// A single oversized record remains legal and occupies its own object.
func prepareBoundedEntityPages(ctx context.Context, tenantID string, pages []EntityPageData) ([]EntityPageData, error) {
	initial := splitBoundedEntityPages(pages)
	if len(initial) == 0 {
		return nil, nil
	}
	prepareOne := func(workCtx context.Context, root EntityPageData) ([]EntityPageData, error) {
		var out []EntityPageData
		var prepare func(EntityPageData) error
		prepare = func(page EntityPageData) error {
			if err := workCtx.Err(); err != nil {
				return err
			}
			page.TenantID = tenantID
			// The immutable key excludes rebuild time. Derive physical metadata
			// from its payload so rebuilding the same version encodes identical bytes.
			page.UpdatedAt = time.Time{}
			for _, entity := range page.Entities {
				if entity.UpdatedAt.After(page.UpdatedAt) {
					page.UpdatedAt = entity.UpdatedAt
				}
			}
			page.logicalContentHash = ""
			page.encodedParquet = nil
			split := func() error {
				middle := balancedRangeBoundary(len(page.Entities), func(i int) int64 {
					return estimateEntityPageBytes(EntityPageData{Entities: []graph.Entity{page.Entities[i]}}) / 5
				})
				right := page
				right.Entities = page.Entities[middle:]
				right.pageRole = rangeRole(right.Entities[0].ID)
				page.Entities = page.Entities[:middle]
				if err := prepare(page); err != nil {
					return err
				}
				return prepare(right)
			}
			if len(page.Entities) > 1 && estimateEntityPageBytes(page)/5 > 2*indexPageMaxBytes {
				return split()
			}
			data, err := rangeEncodedData(workCtx, func() ([]byte, error) { return marshalParquetEntityPage(workCtx, page) })
			if err != nil {
				return err
			}
			bytes := int64(len(data))
			if len(page.Entities) > 1 && bytes > indexPageMaxBytes {
				return split()
			}
			routing, err := decodeIndexRange(page.pageRole)
			if err != nil {
				return err
			}
			routing.Bytes = bytes
			page.pageRole = encodeRangeRole(routing)
			page.logicalContentHash = entityPageContentHash(page)
			page.encodedParquet = data
			out = append(out, page)
			return nil
		}
		if err := prepare(root); err != nil {
			return nil, err
		}
		return out, nil
	}
	if len(initial) == 1 {
		return prepareOne(ctx, initial[0])
	}
	return runBoundedPrepareWorkers(ctx, initial, prepareOne)
}

func prepareBoundedEdgeShards(ctx context.Context, tenantID string, shards []EdgeShardData) ([]EdgeShardData, error) {
	initial := splitBoundedEdgeShards(shards)
	if len(initial) == 0 {
		return nil, nil
	}
	prepareOne := func(workCtx context.Context, root EdgeShardData) ([]EdgeShardData, error) {
		var out []EdgeShardData
		var prepare func(EdgeShardData) error
		prepare = func(shard EdgeShardData) error {
			if err := workCtx.Err(); err != nil {
				return err
			}
			shard.TenantID = tenantID
			shard.UpdatedAt = time.Time{}
			for _, edge := range shard.Edges {
				if edge.UpdatedAt.After(shard.UpdatedAt) {
					shard.UpdatedAt = edge.UpdatedAt
				}
			}
			shard.logicalContentHash = ""
			shard.encodedParquet = nil
			split := func() error {
				middle := balancedRangeBoundary(len(shard.Edges), func(i int) int64 { return estimateEdgeLookupBytes(map[string][]graph.Edge{"": shard.Edges[i : i+1]}) })
				right := shard
				right.Edges = shard.Edges[middle:]
				right.pageRole = rangeRole(right.Edges[0].ID)
				shard.Edges = shard.Edges[:middle]
				if err := prepare(shard); err != nil {
					return err
				}
				return prepare(right)
			}
			payload := estimateEdgeLookupBytes(map[string][]graph.Edge{"": shard.Edges})
			if len(shard.Edges) > 1 && payload > 2*indexPageMaxBytes {
				return split()
			}
			data, err := rangeEncodedData(workCtx, func() ([]byte, error) { return marshalParquetEdgeShard(workCtx, shard) })
			if err != nil {
				return err
			}
			bytes := int64(len(data))
			if len(shard.Edges) > 1 && bytes > indexPageMaxBytes {
				return split()
			}
			routing, err := decodeIndexRange(shard.pageRole)
			if err != nil {
				return err
			}
			routing.Bytes = bytes
			shard.pageRole = encodeRangeRole(routing)
			shard.logicalContentHash = edgeShardContentHash(shard)
			shard.encodedParquet = data
			out = append(out, shard)
			return nil
		}
		if err := prepare(root); err != nil {
			return nil, err
		}
		return out, nil
	}
	if len(initial) == 1 {
		return prepareOne(ctx, initial[0])
	}
	return runBoundedPrepareWorkers(ctx, initial, prepareOne)
}

func runBoundedPrepareWorkers[T any](ctx context.Context, items []T, fn func(context.Context, T) ([]T, error)) ([]T, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	workers := min(len(items), max(1, min(runtime.GOMAXPROCS(0), 8)))
	if slots, ok := ctx.Value(rangeEncodeBudgetKey{}).(chan struct{}); ok && cap(slots) > 0 {
		workers = min(workers, cap(slots))
	}
	if workers <= 1 {
		var result []T
		for _, item := range items {
			part, err := fn(ctx, item)
			if err != nil {
				return nil, err
			}
			result = append(result, part...)
		}
		return result, nil
	}
	workCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	parts := make([][]T, len(items))
	jobs := make(chan int, len(items))
	for i := range items {
		jobs <- i
	}
	close(jobs)
	var errMu sync.Mutex
	var firstErr error
	var wg sync.WaitGroup
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			for idx := range jobs {
				if workCtx.Err() != nil {
					return
				}
				part, err := fn(workCtx, items[idx])
				if err != nil {
					errMu.Lock()
					if firstErr == nil {
						firstErr = err
						cancel()
					}
					errMu.Unlock()
					return
				}
				parts[idx] = part
			}
		}()
	}
	wg.Wait()
	if firstErr != nil {
		return nil, firstErr
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	total := 0
	for _, part := range parts {
		total += len(part)
	}
	result := make([]T, 0, total)
	for _, part := range parts {
		result = append(result, part...)
	}
	return result, nil
}
