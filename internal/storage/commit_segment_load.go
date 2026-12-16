package storage

import (
	"context"
	"sync"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"github.com/SamuelSupe/graphdb/v3/internal/storage/parquetio"
)

type commitSegmentLoadResult struct {
	index int
	items []commitSegmentItem
	err   error
}

// Capture the decoded head even when the commit payload is too large for
// the tail cache. History readers need its original publication time.
type replayedHead struct {
	id string
	at time.Time
}

type segmentReplay struct {
	total int
	head  replayedHead
}

func (s *TenantStore) applyCommitSegments(
	ctx context.Context,
	tenantID string,
	manifest Manifest,
	g *graph.Graph,
	legacyMergeThrough int64,
) (segmentReplay, bool, error) {
	var replay segmentReplay
	refs := manifest.CommitSegments
	if len(refs) == 0 {
		return replay, false, nil
	}
	sawUntagged := false
	workers := parquetio.ControlLoadConcurrency(ctx, s.commitSegmentLoadConcurrency())
	err := s.visitCommitSegments(ctx, tenantID, refs, workers, func(items []commitSegmentItem) error {
		if err := checkSegmentHead(manifest, items); err != nil {
			return err
		}
		for _, item := range items {
			if item.Commit.Version > g.Version && item.Commit.MergeSemantics == 0 {
				sawUntagged = true
			}
			if err := applyManifestCommit(g, item.Key, item.Commit, legacyMergeThrough); err != nil {
				return err
			}
		}
		if len(items) > 0 {
			if last := items[len(items)-1].Commit; last.Version == manifest.Version && last.Version > manifest.SnapshotVersion {
				replay.head = replayedHead{id: last.ID, at: last.CreatedAt}
			}
		}
		replay.total += len(items)
		return nil
	})
	return replay, sawUntagged, err
}

// A query may need both a schema prefix and a short delta. Bound its
// read-ahead below ordinary bulk loads and do not speculate on large segments.
func (s *TenantStore) querySegmentWorkers(ctx context.Context, refs []CommitSegmentRef) int {
	if !s.ReadOnly || !s.s3IndexOptimizations || len(refs) < 2 {
		return 1
	}
	for _, ref := range refs {
		if ref.Size <= 0 || ref.Size > 256<<10 {
			return 1
		}
	}
	limit := min(4, s.commitSegmentLoadConcurrency())
	return parquetio.BatchLookupConcurrency(ctx, parquetio.ControlLoadConcurrency(ctx, limit))
}

// Visit in manifest order. Only release another read after advancing the
// contiguous prefix, so a slow segment cannot cause unbounded buffering.
func (s *TenantStore) visitCommitSegments(ctx context.Context, tenantID string, refs []CommitSegmentRef, workers int, visit func([]commitSegmentItem) error) error {
	workers = min(workers, len(refs))
	if workers <= 1 {
		for _, ref := range refs {
			if err := ctx.Err(); err != nil {
				return err
			}
			items, err := s.loadCommitSegment(ctx, tenantID, ref)
			if err != nil {
				return err
			}
			if err := visit(items); err != nil {
				return err
			}
		}
		return nil
	}
	loadCtx, cancel := context.WithCancel(ctx)
	jobs := make(chan int, workers)
	results := make(chan commitSegmentLoadResult, workers)
	var group sync.WaitGroup
	defer func() { cancel(); close(jobs); group.Wait() }()
	group.Add(workers)
	for range workers {
		go func() {
			defer group.Done()
			for {
				select {
				case <-loadCtx.Done():
					return
				case index, ok := <-jobs:
					if !ok {
						return
					}
					items, err := s.loadCommitSegment(loadCtx, tenantID, refs[index])
					select {
					case results <- commitSegmentLoadResult{index: index, items: items, err: err}:
					case <-loadCtx.Done():
						return
					}
				}
			}
		}()
	}

	dispatched := workers
	for index := 0; index < dispatched; index++ {
		jobs <- index
	}
	pending := make(map[int][]commitSegmentItem, workers)
	next := 0
	for next < len(refs) {
		var result commitSegmentLoadResult
		select {
		case <-ctx.Done():
			return ctx.Err()
		case result = <-results:
		}
		if result.err != nil {
			return result.err
		}
		pending[result.index] = result.items
		advanced := 0
		for {
			items, ok := pending[next]
			if !ok {
				break
			}
			if err := visit(items); err != nil {
				return err
			}
			delete(pending, next)
			next++
			advanced++
		}
		for advanced > 0 && dispatched < len(refs) {
			jobs <- dispatched
			dispatched++
			advanced--
		}
	}
	return nil
}
