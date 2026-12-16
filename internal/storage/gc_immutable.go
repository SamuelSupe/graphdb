package storage

import (
	"context"
	"errors"
)

// One wave shares a single set of freshly loaded roots and reader watermarks.
// Only use this for independent immutable objects. A retention group with an
// anchor, an ETag precondition or a required order must use its own protocol.
func (r *gcCheckpointRunner) visitImmutable(objects []ObjectInfo, width int) ([]ObjectInfo, error) {
	if r.checkpoint.Paused {
		return nil, errGCPaused
	}
	if err := r.visit(objects[0]); err != nil {
		return nil, err
	}
	if !r.options.remoteCandidates || r.options.DryRun || r.options.listings == nil {
		return objects[:1], nil
	}
	// Two small groups can share reader discovery and a single batch
	// delete. Do not multiply the decode footprint of large commit segments.
	if width > 1 && width <= 6 && len(objects) > width {
		small := true
		for _, object := range objects[:min(12, len(objects))] {
			if object.Size <= 0 || object.Size > 512<<10 {
				small = false
				break
			}
		}
		if small {
			width = 12
		}
	}
	n := min(len(objects), width)
	if r.options.MaxDeletes > 0 {
		n = min(n, r.options.MaxDeletes-r.checkpoint.Deleted-r.checkpoint.Planned)
	}
	// Never carry unacknowledged work across a checkpoint or a lock handoff.
	end := 1
	for end < n && !r.visitBudgetSpent() {
		r.recordVisit(objects[end])
		end++
	}
	return objects[:end], nil
}

func runGCChecks(ctx context.Context, count int, check func(context.Context, int) error) error {
	if count == 1 {
		return check(ctx, 0)
	}
	return runBoundedJobs(ctx, count, 6, check)
}

// All keys were visited in cursor order in this wave and individually passed
// retention and integrity checks. Recheck pins and the fence at the actual
// delete. An ambiguous/partial backend failure never advances a checkpoint.
func (s *TenantStore) deleteImmutableWave(ctx context.Context, r *gcCheckpointRunner, keys []string) ([]string, error) {
	if len(keys) == 0 {
		return nil, nil
	}
	if len(keys) == 1 || !r.options.remoteCandidates || r.options.DryRun {
		var removed []string
		for _, key := range keys {
			deleted, err := r.deleteKey(ctx, s.Objects, key)
			if err != nil {
				return removed, err
			}
			if deleted {
				s.clearGCRetiredKey(key)
				removed = append(removed, key)
			}
		}
		return removed, nil
	}
	ready := keys[:0]
	for _, key := range keys {
		if r.checkpoint.Cursor != "" && r.comparePositions(key, r.checkpoint.Cursor) <= 0 {
			r.checkpoint.SkippedByCursor++
			continue
		}
		r.checkpoint.ScannedKeys++
		r.checkpoint.LastKey = key
		if !r.deferPinnedKey(key) {
			ready = append(ready, key)
		}
	}
	if len(ready) == 0 {
		return nil, ctx.Err()
	}
	if _, err := r.readerWatermark(); err != nil {
		return nil, err
	}
	ctx = r.withDeleteGuard(ctx)
	if r.options.fenceCheck != nil {
		if err := r.options.fenceCheck(ctx); err != nil {
			return nil, err
		}
	}
	if err := deleteObjectBatch(ctx, s.Objects, ready); err != nil {
		if errors.Is(err, errGCViewPinned) {
			for _, key := range ready {
				if !r.deferPinnedKey(key) {
					r.deferRecheck(key)
				}
			}
			return nil, ctx.Err()
		}
		r.checkpoint.FailedKeys = append(r.checkpoint.FailedKeys, ready...)
		return nil, err
	}
	for _, key := range ready {
		s.clearGCRetiredKey(key)
		r.recordDeleted(ctx, key)
	}
	if r.limitReached() {
		r.pause()
	}
	return ready, ctx.Err()
}
