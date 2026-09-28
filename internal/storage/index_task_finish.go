package storage

import (
	"context"
	"errors"
	"fmt"
	"time"
)

func (s *TenantStore) finishIndexRebuildTask(ctx context.Context, task IndexTask) (err error) {
	ctx, cancel := s.taskFinalizationContext(ctx)
	defer cancel()
	task.FinishedAt = time.Now().UTC()
	task.UpdatedAt = task.FinishedAt
	defer func() {
		// This worker has finished, even when its terminal state could not be
		// persisted. Do not retain a stale process-local admission entry.
		s.taskMu.Lock()
		if current, ok := s.indexTasks[task.TenantID]; ok && current.ID == task.ID {
			delete(s.indexTasks, task.TenantID)
		}
		s.taskMu.Unlock()
		if err != nil {
			s.logIndexTaskError(ctx, "index_rebuild_task_finalize_failed", task, err)
		}
	}()
	data, err := marshalParquetIndexTask(ctx, task)
	if err != nil {
		return fmt.Errorf("encode terminal index task: %w", err)
	}
	startSlot := s.indexTaskStartSlot(task.TenantID)
	if !acquireTaskSlot(ctx, startSlot) {
		return fmt.Errorf("acquire index task finalization slot: %w", ctx.Err())
	}
	defer releaseTaskSlot(startSlot)

	s.taskMu.Lock()
	current, exists := s.indexTasks[task.TenantID]
	isCurrent := exists && current.ID == task.ID
	s.taskMu.Unlock()
	if !isCurrent {
		return s.putIndexTaskBytesWithRetry(
			ctx,
			task.TenantID,
			s.indexTaskKey(task.TenantID, task.ID),
			data,
		)
	}
	markerErr := s.putIndexTaskBytesWithRetry(ctx, task.TenantID, s.indexRebuildRunningTaskKey(task.TenantID), data)
	// Try the task object even if updating the marker failed. Either terminal
	// record allows admission to stop treating this task as running.
	taskErr := s.putIndexTaskBytesWithRetry(ctx, task.TenantID, s.indexTaskKey(task.TenantID, task.ID), data)
	if err := errors.Join(markerErr, taskErr); err != nil {
		return err
	}
	if err := s.clearIndexRebuildRunningMarker(ctx, task.TenantID, task.ID); err != nil {
		return fmt.Errorf("clear terminal index task marker: %w", err)
	}
	return nil
}

func (s *TenantStore) putIndexTaskBytesWithRetry(ctx context.Context, tenantID string, key string, data []byte) error {
	var lastErr error
	for attempt := 0; attempt < s.retryCount(); attempt++ {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("persist index task %q: %w", key, errors.Join(lastErr, err))
		}
		lastErr = s.putTenantGenerationObject(ctx, tenantID, key, data)
		if lastErr == nil {
			return nil
		}
		if attempt+1 < s.retryCount() {
			if err := retryDelay(ctx, attempt); err != nil {
				return fmt.Errorf("persist index task %q: %w", key, errors.Join(lastErr, err))
			}
		}
	}
	return fmt.Errorf("persist index task %q: %w", key, lastErr)
}
