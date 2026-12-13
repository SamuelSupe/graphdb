package storage

import (
	"context"
	"errors"
	"fmt"
	"strings"

	storagetask "github.com/SamuelSupe/graphdb/v3/internal/storage/task"
)

const (
	TaskStatusQueued    = storagetask.StatusQueued
	TaskStatusRunning   = storagetask.StatusRunning
	TaskStatusCanceled  = storagetask.StatusCanceled
	TaskStatusFailed    = storagetask.StatusFailed
	TaskStatusSucceeded = storagetask.StatusSucceeded
)

var ErrTaskConflict = errors.New("task conflict")

func (s *TenantStore) CancelTask(ctx context.Context, tenantID string, taskID string) (Task, error) {
	task, err := s.getTaskObject(ctx, tenantID, taskID)
	if errors.Is(err, ErrNotFound) {
		task, err = s.GetTask(ctx, tenantID, taskID)
	}
	if err != nil {
		return Task{}, err
	}
	if task.Result != nil {
		if _, legacy := task.Result["legacy_index_task"]; legacy {
			return Task{}, fmt.Errorf("%w: legacy index task cancellation is not supported", ErrTaskConflict)
		}
	}
	writeCtx := s.prepareRestoreTaskMutationContext(ctx, task)
	task, err = s.mutateTask(writeCtx, tenantID, taskID, func(current *Task) error {
		if taskTerminal(current.Status) {
			return nil
		}
		now := mutationTime(ctx)
		current.Status = TaskStatusCanceled
		current.Phase = TaskStatusCanceled
		current.Error = TaskStatusCanceled
		current.UpdatedAt = now
		current.FinishedAt = now
		return nil
	})
	if err != nil {
		return Task{}, err
	}
	s.cancelTaskRuntime(tenantID, taskID)
	return task, nil
}

func (s *TenantStore) RetryTask(ctx context.Context, tenantID string, taskID string) (Task, error) {
	task, err := s.GetTask(ctx, tenantID, taskID)
	if err != nil {
		return Task{}, err
	}
	if task.Status == TaskStatusQueued || task.Status == TaskStatusRunning {
		return Task{}, fmt.Errorf("%w: task %q is still %s", ErrTaskConflict, taskID, task.Status)
	}
	if task.Status != TaskStatusFailed && task.Status != TaskStatusCanceled {
		return Task{}, fmt.Errorf("%w: only failed or canceled tasks can be retried", ErrTaskConflict)
	}
	// If the canceled task's local goroutine is still unwinding cleanup, wait for
	// it to exit before launching the retry so concurrent cleanup cannot race.
	if done := s.taskRuntimeDone(tenantID, taskID); done != nil {
		select {
		case <-done:
		case <-ctx.Done():
			return Task{}, fmt.Errorf("%w: task %q is still canceling: %v", ErrTaskConflict, taskID, ctx.Err())
		}
	}
	params := retryTaskParams(task)
	params["retry_of"] = task.ID
	return s.startTaskInternal(ctx, tenantID, task.Type, params)
}

func retryTaskParams(task Task) map[string]any {
	params := cloneTaskParams(task.Params)
	if params == nil {
		params = map[string]any{}
	}
	if len(task.Checkpoint) > 0 {
		params[taskResumeCheckpointParam] = cloneTaskParams(task.Checkpoint)
	}
	if task.Type != TaskTypeGC && task.Type != TaskTypeReplayDeadLetter {
		return params
	}
	checkpoint := task.Checkpoint
	if len(checkpoint) == 0 {
		if resultCheckpoint, ok := task.Result["checkpoint"].(map[string]any); ok {
			checkpoint = resultCheckpoint
		}
	}
	if len(checkpoint) == 0 {
		return params
	}
	if task.Type == TaskTypeReplayDeadLetter {
		nextCursor, ok := checkpoint["next_cursor"].(string)
		if ok && nextCursor != "" {
			params["cursor"] = nextCursor
		}
		return params
	}
	nextCursor, ok := checkpoint["next_cursor"].(string)
	if ok && nextCursor != "" {
		params["cursor"] = nextCursor
	}
	return params
}

func taskTerminal(status string) bool {
	return storagetask.IsTerminal(strings.TrimSpace(status))
}

func taskRuntimeKey(tenantID string, taskID string) string {
	return tenantID + "\x00" + taskID
}

func (s *TenantStore) registerTaskCancel(tenantID string, taskID string, cancel context.CancelFunc) {
	if cancel == nil {
		return
	}
	s.taskMu.Lock()
	if s.taskClosing {
		s.taskMu.Unlock()
		cancel()
		return
	}
	if s.taskCancels == nil {
		s.taskCancels = map[string]context.CancelFunc{}
	}
	if s.taskDone == nil {
		s.taskDone = map[string]chan struct{}{}
	}
	rtKey := taskRuntimeKey(tenantID, taskID)
	s.taskCancels[rtKey] = cancel
	if _, exists := s.taskDone[rtKey]; !exists {
		s.taskDone[rtKey] = make(chan struct{})
	}
	s.taskMu.Unlock()
}

func (s *TenantStore) taskRuntimeDone(tenantID string, taskID string) <-chan struct{} {
	s.taskMu.Lock()
	defer s.taskMu.Unlock()
	if s.taskDone == nil {
		return nil
	}
	return s.taskDone[taskRuntimeKey(tenantID, taskID)]
}

func (s *TenantStore) ShutdownTasks(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	s.StopBackground()
	select {
	case <-s.taskShutdownDone:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *TenantStore) StopBackground() {
	s.taskShutdownOnce.Do(func() {
		s.taskMu.Lock()
		s.taskClosing = true
		s.stopBackground()
		s.taskShutdownDone = make(chan struct{})
		cancels := make([]context.CancelFunc, 0, len(s.taskCancels))
		for _, cancel := range s.taskCancels {
			cancels = append(cancels, cancel)
		}
		done := s.taskShutdownDone
		s.taskMu.Unlock()

		for _, cancel := range cancels {
			cancel()
		}
		for _, cache := range s.readerCaches() {
			cache.Close()
		}
		go func() {
			s.taskWorkers.Wait()
			if s.unsubscribe != nil {
				s.unsubscribe()
			}
			close(done)
		}()
	})
}

func (s *TenantStore) unregisterTaskCancel(tenantID string, taskID string) {
	s.taskMu.Lock()
	defer s.taskMu.Unlock()
	rtKey := taskRuntimeKey(tenantID, taskID)
	delete(s.taskCancels, rtKey)
	if ch, ok := s.taskDone[rtKey]; ok {
		delete(s.taskDone, rtKey)
		close(ch)
	}
}

func (s *TenantStore) cancelTaskRuntime(tenantID string, taskID string) {
	s.taskMu.Lock()
	cancel := s.taskCancels[taskRuntimeKey(tenantID, taskID)]
	s.taskMu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func taskCanceled(err error) bool {
	return errors.Is(err, context.Canceled)
}
