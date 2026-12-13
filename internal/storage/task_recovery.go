package storage

import (
	"context"
	"errors"
	"time"
)

var errTaskRecoveryStateChanged = errors.New("task state changed during recovery")

const inactiveTaskError = "task owner stopped before terminal state was persisted"

func (s *TenantStore) prepareRestoreTaskMutationContext(ctx context.Context, task Task) context.Context {
	if s.ReadOnly || task.Type != TaskTypeTenantRestore || s.writerFenceBound(ctx, task.TenantID) {
		return ctx
	}
	resumedCtx, err := s.resumeTenantRestoreAdmission(ctx, task.TenantID)
	if err != nil {
		return ctx
	}
	if _, ok := s.retainedRestoreMetadata(resumedCtx, task.TenantID); !ok {
		return ctx
	}
	boundCtx, err := s.rebindCurrentWriterFence(resumedCtx, task.TenantID)
	if err != nil {
		return resumedCtx
	}
	return boundCtx
}

func (s *TenantStore) reconcileInactiveTask(
	ctx context.Context,
	task Task,
) Task {
	if s.ReadOnly {
		return task
	}
	if !s.taskOwnerStopped(task) {
		return task
	}
	writeCtx := s.prepareRestoreTaskMutationContext(ctx, task)
	updated, err := s.mutateTask(
		writeCtx,
		task.TenantID,
		task.ID,
		func(current *Task) error {
			if current.Status != task.Status ||
				current.OwnerID != task.OwnerID ||
				!current.UpdatedAt.Equal(task.UpdatedAt) {
				return errTaskRecoveryStateChanged
			}
			now := time.Now().UTC()
			current.Status = TaskStatusFailed
			current.Phase = TaskStatusFailed
			current.Error = inactiveTaskError
			current.UpdatedAt = now
			current.FinishedAt = now
			return nil
		},
	)
	if err == nil || errors.Is(err, errTaskRecoveryStateChanged) {
		return updated
	}
	return task
}

const sharedStoreRemoteTaskStaleAfter = 5 * time.Minute

func (s *TenantStore) taskOwnerStopped(task Task) bool {
	if !taskStillActive(task) || task.OwnerID == "" {
		return false
	}
	if s.InstanceID != "" && task.OwnerID != s.InstanceID {
		if !task.UpdatedAt.IsZero() && time.Since(task.UpdatedAt) < sharedStoreRemoteTaskStaleAfter {
			return false
		}
	}
	s.taskMu.Lock()
	_, running := s.taskCancels[taskRuntimeKey(task.TenantID, task.ID)]
	pending := s.taskActive[taskActiveKey(task.TenantID, task.Type)].ID == task.ID
	s.taskMu.Unlock()
	return !running && !pending
}

func (s *TenantStore) taskRuntimeActive(tenantID string, taskID string) bool {
	s.taskMu.Lock()
	defer s.taskMu.Unlock()
	_, ok := s.taskCancels[taskRuntimeKey(tenantID, taskID)]
	return ok
}
