package storage

import (
	"context"
	"errors"
	"sync"
	"time"
)

const defaultTaskPersistenceTimeout = 10 * time.Second

func (s *TenantStore) taskPersistenceTimeout() time.Duration {
	if s.TaskPersistenceTimeout > 0 {
		return s.TaskPersistenceTimeout
	}
	return defaultTaskPersistenceTimeout
}

func (s *TenantStore) taskPersistenceContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithTimeout(ctx, s.taskPersistenceTimeout())
}

func (s *TenantStore) taskFinalizationContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithTimeout(context.WithoutCancel(ctx), s.taskPersistenceTimeout())
}

func (s *TenantStore) trySaveTaskFinal(ctx context.Context, task Task) {
	writeCtx, cancel := s.taskFinalizationContext(ctx)
	defer cancel()
	s.trySaveTask(writeCtx, task)
}

func taskProgressTotal(taskType string) int {
	switch taskType {
	case TaskTypeCompact:
		return 4
	case TaskTypeGC:
		return 2
	case TaskTypeRepair:
		return 6
	case TaskTypeExportSnapshot:
		return 3
	case TaskTypeReplayDeadLetter:
		return 1
	case TaskTypeIndexRebuild:
		return 2
	case TaskTypeTenantBackup:
		return 5
	case TaskTypeTenantRestore:
		return 7
	case TaskTypeTenantRestoreDrill:
		return 7
	case TaskTypeBulkImport:
		return 1
	default:
		return 1
	}
}

var (
	sharedStoreTaskHeartbeatInterval = time.Minute
	errTaskHeartbeatStop             = errors.New("task heartbeat stopped")
	errTaskHeartbeatRemoteCancel     = errors.New("task remotely canceled or superseded")
)

type taskHeartbeatActiveKey struct{}

func (s *TenantStore) startTaskHeartbeat(ctx context.Context, task Task) func() {
	return s.startTaskHeartbeatWithCancel(ctx, nil, task)
}

func (s *TenantStore) startTaskHeartbeatWithCancel(ctx context.Context, cancelRun context.CancelFunc, task Task) func() {
	if task.OwnerID == "" {
		return func() {}
	}
	interval := sharedStoreTaskHeartbeatInterval
	if interval <= 0 {
		interval = time.Minute
	}
	hbCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-hbCtx.Done():
				return
			case <-ticker.C:
				writeCtx, writeCancel := s.taskPersistenceContext(hbCtx)
				_, err := s.mutateTask(writeCtx, task.TenantID, task.ID, func(current *Task) error {
					if taskTerminal(current.Status) || current.OwnerID != task.OwnerID {
						return errTaskHeartbeatRemoteCancel
					}
					current.UpdatedAt = time.Now().UTC()
					return nil
				})
				if errors.Is(err, ErrLeaseHeld) && task.Type == TaskTypeTenantRestore {
					if lease, _, ok := s.getCachedWriterLeaseAny(task.TenantID); ok && lease.OwnerID == task.OwnerID {
						if rebound, bindErr := s.rebindCurrentWriterFence(writeCtx, task.TenantID); bindErr == nil {
							_, err = s.mutateTask(rebound, task.TenantID, task.ID, func(current *Task) error {
								if taskTerminal(current.Status) || current.OwnerID != task.OwnerID {
									return errTaskHeartbeatRemoteCancel
								}
								current.UpdatedAt = time.Now().UTC()
								return nil
							})
						}
					}
				}
				writeCancel()
				if errors.Is(err, errTaskHeartbeatRemoteCancel) {
					if cancelRun != nil {
						cancelRun()
					}
					return
				}
				if errors.Is(err, errTaskHeartbeatStop) {
					return
				}
				if errors.Is(err, ErrNotFound) && !(task.Type == TaskTypeTenantRestore && boolTaskParam(task.Params, "overwrite")) {
					return
				}
			}
		}
	}()
	return sync.OnceFunc(func() {
		cancel()
		<-done
	})
}

func (s *TenantStore) updateTaskProgress(ctx context.Context, task Task, phase string, completed int, total int, checkpoint map[string]any) error {
	return s.executionEnv(ctx).Progress.UpdateProgress(ctx, task, phase, completed, total, checkpoint)
}

func (s *TenantStore) persistTaskProgress(ctx context.Context, task Task, phase string, completed int, total int, checkpoint map[string]any) error {
	writeCtx, cancel := s.taskPersistenceContext(ctx)
	defer cancel()
	if _, err := s.prepareTenantWrite(writeCtx, task.TenantID); err != nil {
		return err
	}
	update := func(current *Task) error {
		if taskTerminal(current.Status) {
			return context.Canceled
		}
		progressTotal := total
		if progressTotal <= 0 {
			progressTotal = current.ProgressTotal
		}
		if progressTotal <= 0 {
			progressTotal = taskProgressTotal(task.Type)
		}
		progressCompleted := completed
		if progressCompleted < 0 {
			progressCompleted = 0
		}
		if progressCompleted > progressTotal {
			progressCompleted = progressTotal
		}
		current.Status = TaskStatusRunning
		current.Phase = phase
		current.ProgressCompleted = progressCompleted
		current.ProgressTotal = progressTotal
		current.UpdatedAt = mutationTime(ctx)
		if checkpoint != nil {
			current.Checkpoint = mergeTaskMap(current.Checkpoint, checkpoint)
		}
		return nil
	}
	_, err := s.mutateTask(writeCtx, task.TenantID, task.ID, update)
	if errors.Is(err, ErrNotFound) {
		if err := s.saveTask(writeCtx, task); err != nil {
			return err
		}
		_, err = s.mutateTask(writeCtx, task.TenantID, task.ID, update)
	}
	return err
}

func (s *TenantStore) taskStateOrLocal(ctx context.Context, task Task) Task {
	current, err := s.GetTask(ctx, task.TenantID, task.ID)
	if err != nil {
		return task
	}
	if current.ProgressTotal == 0 {
		current.ProgressTotal = task.ProgressTotal
	}
	if current.OwnerID == "" {
		current.OwnerID = task.OwnerID
	}
	return current
}

func (s *TenantStore) taskCancelRequested(ctx context.Context, task Task) bool {
	current, err := s.GetTask(ctx, task.TenantID, task.ID)
	return err == nil && current.Status == TaskStatusCanceled
}

func mergeTaskMap(base map[string]any, update map[string]any) map[string]any {
	if len(base) == 0 && len(update) == 0 {
		return nil
	}
	out := make(map[string]any, len(base)+len(update))
	for key, value := range base {
		out[key] = value
	}
	for key, value := range update {
		out[key] = value
	}
	return out
}

func verificationStatus(report *IntegrityAuditReport) string {
	if report == nil {
		return ""
	}
	return report.Status
}
