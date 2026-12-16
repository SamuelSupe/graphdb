package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/url"
	"path"
	"strings"
	"time"

	storagetask "github.com/SamuelSupe/graphdb/v3/internal/storage/task"
)

const (
	TaskTypeCompact            = storagetask.TypeCompact
	TaskTypeGC                 = storagetask.TypeGC
	TaskTypeRepair             = storagetask.TypeRepair
	TaskTypeExportSnapshot     = storagetask.TypeExportSnapshot
	TaskTypeReplayDeadLetter   = storagetask.TypeReplayDeadLetter
	TaskTypeIndexRebuild       = storagetask.TypeIndexRebuild
	TaskTypeTenantBackup       = storagetask.TypeTenantBackup
	TaskTypeTenantRestore      = storagetask.TypeTenantRestore
	TaskTypeTenantRestoreDrill = storagetask.TypeTenantRestoreDrill
)

type (
	Task            = storagetask.Task
	TaskListOptions = storagetask.ListOptions
)

func (s *TenantStore) StartTask(ctx context.Context, tenantID string, taskType string, params map[string]any) (Task, error) {
	// Reject untrusted internal checkpoint injection on public StartTask calls;
	// only RetryTask loads a verified checkpoint from an existing task record.
	if _, injected := params[taskResumeCheckpointParam]; injected {
		return Task{}, fmt.Errorf("%w: internal %s parameter is not allowed", ErrInvalidArgument, taskResumeCheckpointParam)
	}
	return s.startTaskInternal(ctx, tenantID, taskType, params)
}

func (s *TenantStore) startTaskInternal(ctx context.Context, tenantID string, taskType string, params map[string]any) (Task, error) {
	if err := ValidateTenantID(tenantID); err != nil {
		return Task{}, err
	}
	taskType, err := normalizeTaskType(taskType)
	if err != nil {
		return Task{}, fmt.Errorf("%w: %v", ErrInvalidArgument, err)
	}
	params = cloneTaskParams(params)
	if err := validateTaskParams(taskType, params); err != nil {
		return Task{}, fmt.Errorf("%w: %v", ErrInvalidArgument, err)
	}
	namespace := s.Backups.Namespace()
	if taskType == TaskTypeTenantBackup && stringTaskParam(params, "destination") == "object" && namespace.Bucket == "" {
		return Task{}, fmt.Errorf("%w: object backups are not configured; set GRAPHDB_BACKUP_S3_BUCKET", ErrInvalidArgument)
	}
	if (taskType == TaskTypeTenantRestore || taskType == TaskTypeTenantRestoreDrill) && strings.HasPrefix(stringTaskParam(params, "backup_key"), "s3://") {
		if namespace.Bucket == "" {
			return Task{}, fmt.Errorf("%w: object backups are not configured; set GRAPHDB_BACKUP_S3_BUCKET", ErrInvalidArgument)
		}
		uriTenant, _, err := namespace.ParseURI(stringTaskParam(params, "backup_key"))
		if err != nil {
			return Task{}, fmt.Errorf("%w: %v", ErrInvalidArgument, err)
		}
		if EnforceTenantScope(ctx) {
			required := requiredTenantRestoreSourceFromParams(tenantID, params)
			if required != "" && uriTenant != required {
				return Task{}, fmt.Errorf("%w: backup source is outside the required tenant scope", ErrInvalidArgument)
			}
		}
	}

	unlock, err := s.lockTenantForeground(ctx, tenantID)
	if err != nil {
		return Task{}, err
	}
	defer unlock()
	return s.startTaskLocked(ctx, tenantID, taskType, params, false)
}

// The tenant lock serializes starts and definition changes. A new definition
// may queue a replacement rebuild while its predecessor is still finishing.
func (s *TenantStore) startTaskLocked(ctx context.Context, tenantID, taskType string, params map[string]any, replace bool) (Task, error) {
	id, err := mutationID(ctx, "task")
	if err != nil {
		return Task{}, err
	}
	return s.startTaskIDLocked(ctx, tenantID, taskType, params, replace, id)
}

func (s *TenantStore) startTaskIDLocked(ctx context.Context, tenantID, taskType string, params map[string]any, replace bool, id string) (Task, error) {
	var boundCtx context.Context
	var err error
	if taskType == TaskTypeTenantRestore {
		ctx, err = s.resumeTenantRestoreAdmission(ctx, tenantID)
		if err != nil {
			return Task{}, err
		}
		if _, resumingRestore := s.retainedRestoreMetadata(ctx, tenantID); !resumingRestore && !boolTaskParam(params, "dry_run") {
			purgeMeta, purgeExists, _, purgeErr := s.getTenantPurgeTombstone(ctx, tenantID)
			if purgeErr != nil {
				return Task{}, purgeErr
			}
			if phase, _ := tenantPurgeState(purgeMeta, purgeExists); purgeExists && phase == tenantPurgePhaseComplete {
				boundCtx, err = s.prepareCreateAndBindWriterFence(ctx, tenantID)
				if err != nil {
					return Task{}, err
				}
			}
		}
	}
	if boundCtx == nil {
		boundCtx, err = s.acquireAndBindWriterFence(ctx, tenantID)
		if err != nil {
			return Task{}, err
		}
	}
	ctx = boundCtx
	checkCtx := context.WithValue(ctx, tenantMetadataAdmissionKey{}, true)
	if taskType == TaskTypeTenantRestore {
		checkCtx = s.initializingTenant(checkCtx, tenantID)
	} else if taskType == TaskTypeRepair {
		checkCtx = s.repairingTenant(checkCtx, tenantID)
	}
	if err := s.EnsureTenantWritable(checkCtx, tenantID); err != nil {
		return Task{}, err
	}

	_, resuming := params[taskResumeCheckpointParam]
	resuming = resuming || stringTaskParam(params, "retry_of") != ""
	checkpoint := taskInitialCheckpoint(params)
	checkpoint, err = s.prepareTaskIngestCheckpoint(ctx, tenantID, taskType, checkpoint, resuming)
	if err != nil {
		return Task{}, err
	}
	now := mutationTime(ctx)
	task := Task{
		ID:            id,
		TenantID:      tenantID,
		Type:          taskType,
		Status:        "queued",
		Phase:         "queued",
		ProgressTotal: 1,
		OwnerID:       s.InstanceID,
		Params:        params,
		Checkpoint:    checkpoint,
		StartedAt:     now,
		UpdatedAt:     now,
	}
	// Keep the caller's maps out of both the goroutine and the admission
	// registry. The returned submission is safe for the caller to modify.
	submission := task
	task, err = taskSnapshot(task)
	if err != nil {
		return Task{}, fmt.Errorf("%w: invalid task data: %v", ErrInvalidArgument, err)
	}
	s.taskMu.Lock()
	previous := s.taskActive[taskActiveKey(tenantID, taskType)]
	s.taskMu.Unlock()
	if active, reused, err := s.admitTaskMode(ctx, task, replace); err != nil {
		return Task{}, err
	} else if reused {
		return taskSnapshot(active)
	}
	launchPending := true
	defer func() {
		if launchPending {
			s.taskWorkers.Done()
			s.releaseTaskAdmission(task)
			if previous.ID != "" {
				s.taskMu.Lock()
				key := taskActiveKey(tenantID, taskType)
				if _, exists := s.taskActive[key]; !exists {
					if _, running := s.taskCancels[taskRuntimeKey(tenantID, previous.ID)]; running {
						s.taskActive[key] = previous
					}
				}
				s.taskMu.Unlock()
			}
		}
	}()
	runCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	if err := s.saveTask(ctx, task); err != nil {
		cancel()
		return Task{}, err
	}
	s.registerTaskCancel(tenantID, id, cancel)
	unpinLease := s.pinWriterLease(tenantID)
	launchPending = false
	go func() {
		defer unpinLease()
		defer s.taskWorkers.Done()
		s.runTaskAdmitted(runCtx, cancel, task)
	}()
	return submission, nil
}

func (s *TenantStore) GetTask(ctx context.Context, tenantID string, taskID string) (Task, error) {
	if err := ValidateTenantID(tenantID); err != nil {
		return Task{}, err
	}
	taskID = strings.TrimSpace(taskID)
	if taskID == "" {
		return Task{}, fmt.Errorf("task id is required")
	}
	task, err := s.getTaskObject(ctx, tenantID, taskID)
	if errors.Is(err, ErrNotFound) {
		indexTask, indexErr := s.GetIndexTask(ctx, tenantID, taskID)
		if errors.Is(indexErr, errInvalidIndexTask) {
			return Task{}, err
		}
		if indexErr != nil {
			return Task{}, indexErr
		}
		return taskFromIndexTask(indexTask), nil
	}
	if err != nil {
		return Task{}, err
	}
	if task.TenantID != tenantID {
		return Task{}, fmt.Errorf("task tenant mismatch: path tenant %q contains tenant %q", tenantID, task.TenantID)
	}
	if task.ID != taskID {
		return Task{}, fmt.Errorf("task id mismatch: path task %q contains task %q", taskID, task.ID)
	}
	task = s.reconcileInactiveTask(ctx, task)
	// A persisted terminal state can be read before its writer updates the
	// runtime registry. Once observed, subsequent admission must see it too.
	s.rememberTaskState(task)
	return task, nil
}

// QueuedMaintenanceTasks returns current runnable candidates for the HA scheduler.
func (s *TenantStore) QueuedMaintenanceTasks(ctx context.Context, tenantID string) ([]Task, error) {
	if err := ValidateTenantID(tenantID); err != nil {
		return nil, err
	}
	return s.queuedTasks(ctx, tenantID, TaskListOptions{Status: TaskStatusQueued})
}

func (s *TenantStore) ListTasks(ctx context.Context, tenantID string, options TaskListOptions) ([]Task, error) {
	if err := ValidateTenantID(tenantID); err != nil {
		return nil, err
	}
	return s.listTasks(ctx, tenantID, options)
}

func (s *TenantStore) runTask(ctx context.Context, cancel context.CancelFunc, task Task) {
	defer s.pinWriterLease(task.TenantID)()
	defer s.unregisterTaskCancel(task.TenantID, task.ID)
	defer func() {
		if recovered := recover(); recovered != nil {
			task.Status = "failed"
			task.Phase = "failed"
			task.Error = fmt.Sprintf("panic: %v", recovered)
			task.FinishedAt = mutationTime(ctx)
			task.UpdatedAt = task.FinishedAt
			s.trySaveTaskFinal(ctx, task)
		}
	}()
	if ctx.Err() != nil {
		s.persistQueuedTaskCancellation(ctx, task)
		return
	}
	if s.taskCancelRequested(ctx, task) || ctx.Err() != nil {
		return
	}
	task.Status = "running"
	task.Phase = "running"
	task.ProgressTotal = taskProgressTotal(task.Type)
	task.UpdatedAt = mutationTime(ctx)
	s.trySaveTask(ctx, task)
	// Start heartbeat here only if not already started by runTaskAdmitted (e.g. direct unit-test calls to runTask).
	stopHeartbeat := func() {}
	if ctx.Value(taskHeartbeatActiveKey{}) == nil {
		stopHeartbeat = s.startTaskHeartbeatWithCancel(ctx, cancel, task)
		defer stopHeartbeat()
	}
	result, resultKey, err := s.runTaskOperation(ctx, task)
	stopHeartbeat()
	writeCtx, writeCancel := s.taskFinalizationContext(ctx)
	defer writeCancel()
	if task.Type == TaskTypeTenantRestore {
		current, stateErr := s.GetTask(writeCtx, task.TenantID, task.ID)
		if stateErr == nil && current.OwnerID == task.OwnerID {
			needsRebind := taskCheckpointBool(current, "purged_existing")
			if !needsRebind {
				if bound, ok := s.writerFenceFromContext(writeCtx, task.TenantID); ok {
					needsRebind = s.writerFenceStillCurrent(writeCtx, task.TenantID, bound.fence) != nil
				}
			}
			if needsRebind {
				if rebound, bindErr := s.rebindCurrentWriterFence(writeCtx, task.TenantID); bindErr == nil {
					writeCtx = rebound
				} else if err != nil {
					// If purge released the writer lease before re-acquisition failed,
					// reacquire under purge rules so terminal failure state can persist.
					if acqErr := s.acquireWriterLeaseForPurge(writeCtx, task.TenantID); acqErr == nil {
						if rebound2, bindErr2 := s.rebindCurrentWriterFence(writeCtx, task.TenantID); bindErr2 == nil {
							writeCtx = rebound2
						}
					}
				} else {
					err = errors.Join(err, bindErr)
				}
			}
		}
	}
	task = s.taskStateOrLocal(writeCtx, task)
	task.FinishedAt = mutationTime(ctx)
	task.UpdatedAt = task.FinishedAt
	if ctx.Err() != nil || taskCanceled(err) || task.Status == TaskStatusCanceled {
		task.Status = "canceled"
		task.Phase = "canceled"
		task.Error = "canceled"
		s.trySaveTask(writeCtx, task)
		return
	}
	if err != nil {
		task.Status = "failed"
		task.Phase = "failed"
		task.Error = err.Error()
		s.trySaveTask(writeCtx, task)
		return
	}
	task.Status = "succeeded"
	task.Phase = "done"
	task.ProgressTotal = max(1, task.ProgressTotal)
	task.ProgressCompleted = task.ProgressTotal
	task.Result = result
	task.ResultKey = resultKey
	if task.Checkpoint == nil {
		task.Checkpoint = map[string]any{}
	}
	task.Checkpoint["completed"] = true
	s.trySaveTask(writeCtx, task)
}

func (s *TenantStore) runTaskOperation(ctx context.Context, task Task) (map[string]any, string, error) {
	ctx, err := s.taskIngestContext(ctx, task)
	if err != nil {
		return nil, "", err
	}
	total := taskProgressTotal(task.Type)
	if err := s.updateTaskProgress(ctx, task, "starting", 0, total, map[string]any{"phase": "starting"}); err != nil {
		return nil, "", err
	}
	switch task.Type {
	case TaskTypeCompact:
		return s.compactTask(ctx, task)
	case TaskTypeGC:
		if err := s.updateTaskProgress(ctx, task, "gc", 1, total, map[string]any{"phase": "gc", "cursor": stringTaskParam(task.Params, "cursor")}); err != nil {
			return nil, "", err
		}
		report, err := s.RunGC(ctx, task.TenantID, gcOptionsFromTask(task.Params))
		if err == nil {
			_ = s.updateTaskProgress(ctx, task, "gc_done", total, total, taskResult(report.Checkpoint))
		}
		return taskResult(report), "", err
	case TaskTypeRepair:
		if err := s.updateTaskProgress(ctx, task, "repair", 1, total, map[string]any{"phase": "repair", "apply": boolTaskParam(task.Params, "apply")}); err != nil {
			return nil, "", err
		}
		progress := func(ctx context.Context, action RepairAction, completed int, actionTotal int) error {
			taskTotal := max(total, actionTotal+2)
			checkpoint := map[string]any{
				"phase":                   "repair_" + action.Type,
				"repair_action":           action.Type,
				"repair_action_status":    action.Status,
				"repair_action_completed": completed,
				"repair_action_total":     actionTotal,
			}
			if action.Message != "" {
				checkpoint["repair_action_message"] = action.Message
			}
			return s.updateTaskProgress(ctx, task, "repair_"+action.Type, min(1+completed, taskTotal-1), taskTotal, checkpoint)
		}
		report, err := s.RepairTenant(ctx, task.TenantID, RepairOptions{
			Apply:         boolTaskParam(task.Params, "apply"),
			AllowDataLoss: boolTaskParam(task.Params, "allow_data_loss"),
			Progress:      progress,
		})
		if err == nil {
			taskTotal := max(total, len(report.Plan)+2)
			_ = s.updateTaskProgress(ctx, task, "repair_done", taskTotal, taskTotal, map[string]any{"phase": "repair_done", "status": report.Status, "actions": len(report.Actions), "remaining_issues": len(report.RemainingIssues), "verification_status": verificationStatus(report.Verification)})
		}
		return taskResult(report), "", err
	case TaskTypeExportSnapshot:
		return s.exportSnapshotTask(ctx, task)
	case TaskTypeReplayDeadLetter:
		report, err := s.replayDeadLettersTask(ctx, task)
		return taskResult(report), "", err
	case TaskTypeIndexRebuild:
		if err := s.updateTaskProgress(ctx, task, "index_rebuild", 1, total, map[string]any{"phase": "index_rebuild"}); err != nil {
			return nil, "", err
		}
		catalog, err := s.rebuildIndexesForTask(ctx, task.TenantID)
		if err == nil {
			_ = s.updateTaskProgress(ctx, task, "index_rebuild_done", total, total, map[string]any{"phase": "index_rebuild_done", "version": catalog.Version})
		}
		if err != nil {
			return nil, "", err
		}
		return s.finishIndexTaskCleanup(ctx, task, catalog)
	case TaskTypeTenantBackup:
		return s.tenantBackupTask(ctx, task)
	case TaskTypeTenantRestore:
		report, err := s.tenantRestoreTask(ctx, task)
		return taskResult(report), "", err
	case TaskTypeTenantRestoreDrill:
		report, err := s.tenantRestoreDrillTask(ctx, task)
		return taskResult(report), "", err
	case TaskTypeBulkImport:
		report, err := s.bulkImportTask(ctx, task)
		return taskResult(report), "", err
	default:
		return nil, "", fmt.Errorf("unsupported task type %q", task.Type)
	}
}

func (s *TenantStore) rebuildIndexesForTask(ctx context.Context, tenantID string) (IndexCatalog, error) {
	var catalog IndexCatalog
	var err error
	for attempt := 0; attempt < s.retryCount(); attempt++ {
		catalog, err = s.RebuildIndexes(ctx, tenantID)
		if err == nil || !errors.Is(err, ErrConflict) {
			return catalog, err
		}
		if attempt+1 < s.retryCount() {
			if err := retryDelay(ctx, attempt); err != nil {
				return IndexCatalog{}, err
			}
		}
	}
	return catalog, err
}

func (s *TenantStore) exportSnapshotTask(ctx context.Context, task Task) (map[string]any, string, error) {
	total := taskProgressTotal(task.Type)
	if resultKey := taskCheckpointString(task, "result_key"); resultKey != "" {
		resTenant, _, okID := s.taskResultIdentityFromKey(resultKey)
		if !okID || resTenant != task.TenantID {
			return nil, "", fmt.Errorf("%w: export result checkpoint key is outside tenant scope", ErrInvalidArgument)
		}
		result, ok, err := s.loadTaskResultByKey(ctx, resultKey)
		if err != nil {
			return nil, "", err
		}
		if ok {
			_ = s.updateTaskActionProgress(ctx, task, "export_done", total, total, taskActionUpdate{
				ID:     "write_result",
				Status: "completed",
				Output: map[string]any{"result_key": resultKey, "resumed": true, "version": result["version"]},
				Verification: map[string]any{
					"result_readable": true,
				},
			}, map[string]any{"phase": "export_done", "result_key": resultKey, "resumed": true})
			return exportTaskSummary(result, resultKey, true), resultKey, nil
		}
	}
	if err := s.updateTaskActionProgress(ctx, task, "export_load_snapshot", 1, total, taskActionUpdate{
		ID:     "load_snapshot",
		Status: "running",
	}, nil); err != nil {
		return nil, "", err
	}
	g, manifest, err := s.Load(ctx, task.TenantID)
	if err != nil {
		_ = s.updateTaskActionProgress(context.WithoutCancel(ctx), task, "export_load_snapshot", 1, total, taskActionUpdate{ID: "load_snapshot", Err: err}, nil)
		return nil, "", err
	}
	snapshot := g.Snapshot()
	if err := s.updateTaskActionProgress(ctx, task, "export_write_result", 2, total, taskActionUpdate{
		ID:     "load_snapshot",
		Status: "completed",
		Output: map[string]any{"version": manifest.Version, "entities": len(snapshot.Entities), "edges": len(snapshot.Edges)},
	}, map[string]any{"version": manifest.Version}); err != nil {
		return nil, "", err
	}
	resultKey := s.taskResultKey(task.TenantID, task.ID)
	record := map[string]any{"tenant_id": task.TenantID, "version": manifest.Version, "snapshot": snapshot}
	if err := s.updateTaskActionProgress(ctx, task, "export_write_result", 2, total, taskActionUpdate{
		ID:     "write_result",
		Status: "running",
		Input:  map[string]any{"version": manifest.Version, "result_key": resultKey},
	}, map[string]any{"version": manifest.Version, "result_key": resultKey}); err != nil {
		return nil, "", err
	}
	if err := s.putTaskResult(ctx, task.TenantID, task.ID, record); err != nil {
		_ = s.updateTaskActionProgress(context.WithoutCancel(ctx), task, "export_write_result", 2, total, taskActionUpdate{ID: "write_result", Err: err}, nil)
		return nil, "", err
	}
	_ = s.updateTaskActionProgress(ctx, task, "export_done", total, total, taskActionUpdate{
		ID:     "write_result",
		Status: "completed",
		Output: map[string]any{"version": manifest.Version, "result_key": resultKey},
		Verification: map[string]any{
			"result_readable": true,
		},
	}, map[string]any{"phase": "export_done", "version": manifest.Version, "result_key": resultKey})
	return map[string]any{
		"tenant_id":      task.TenantID,
		"version":        manifest.Version,
		"ci_types":       len(snapshot.CITypes),
		"relation_types": len(snapshot.RelationTypes),
		"entities":       len(snapshot.Entities),
		"edges":          len(snapshot.Edges),
		"result_key":     resultKey,
	}, resultKey, nil
}

func (s *TenantStore) saveTask(ctx context.Context, task Task) error {
	key := s.taskKey(task.TenantID, task.ID)
	for attempt := 0; attempt < s.retryCount(); attempt++ {
		current, meta, err := s.getTaskObjectWithMeta(ctx, task.TenantID, task.ID)
		if errors.Is(err, ErrNotFound) {
			meta = ObjectMeta{Key: key}
		} else if err != nil {
			return err
		} else if current.Status == TaskStatusCanceled && task.Status != TaskStatusCanceled {
			return context.Canceled
		} else if taskTerminal(current.Status) && current.Status != task.Status {
			return nil
		}
		data, err := marshalParquetTask(ctx, task)
		if err != nil {
			return err
		}
		condition := PutCondition{IfNoneMatch: !meta.Exists}
		if meta.Exists {
			condition.IfMatch = meta.ETag
		}
		if _, err := s.putTenantConditional(ctx, task.TenantID, key, data, condition); err == nil {
			s.rememberTaskState(task)
			if task.Status == TaskStatusFailed && current.Status != TaskStatusFailed {
				if observer, ok := s.backpressureObserver.(interface{ RecordTaskFailure(string, string) }); ok {
					observer.RecordTaskFailure(task.TenantID, task.Type)
				}
			}
			return nil
		} else if !errors.Is(err, ErrConflict) {
			return err
		}
		if err := retryDelay(ctx, attempt); err != nil {
			return err
		}
	}
	return fmt.Errorf("%w: task %q changed while publishing", ErrConflict, task.ID)
}

func (s *TenantStore) trySaveTask(ctx context.Context, task Task) {
	defer func() {
		_ = recover()
	}()
	for attempt := 0; attempt < s.retryCount(); attempt++ {
		if err := s.saveTask(ctx, task); err == nil {
			return
		}
		if attempt+1 < s.retryCount() {
			_ = retryDelay(ctx, attempt)
		}
	}
}

func taskFromIndexTask(task IndexTask) Task {
	result := map[string]any{}
	if task.CatalogVersion > 0 {
		result["catalog_version"] = task.CatalogVersion
	}
	result["legacy_index_task"] = true
	return Task{
		ID:                task.ID,
		TenantID:          task.TenantID,
		Type:              TaskTypeIndexRebuild,
		Status:            task.Status,
		Phase:             task.Phase,
		ProgressCompleted: task.ProgressCompleted,
		ProgressTotal:     task.ProgressTotal,
		OwnerID:           task.OwnerID,
		Result:            result,
		Error:             task.Error,
		StartedAt:         task.StartedAt,
		UpdatedAt:         task.UpdatedAt,
		FinishedAt:        task.FinishedAt,
	}
}

func normalizeTaskType(taskType string) (string, error) {
	taskType = strings.TrimSpace(taskType)
	switch taskType {
	case TaskTypeCompact, TaskTypeGC, TaskTypeRepair, TaskTypeExportSnapshot, TaskTypeReplayDeadLetter, TaskTypeIndexRebuild, TaskTypeTenantBackup, TaskTypeTenantRestore, TaskTypeTenantRestoreDrill, TaskTypeBulkImport:
		return taskType, nil
	default:
		return "", fmt.Errorf("unsupported task type %q", taskType)
	}
}

func validateTaskParams(taskType string, params map[string]any) error {
	switch taskType {
	case TaskTypeReplayDeadLetter:
		if strings.TrimSpace(stringTaskParam(params, "source")) == "" {
			return fmt.Errorf("source is required for replay_deadletters task")
		}
	case TaskTypeIndexRebuild:
		if strings.TrimSpace(stringTaskParam(params, "format")) != "" {
			return fmt.Errorf("index_rebuild task format is fixed to parquet")
		}
	case TaskTypeTenantBackup:
		if value, exists := params["destination"]; exists && value != "" && value != "local" && value != "object" {
			return fmt.Errorf("backup destination must be local or object")
		}
		if boolTaskParam(params, "automatic") {
			keep, _, keepErr := parseInt64TaskParam(params, "keep_count")
			age, _, ageErr := parseInt64TaskParam(params, "max_age_seconds")
			if keepErr != nil || ageErr != nil || keep < 0 || keep > 1000 || age < 0 || age > 10*365*86400 {
				return fmt.Errorf("invalid automatic backup retention")
			}
		}
	case TaskTypeTenantRestore:
		if strings.TrimSpace(stringTaskParam(params, "backup_key")) == "" {
			return fmt.Errorf("backup_key is required for tenant_restore task")
		}
	case TaskTypeTenantRestoreDrill:
		if targetTenantID := strings.TrimSpace(stringTaskParam(params, "target_tenant_id")); targetTenantID != "" {
			if err := ValidateTenantID(targetTenantID); err != nil {
				return err
			}
		}
	case TaskTypeBulkImport:
		if strings.TrimSpace(stringTaskParam(params, "import_id")) == "" || strings.TrimSpace(stringTaskParam(params, "source_key")) == "" {
			return fmt.Errorf("import_id and source_key are required for bulk_import task")
		}
		if _, _, err := parseInt64TaskParam(params, "batch_size"); err != nil {
			return err
		}
		if _, err := normalizeImportOptions(ImportOptions{
			Format: stringTaskParam(params, "format"), Source: stringTaskParam(params, "source"),
			CollectorID: stringTaskParam(params, "collector_id"), BatchSize: intTaskParam(params, "batch_size"),
			OnError: stringTaskParam(params, "on_error"),
		}); err != nil {
			return err
		}
	}
	for _, key := range []string{"limit", "keep_snapshots", "max_deletes", "deadletter_max_age_seconds", "task_max_age_seconds", "ingest_receipt_max_age_seconds", "query_timeout_ms"} {
		val, present, err := parseInt64TaskParam(params, key)
		if err != nil {
			return err
		}
		if present && val < 0 {
			return fmt.Errorf("task numeric params must be non-negative")
		}
		// Task maps are JSON-normalized as float64 in Parquet. A changed
		// integer could silently disable a deletion limit on retry.
		if float64(val) >= float64(math.MaxInt64) || int64(float64(val)) != val {
			return fmt.Errorf("%s cannot be stored exactly as a task parameter", key)
		}
	}
	if dlAge, _, _ := parseInt64TaskParam(params, "deadletter_max_age_seconds"); dlAge > maxTaskDurationSeconds {
		return fmt.Errorf("deadletter_max_age_seconds must be between 0 and %d", maxTaskDurationSeconds)
	}
	if taskAge, _, _ := parseInt64TaskParam(params, "task_max_age_seconds"); taskAge > maxTaskDurationSeconds {
		return fmt.Errorf("task_max_age_seconds must be between 0 and %d", maxTaskDurationSeconds)
	}
	if queryMS, _, _ := parseInt64TaskParam(params, "query_timeout_ms"); queryMS > maxTaskDurationMillis {
		return fmt.Errorf("query_timeout_ms must be between 0 and %d", maxTaskDurationMillis)
	}
	if err := validateIngestReceiptMaxAgeSeconds(int64TaskParam(params, "ingest_receipt_max_age_seconds")); err != nil {
		return err
	}
	return nil
}

func gcOptionsFromTask(params map[string]any) GCOptions {
	return GCOptions{
		KeepSnapshots:       intTaskParam(params, "keep_snapshots"),
		DeadLetterMaxAge:    safeDurationFromSeconds(int64TaskParam(params, "deadletter_max_age_seconds")),
		TaskMaxAge:          safeDurationFromSeconds(int64TaskParam(params, "task_max_age_seconds")),
		IngestReceiptMaxAge: safeDurationFromSeconds(int64TaskParam(params, "ingest_receipt_max_age_seconds")),
		CleanupIndexOrphans: boolTaskParam(params, "cleanup_index_orphans"),
		CheckpointCursor:    stringTaskParam(params, "cursor"),
		MaxDeletes:          intTaskParam(params, "max_deletes"),
		DryRun:              boolTaskParam(params, "dry_run"),
	}
}

const (
	maxTaskDurationSeconds = int64(math.MaxInt64 / int64(time.Second))
	maxTaskDurationMillis  = int64(math.MaxInt64 / int64(time.Millisecond))
)

func safeDurationFromSeconds(seconds int64) time.Duration {
	if seconds <= 0 {
		return 0
	}
	if seconds >= maxTaskDurationSeconds {
		return time.Duration(math.MaxInt64)
	}
	return time.Duration(seconds) * time.Second
}

func parseInt64TaskParam(params map[string]any, key string) (int64, bool, error) {
	value, ok := params[key]
	if !ok || value == nil {
		return 0, false, nil
	}
	switch typed := value.(type) {
	case int:
		return int64(typed), true, nil
	case int64:
		return typed, true, nil
	case int32:
		return int64(typed), true, nil
	case uint:
		if uint64(typed) > math.MaxInt64 {
			return 0, true, fmt.Errorf("%s overflows int64", key)
		}
		return int64(typed), true, nil
	case uint64:
		if typed > math.MaxInt64 {
			return 0, true, fmt.Errorf("%s overflows int64", key)
		}
		return int64(typed), true, nil
	case float64:
		if math.IsNaN(typed) || math.IsInf(typed, 0) || math.Trunc(typed) != typed {
			return 0, true, fmt.Errorf("%s must be a finite integer", key)
		}
		if typed < float64(math.MinInt64) || typed >= float64(math.MaxInt64) {
			return 0, true, fmt.Errorf("%s overflows int64", key)
		}
		return int64(typed), true, nil
	case json.Number:
		n, err := typed.Int64()
		if err != nil {
			return 0, true, fmt.Errorf("%s must be a valid int64: %v", key, err)
		}
		return n, true, nil
	default:
		return 0, true, fmt.Errorf("%s must be an integer", key)
	}
}

func cloneTaskParams(params map[string]any) map[string]any {
	if len(params) == 0 {
		return nil
	}
	copied := make(map[string]any, len(params))
	for key, value := range params {
		copied[key] = value
	}
	return copied
}

func taskResult(value any) map[string]any {
	data, err := json.Marshal(value)
	if err != nil {
		return map[string]any{"value": value}
	}
	var result map[string]any
	if err := json.Unmarshal(data, &result); err != nil {
		return map[string]any{"value": value}
	}
	return result
}

func stringTaskParam(params map[string]any, key string) string {
	value, ok := params[key]
	if !ok {
		return ""
	}
	switch typed := value.(type) {
	case string:
		return strings.TrimSpace(typed)
	default:
		return strings.TrimSpace(fmt.Sprint(typed))
	}
}

func boolTaskParam(params map[string]any, key string) bool {
	value, ok := params[key]
	if !ok {
		return false
	}
	switch typed := value.(type) {
	case bool:
		return typed
	case string:
		return typed == "true" || typed == "1"
	default:
		return false
	}
}

func intTaskParam(params map[string]any, key string) int {
	return int(int64TaskParam(params, key))
}

func int64TaskParam(params map[string]any, key string) int64 {
	n, _, err := parseInt64TaskParam(params, key)
	if err != nil {
		return 0
	}
	return n
}

func taskIDFromKey(key string) (string, bool) {
	name := path.Base(key)
	if !strings.HasSuffix(name, ".parquet") {
		return "", false
	}
	id, err := url.PathUnescape(strings.TrimSuffix(name, ".parquet"))
	if err != nil || id == "" {
		return "", false
	}
	return id, true
}

func (s *TenantStore) getTaskObject(ctx context.Context, tenantID string, taskID string) (Task, error) {
	task, _, err := s.getTaskObjectWithMeta(ctx, tenantID, taskID)
	return task, err
}

func (s *TenantStore) getTaskObjectWithMeta(ctx context.Context, tenantID string, taskID string) (Task, ObjectMeta, error) {
	key := s.taskKey(tenantID, taskID)
	if s.unsubscribe == nil {
		s.clearWriterObjectKey(key)
	}
	data, meta, err := s.Objects.GetWithMeta(ctx, key)
	if err != nil {
		return Task{}, meta, err
	}
	if !isParquetBytes(data) {
		return Task{}, meta, fmt.Errorf("unsupported task object: only parquet tasks are readable")
	}
	task, err := decodeParquetTask(ctx, data)
	return task, meta, err
}

func (s *TenantStore) putTaskResult(ctx context.Context, tenantID string, taskID string, result map[string]any) error {
	data, err := marshalParquetTaskResult(ctx, tenantID, taskID, result)
	if err != nil {
		return err
	}
	return s.putTenantObject(ctx, tenantID, s.taskResultKey(tenantID, taskID), data)
}
