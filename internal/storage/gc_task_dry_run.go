package storage

import (
	"context"
	"strings"
)

func (s *TenantStore) expiredTaskResultKeys(tenantID string, task Task) []string {
	resultKeys := make([]string, 0, 4)
	seenResult := make(map[string]struct{}, 4)
	addResultKey := func(k string) {
		if k == "" {
			return
		}
		if _, ok := seenResult[k]; ok {
			return
		}
		seenResult[k] = struct{}{}
		resultKeys = append(resultKeys, k)
	}
	addResultKey(task.ResultKey)
	if sourceResultKey := taskCheckpointString(task, "source_result_key"); sourceResultKey != "" && strings.HasPrefix(sourceResultKey, s.tenantObjectPrefix(tenantID)+"tasks/results/") {
		addResultKey(sourceResultKey)
	}
	if task.Type == TaskTypeTenantBackup {
		addResultKey(s.taskResultKey(tenantID, objectBackupID(task)))
		addResultKey(s.taskResultKey(tenantID, "scheduled-"+task.ID))
	}
	if task.Type == TaskTypeTenantRestoreDrill {
		addResultKey(s.taskResultKey(tenantID, task.ID+"-backup"))
		addResultKey(s.backupManifestKey(tenantID, task.ID+"-backup"))
	}
	return resultKeys
}

func (s *TenantStore) planExpiredTaskGroup(
	ctx context.Context,
	tenantID string,
	task Task,
	taskKey string,
	checkpoint *gcCheckpointRunner,
) error {
	keys := make([]string, 0, 5)
	if task.Type == TaskTypeBulkImport {
		sourceKey := stringTaskParam(task.Params, "source_key")
		if sourceKey != "" {
			if err := s.validateImportSourceKey(tenantID, sourceKey); err != nil {
				return err
			}
			keys = append(keys, sourceKey)
		}
	}
	for _, resultKey := range s.expiredTaskResultKeys(tenantID, task) {
		if err := s.validateTenantObjectKey(tenantID, resultKey); err != nil {
			return err
		}
		keys = append(keys, resultKey)
	}
	keys = append(keys, taskKey)
	for _, key := range keys {
		if err := checkpoint.planExistingKeyIgnoringLimit(
			ctx, s.Objects, key,
		); err != nil {
			return err
		}
	}
	// A task group has a small bounded set of attachments. Planning it atomically
	// keeps dry-run cursors monotonic while bounding any budget overshoot.
	if checkpoint.limitReached() {
		checkpoint.pauseAt(taskKey)
	}
	return nil
}
