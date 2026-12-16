package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"path"
	"strings"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

type TenantBackupRecord struct {
	TenantID        string              `json:"tenant_id"`
	Version         int64               `json:"version"`
	CreatedAt       time.Time           `json:"created_at"`
	Metadata        TenantMetadata      `json:"metadata,omitempty"`
	Config          *TenantConfig       `json:"config,omitempty"`
	SourcePolicy    *graph.SourcePolicy `json:"source_policy,omitempty"`
	RelationSchemas []RelationSchema    `json:"relation_schemas,omitempty"`
	Snapshot        graph.Snapshot      `json:"snapshot"`
}

type TenantRestoreReport struct {
	TenantID            string                 `json:"tenant_id"`
	BackupKey           string                 `json:"backup_key"`
	BackupManifestKey   string                 `json:"backup_manifest_key,omitempty"`
	SourceTenantID      string                 `json:"source_tenant_id"`
	Version             int64                  `json:"version"`
	Entities            int                    `json:"entities"`
	Edges               int                    `json:"edges"`
	IndexCatalogVersion int64                  `json:"index_catalog_version,omitempty"`
	DryRun              bool                   `json:"dry_run,omitempty"`
	TargetExists        bool                   `json:"target_exists,omitempty"`
	Overwrote           bool                   `json:"overwrote,omitempty"`
	BackupIntegrity     BackupIntegrityReport  `json:"backup_integrity"`
	RestoreIntegrity    RestoreIntegrityReport `json:"restore_integrity,omitempty"`
	RestoredAt          time.Time              `json:"restored_at"`
}

func (s *TenantStore) tenantBackupTask(ctx context.Context, task Task) (map[string]any, string, error) {
	if stringTaskParam(task.Params, "destination") == "object" {
		return s.tenantObjectBackupTask(ctx, task)
	}
	total := taskProgressTotal(task.Type)
	if summary, resultKey, ok, err := s.resumeTenantBackupTask(ctx, task); err != nil {
		return nil, "", err
	} else if ok {
		_ = s.updateTaskActionProgress(ctx, task, "backup_done", total, total, taskActionUpdate{
			ID:     "validate_backup_manifest",
			Status: "completed",
			Output: map[string]any{"backup_key": resultKey, "backup_manifest_key": summary["backup_manifest_key"], "resumed": true},
			Verification: map[string]any{
				"backup_integrity": "ok",
			},
		}, map[string]any{"phase": "backup_done", "backup_key": resultKey, "backup_manifest_key": summary["backup_manifest_key"], "resumed": true})
		return summary, resultKey, nil
	}
	if err := s.updateTaskActionProgress(ctx, task, "backup_load_snapshot", 1, total, taskActionUpdate{
		ID:     "load_snapshot_metadata",
		Status: "running",
	}, nil); err != nil {
		return nil, "", err
	}
	loaded, record, _, err := s.captureTenantBackup(ctx, task.TenantID)
	if err != nil {
		_ = s.updateTaskActionProgress(context.WithoutCancel(ctx), task, "backup_load_snapshot", 1, total, taskActionUpdate{ID: "load_snapshot_metadata", Err: err}, nil)
		return nil, "", err
	}
	manifest := loaded.Manifest
	if err := s.updateTaskActionProgress(ctx, task, "backup_load_metadata", 2, total, taskActionUpdate{
		ID:     "load_snapshot_metadata",
		Status: "completed",
		Output: map[string]any{
			"version":              manifest.Version,
			"snapshot_key":         manifest.SnapshotKey,
			"snapshot_catalog_key": manifest.SnapshotCatalogKey,
			"entities":             len(record.Snapshot.Entities),
			"edges":                len(record.Snapshot.Edges),
		},
	}, map[string]any{"phase": "backup_load_metadata", "version": manifest.Version, "source_manifest_version": manifest.Version, "source_snapshot_key": manifest.SnapshotKey, "source_snapshot_catalog_key": manifest.SnapshotCatalogKey}); err != nil {
		return nil, "", err
	}
	resultKey := s.taskResultKey(task.TenantID, task.ID)
	backupRecordReady := false
	if checkpointKey := taskCheckpointString(s.taskStateOrLocal(ctx, task), "backup_key"); checkpointKey != "" {
		if loaded, err := s.loadTenantBackupRecord(ctx, checkpointKey); err == nil && loaded.TenantID == task.TenantID && loaded.Version == manifest.Version {
			record = loaded
			resultKey = checkpointKey
			backupRecordReady = true
			if err := s.updateTaskActionProgress(ctx, task, "backup_result_written", 3, total, taskActionUpdate{
				ID:     "write_backup_record",
				Status: "completed",
				Output: map[string]any{"backup_key": resultKey, "version": record.Version, "resumed": true},
				Verification: map[string]any{
					"record_readable": true,
				},
			}, map[string]any{"phase": "backup_result_written", "version": record.Version, "backup_key": resultKey}); err != nil {
				return nil, "", err
			}
		}
	}
	if !backupRecordReady {
		if err := s.updateTaskActionProgress(ctx, task, "backup_write_result", 3, total, taskActionUpdate{
			ID:     "write_backup_record",
			Status: "running",
			Input:  map[string]any{"backup_key": resultKey, "version": manifest.Version},
		}, map[string]any{"phase": "backup_write_result", "version": manifest.Version, "backup_key": resultKey}); err != nil {
			return nil, "", err
		}
		if err := s.putTaskResult(ctx, task.TenantID, task.ID, taskResult(record)); err != nil {
			_ = s.updateTaskActionProgress(context.WithoutCancel(ctx), task, "backup_write_result", 3, total, taskActionUpdate{ID: "write_backup_record", Err: err}, nil)
			return nil, "", err
		}
		if err := s.updateTaskActionProgress(ctx, task, "backup_result_written", 3, total, taskActionUpdate{
			ID:     "write_backup_record",
			Status: "completed",
			Output: map[string]any{"backup_key": resultKey, "version": manifest.Version},
			Verification: map[string]any{
				"record_readable": true,
			},
		}, map[string]any{"phase": "backup_result_written", "version": manifest.Version, "backup_key": resultKey}); err != nil {
			return nil, "", err
		}
	}
	if err := s.updateTaskActionProgress(ctx, task, "backup_write_manifest", 4, total, taskActionUpdate{
		ID:     "write_backup_manifest",
		Status: "running",
		Input:  map[string]any{"backup_key": resultKey, "version": record.Version},
	}, map[string]any{"phase": "backup_write_manifest", "version": record.Version, "backup_key": resultKey}); err != nil {
		return nil, "", err
	}
	backupManifestKey := taskCheckpointString(s.taskStateOrLocal(ctx, task), "backup_manifest_key")
	var backupManifest TenantBackupManifest
	if backupManifestKey != "" {
		backupManifest, err = s.loadBackupManifest(ctx, backupManifestKey)
		if err != nil {
			backupManifestKey = ""
		}
	}
	if backupManifestKey == "" {
		backupManifest, err = s.buildBackupManifest(
			ctx, task.TenantID, task.ID, record, resultKey,
		)
		if err != nil {
			_ = s.updateTaskActionProgress(context.WithoutCancel(ctx), task, "backup_write_manifest", 4, total, taskActionUpdate{ID: "write_backup_manifest", Err: err}, nil)
			return nil, "", err
		}
		backupManifestKey, err = s.putBackupManifest(ctx, task.TenantID, task.ID, backupManifest)
		if err != nil {
			_ = s.updateTaskActionProgress(context.WithoutCancel(ctx), task, "backup_write_manifest", 4, total, taskActionUpdate{ID: "write_backup_manifest", Err: err}, nil)
			return nil, "", err
		}
	}
	if err := s.updateTaskActionProgress(ctx, task, "backup_manifest_written", 4, total, taskActionUpdate{
		ID:     "write_backup_manifest",
		Status: "completed",
		Output: map[string]any{"backup_manifest_key": backupManifestKey, "objects": backupManifest.Stats.ObjectCount, "bytes": backupManifest.Stats.TotalBytes},
		Verification: map[string]any{
			"manifest_readable": true,
		},
	}, map[string]any{"phase": "backup_manifest_written", "version": record.Version, "backup_key": resultKey, "backup_manifest_key": backupManifestKey}); err != nil {
		return nil, "", err
	}
	integrity := s.validateBackupManifest(ctx, backupManifest)
	if integrity.Status != "ok" {
		_ = s.updateTaskActionProgress(context.WithoutCancel(ctx), task, "backup_validate_manifest", 4, total, taskActionUpdate{
			ID:     "validate_backup_manifest",
			Status: "failed",
			Verification: map[string]any{
				"backup_integrity": integrity.Status,
				"issues":           len(integrity.Issues),
			},
		}, nil)
		return nil, "", fmt.Errorf("backup integrity failed: %s", strings.Join(integrity.Issues, "; "))
	}
	_ = s.updateTaskActionProgress(ctx, task, "backup_done", total, total, taskActionUpdate{
		ID:     "validate_backup_manifest",
		Status: "completed",
		Output: map[string]any{"backup_manifest_key": backupManifestKey, "objects": integrity.Objects, "bytes": integrity.Bytes},
		Verification: map[string]any{
			"backup_integrity": integrity.Status,
		},
	}, map[string]any{"phase": "backup_done", "version": record.Version, "backup_key": resultKey, "backup_manifest_key": backupManifestKey, "integrity_status": integrity.Status})
	return tenantBackupTaskSummary(record, resultKey, backupManifestKey, integrity, backupManifest.Stats, false), resultKey, nil
}

func (s *TenantStore) resumeTenantBackupTask(ctx context.Context, task Task) (map[string]any, string, bool, error) {
	resultKey := taskCheckpointString(task, "backup_key")
	manifestKey := taskCheckpointString(task, "backup_manifest_key")
	if resultKey == "" || manifestKey == "" {
		return nil, "", false, nil
	}
	// Strictly validate that resumed backup keys belong to task.TenantID to prevent cross-tenant disclosure.
	if manifestTenant, _, ok := s.backupManifestIdentityFromKey(manifestKey); !ok || manifestTenant != task.TenantID {
		return nil, "", false, fmt.Errorf("%w: backup manifest checkpoint key is outside tenant scope", ErrInvalidArgument)
	}
	if resultTenant, _, ok := s.taskResultIdentityFromKey(resultKey); !ok || resultTenant != task.TenantID {
		return nil, "", false, fmt.Errorf("%w: backup result checkpoint key is outside tenant scope", ErrInvalidArgument)
	}
	manifest, err := s.loadBackupManifest(ctx, manifestKey)
	if errors.Is(err, ErrNotFound) {
		return nil, "", false, nil
	}
	if err != nil {
		return nil, "", false, err
	}
	if manifest.TenantID != task.TenantID {
		return nil, "", false, fmt.Errorf("%w: backup manifest tenant mismatch", ErrInvalidArgument)
	}
	integrity := s.validateBackupManifest(ctx, manifest)
	if integrity.Status != "ok" {
		return nil, "", false, fmt.Errorf("backup integrity failed: %s", strings.Join(integrity.Issues, "; "))
	}
	record, err := s.loadTenantBackupRecord(ctx, resultKey)
	if errors.Is(err, ErrNotFound) {
		return nil, "", false, nil
	}
	if err != nil {
		return nil, "", false, err
	}
	if record.TenantID != task.TenantID {
		return nil, "", false, fmt.Errorf("%w: backup record tenant mismatch", ErrInvalidArgument)
	}
	return tenantBackupTaskSummary(record, resultKey, manifestKey, integrity, manifest.Stats, true), resultKey, true, nil
}

func tenantBackupTaskSummary(record TenantBackupRecord, resultKey string, manifestKey string, integrity BackupIntegrityReport, stats BackupManifestStats, resumed bool) map[string]any {
	out := map[string]any{
		"tenant_id":             record.TenantID,
		"version":               record.Version,
		"entities":              len(record.Snapshot.Entities),
		"edges":                 len(record.Snapshot.Edges),
		"has_config":            record.Config != nil,
		"has_policy":            record.SourcePolicy != nil,
		"relation_schemas":      len(record.RelationSchemas),
		"result_key":            resultKey,
		"backup_key":            resultKey,
		"backup_manifest_key":   manifestKey,
		"backup_created":        record.CreatedAt,
		"backup_integrity":      integrity,
		"backup_manifest_stats": stats,
	}
	if resumed {
		out["resumed"] = true
	}
	return out
}

func (s *TenantStore) restoreSnapshotMatches(ctx context.Context, tenantID string, version int64) bool {
	manifest, err := s.CurrentManifest(ctx, tenantID)
	if err != nil {
		return false
	}
	return manifest.Version == version && manifest.SnapshotVersion == version && manifest.SnapshotCatalogKey != ""
}

func (s *TenantStore) tenantRestoreTask(ctx context.Context, task Task) (TenantRestoreReport, error) {
	total := taskProgressTotal(task.Type)
	backupKey := stringTaskParam(task.Params, "backup_key")
	if err := s.updateTaskActionProgress(ctx, task, "restore_load_backup", 1, total, taskActionUpdate{
		ID:     "load_backup",
		Status: "running",
		Input:  map[string]any{"backup_key": backupKey},
	}, map[string]any{"phase": "restore_load_backup", "backup_key": backupKey}); err != nil {
		return TenantRestoreReport{}, err
	}
	input, err := s.loadTenantBackupInputForTenant(ctx, backupKey, requiredTenantRestoreSource(task))
	if err != nil {
		_ = s.updateTaskActionProgress(context.WithoutCancel(ctx), task, "restore_load_backup", 1, total, taskActionUpdate{ID: "load_backup", Err: err}, nil)
		return TenantRestoreReport{}, err
	}
	if err := validateTenantRestoreSource(task, input.Record); err != nil {
		return TenantRestoreReport{}, err
	}
	if input.SHA256 != "" {
		if previous := taskCheckpointString(task, "remote_snapshot_sha256"); previous != "" && previous != input.SHA256 {
			return TenantRestoreReport{}, fmt.Errorf("remote snapshot changed since this restore started")
		}
		if err := s.updateTaskProgress(ctx, task, "restore_backup_verified", 1, total, map[string]any{"remote_snapshot_sha256": input.SHA256}); err != nil {
			return TenantRestoreReport{}, err
		}
	}
	if err := s.updateTaskActionProgress(ctx, task, "restore_backup_loaded", 1, total, taskActionUpdate{
		ID:     "load_backup",
		Status: "completed",
		Output: map[string]any{"backup_key": backupKey, "backup_manifest_key": input.ManifestKey, "source_tenant_id": input.Record.TenantID, "version": input.Record.Version},
		Verification: map[string]any{
			"backup_integrity": input.Integrity.Status,
		},
	}, map[string]any{"phase": "restore_backup_loaded", "backup_key": backupKey, "backup_manifest_key": input.ManifestKey, "source_tenant_id": input.Record.TenantID, "version": input.Record.Version}); err != nil {
		return TenantRestoreReport{}, err
	}
	return s.restoreTenantBackupInputTask(ctx, task, backupKey, input)
}

func (s *TenantStore) restoreTenantBackupInputTask(ctx context.Context, task Task, backupKey string, input tenantBackupInput) (TenantRestoreReport, error) {
	if err := validateTenantRestoreSource(task, input.Record); err != nil {
		return TenantRestoreReport{}, err
	}
	dryRun := boolTaskParam(task.Params, "dry_run")
	if !dryRun {
		// Pause and drain local ingest BEFORE taking the exclusive read-view gate,
		// matching PurgeTenant's lock order so overwrite restore cannot ABBA-deadlock
		// with an in-flight ingest flush calling PinReadView.
		resumeIngest, err := s.pauseLocalIngest(ctx, task.TenantID)
		if err != nil {
			return TenantRestoreReport{}, err
		}
		defer resumeIngest()
	}
	ctx = s.initializingTenant(ctx, task.TenantID)
	releaseViews, viewErr := s.lockReadViews(ctx, task.TenantID, true)
	if viewErr != nil {
		return TenantRestoreReport{}, viewErr
	}
	defer releaseViews()
	total := taskProgressTotal(task.Type)
	overwrite := boolTaskParam(task.Params, "overwrite")
	record := input.Record
	if err := ValidateTenantID(task.TenantID); err != nil {
		return TenantRestoreReport{}, err
	}
	exists, err := s.tenantRestoreDataExists(ctx, task.TenantID)
	if err != nil {
		return TenantRestoreReport{}, err
	}
	baseReport := TenantRestoreReport{
		TenantID:          task.TenantID,
		BackupKey:         backupKey,
		BackupManifestKey: input.ManifestKey,
		SourceTenantID:    record.TenantID,
		Version:           record.Version,
		Entities:          len(record.Snapshot.Entities),
		Edges:             len(record.Snapshot.Edges),
		DryRun:            dryRun,
		TargetExists:      exists,
		BackupIntegrity:   input.Integrity,
		RestoredAt:        mutationTime(ctx),
	}
	if dryRun {
		_ = s.updateTaskActionProgress(ctx, task, "restore_dry_run_done", total, total, taskActionUpdate{
			ID:     "dry_run",
			Status: "completed",
			Output: map[string]any{"target_exists": exists, "version": record.Version},
			Verification: map[string]any{
				"backup_integrity": input.Integrity.Status,
			},
		}, map[string]any{"phase": "restore_dry_run_done", "backup_key": backupKey, "backup_integrity": input.Integrity.Status, "target_exists": exists})
		return baseReport, nil
	}
	if input.Integrity.Status == "error" {
		return TenantRestoreReport{}, fmt.Errorf("backup integrity failed: %s", strings.Join(input.Integrity.Issues, "; "))
	}
	_, restoreDataHash, err := prepareTenantRestoreContext(
		record, task.TenantID,
	)
	if err != nil {
		return TenantRestoreReport{}, fmt.Errorf("invalid backup restore input: %w", err)
	}
	snapshotWritten := s.restoreSnapshotCanResume(ctx, task, backupKey, record)
	if exists && !snapshotWritten {
		if !overwrite {
			return TenantRestoreReport{}, fmt.Errorf("%w: target tenant %q already exists", ErrConflict, task.TenantID)
		}
		if !taskCheckpointBool(task, "purged_existing") {
			if err := s.updateTaskActionProgress(ctx, task, "restore_purge_existing", 2, total, taskActionUpdate{
				ID:     "purge_existing",
				Status: "running",
				Input:  map[string]any{"tenant_id": task.TenantID},
			}, map[string]any{"phase": "restore_purge_existing", "backup_key": backupKey}); err != nil {
				return TenantRestoreReport{}, err
			}
			pending := initializingMetadata(restoredTenantMetadata(record.Metadata, task.TenantID, mutationTime(ctx)), "restore")
			ctx = context.WithValue(ctx, retainedRestoreMetadataKey{s, task.TenantID}, pending)
			purge, err := s.purgeTenantWithViewsLocked(ctx, task.TenantID, true)
			if err != nil {
				_ = s.updateTaskActionProgress(context.WithoutCancel(ctx), task, "restore_purge_existing", 2, total, taskActionUpdate{ID: "purge_existing", Err: err}, nil)
				return TenantRestoreReport{}, err
			}
			s.indexGCCandidates.discardTenant(task.TenantID)
			boundCtx, err := s.prepareCreateAndBindWriterFence(ctx, task.TenantID)
			if err != nil {
				return TenantRestoreReport{}, err
			}
			ctx = boundCtx

			if err := s.updateTaskActionProgress(ctx, task, "restore_purge_done", 2, total, taskActionUpdate{
				ID:     "purge_existing",
				Status: "completed",
				Output: map[string]any{"deleted": purge.Deleted},
			}, map[string]any{"phase": "restore_purge_done", "backup_key": backupKey, "purged_existing": true}); err != nil {
				return TenantRestoreReport{}, err
			}
		}
	}
	snapshot := record.Snapshot
	manifest := Manifest{
		TenantID:        task.TenantID,
		Version:         snapshot.Version,
		SnapshotVersion: snapshot.Version,
		DataHash:        restoreDataHash,
	}
	rewroteSnapshot := !snapshotWritten
	if !snapshotWritten {
		if err := s.updateTaskActionProgress(ctx, task, "restore_write_snapshot", 3, total, taskActionUpdate{
			ID:     "write_snapshot",
			Status: "running",
			Input:  map[string]any{"source_tenant_id": record.TenantID, "version": record.Version, "entities": len(snapshot.Entities), "edges": len(snapshot.Edges)},
		}, map[string]any{"phase": "restore_write_snapshot", "backup_key": backupKey, "source_tenant_id": record.TenantID, "version": record.Version}); err != nil {
			return TenantRestoreReport{}, err
		}

		unlock, err := s.lockTenantMaintenance(ctx, task.TenantID)
		if err != nil {
			return TenantRestoreReport{}, err
		}
		boundCtx, err := s.acquireAndBindWriterFence(ctx, task.TenantID)
		if err != nil {
			unlock()
			return TenantRestoreReport{}, err
		}
		ctx = boundCtx
		pending := initializingMetadata(restoredTenantMetadata(record.Metadata, task.TenantID, mutationTime(ctx)), "restore")
		if err := s.putTenantMetadata(withTenantMetadataOperation(ctx, "restore"), task.TenantID, pending); err != nil {
			unlock()
			return TenantRestoreReport{}, err
		}

		manifest, err = s.stageRestoreSnapshot(ctx, task.TenantID, snapshot, restoreDataHash)
		if err != nil {
			unlock()
			return TenantRestoreReport{}, err
		}
		currentMeta := ObjectMeta{}

		// The verified restore has deliberately written its snapshot before
		// publishing the new tenant head.
		_, currentMeta, err = s.readManifest(ctx, task.TenantID, true)

		if err != nil {
			unlock()
			return TenantRestoreReport{}, err
		}
		if _, err := s.putManifestMeta(ctx, task.TenantID, manifest, currentMeta); err != nil {
			unlock()
			return TenantRestoreReport{}, err
		}
		unlock()

		if err := s.updateTaskActionProgress(ctx, task, "restore_snapshot_done", 3, total, taskActionUpdate{
			ID:     "write_snapshot",
			Status: "completed",
			Output: map[string]any{"version": manifest.Version, "snapshot_key": manifest.SnapshotKey, "snapshot_catalog_key": manifest.SnapshotCatalogKey},
			Verification: map[string]any{
				"snapshot_matches": s.restoreSnapshotMatches(ctx, task.TenantID, record.Version),
			},
		}, map[string]any{"phase": "restore_snapshot_done", "backup_key": backupKey, "version": manifest.Version, "snapshot_key": manifest.SnapshotKey, "snapshot_catalog_key": manifest.SnapshotCatalogKey, "snapshot_written": true, "write_context_written": false, "metadata_written": false, "indexes_rebuilt": false}); err != nil {
			return TenantRestoreReport{}, err
		}
	} else {
		current, err := s.CurrentManifest(ctx, task.TenantID)
		if err != nil {
			return TenantRestoreReport{}, err
		}
		manifest = current

		if err := s.updateTaskActionProgress(ctx, task, "restore_snapshot_done", 3, total, taskActionUpdate{
			ID:     "write_snapshot",
			Status: "completed",
			Output: map[string]any{"version": manifest.Version, "snapshot_key": manifest.SnapshotKey, "snapshot_catalog_key": manifest.SnapshotCatalogKey, "resumed": true},
			Verification: map[string]any{
				"snapshot_matches": true,
			},
		}, map[string]any{"phase": "restore_snapshot_done", "backup_key": backupKey, "version": manifest.Version, "snapshot_key": manifest.SnapshotKey, "snapshot_catalog_key": manifest.SnapshotCatalogKey, "snapshot_written": true, "resumed": true}); err != nil {
			return TenantRestoreReport{}, err
		}
	}

	// Write auxiliary lifecycle context (config, source policy, relation schemas)
	// while keeping metadata.parquet in Status=initializing so live traffic cannot
	// write to the tenant until index rebuild AND restore integrity verification pass.
	if rewroteSnapshot || (!taskCheckpointBool(task, "write_context_written") && !taskCheckpointBool(task, "metadata_written")) {
		if err := s.updateTaskActionProgress(ctx, task, "restore_write_metadata", 4, total, taskActionUpdate{
			ID:     "write_metadata",
			Status: "running",
			Input:  map[string]any{"tenant_id": task.TenantID, "has_config": record.Config != nil, "has_policy": record.SourcePolicy != nil, "relation_schemas": len(record.RelationSchemas)},
		}, map[string]any{"phase": "restore_write_metadata", "backup_key": backupKey, "version": manifest.Version}); err != nil {
			return TenantRestoreReport{}, err
		}
		if err := s.putLocalLifecycleWriteContext(
			ctx, task.TenantID, record, manifest.Version,
		); err != nil {
			return TenantRestoreReport{}, err
		}
		if err := s.updateTaskActionProgress(ctx, task, "restore_metadata_done", 4, total, taskActionUpdate{
			ID:     "write_metadata",
			Status: "completed",
			Output: map[string]any{"tenant_id": task.TenantID, "has_config": record.Config != nil, "has_policy": record.SourcePolicy != nil, "relation_schemas": len(record.RelationSchemas)},
			Verification: map[string]any{
				"write_context_written": true,
			},
		}, map[string]any{"phase": "restore_metadata_done", "backup_key": backupKey, "version": manifest.Version, "write_context_written": true}); err != nil {
			return TenantRestoreReport{}, err
		}
	}
	var catalogIndex IndexCatalog
	// Version zero is a valid empty graph, so the zero value is not proof of a catalog.
	catalogReady := false
	if !rewroteSnapshot && taskCheckpointBool(task, "indexes_rebuilt") {
		if catalog, err := s.GetIndexCatalog(ctx, task.TenantID); err == nil && catalog.Version == manifest.Version {
			catalogIndex = catalog
			catalogReady = true
		}
	}
	if !catalogReady {
		if err := s.updateTaskActionProgress(ctx, task, "restore_rebuild_indexes", 5, total, taskActionUpdate{
			ID:     "rebuild_indexes",
			Status: "running",
			Input:  map[string]any{"version": manifest.Version},
		}, map[string]any{"phase": "restore_rebuild_indexes", "backup_key": backupKey, "version": manifest.Version}); err != nil {
			return TenantRestoreReport{}, err
		}
		var err error
		catalogIndex, err = s.rebuildIndexesWithView(ctx, task.TenantID)
		if err != nil {
			_ = s.updateTaskActionProgress(context.WithoutCancel(ctx), task, "restore_rebuild_indexes", 5, total, taskActionUpdate{ID: "rebuild_indexes", Err: err}, nil)
			return TenantRestoreReport{}, err
		}
		if err := s.updateTaskActionProgress(ctx, task, "restore_indexes_done", 6, total, taskActionUpdate{
			ID:     "rebuild_indexes",
			Status: "completed",
			Output: map[string]any{"index_catalog_version": catalogIndex.Version},
			Verification: map[string]any{
				"catalog_version": catalogIndex.Version,
			},
		}, map[string]any{"phase": "restore_indexes_done", "backup_key": backupKey, "version": manifest.Version, "index_catalog_version": catalogIndex.Version, "indexes_rebuilt": true}); err != nil {
			return TenantRestoreReport{}, err
		}
	} else {
		_ = s.updateTaskActionProgress(ctx, task, "restore_indexes_done", 6, total, taskActionUpdate{
			ID:     "rebuild_indexes",
			Status: "completed",
			Output: map[string]any{"index_catalog_version": catalogIndex.Version, "resumed": true},
			Verification: map[string]any{
				"catalog_version": catalogIndex.Version,
			},
		}, map[string]any{"phase": "restore_indexes_done", "backup_key": backupKey, "version": manifest.Version, "index_catalog_version": catalogIndex.Version, "indexes_rebuilt": true})
	}
	restoreIntegrity := s.restoreIntegrityReport(ctx, task.TenantID)
	baseReport.Version = manifest.Version
	baseReport.IndexCatalogVersion = catalogIndex.Version
	baseReport.Overwrote = exists
	baseReport.RestoreIntegrity = restoreIntegrity
	baseReport.RestoredAt = mutationTime(ctx)
	if integrityErr := restoreIntegrityError(restoreIntegrity); integrityErr != nil {
		_ = s.updateTaskActionProgress(
			context.WithoutCancel(ctx),
			task,
			"restore_verify_failed",
			total-1,
			total,
			taskActionUpdate{
				ID:     "verify_restore",
				Err:    integrityErr,
				Output: map[string]any{"version": manifest.Version, "index_catalog_version": catalogIndex.Version},
				Verification: map[string]any{
					"restore_integrity": restoreIntegrity.Status,
					"issues":            len(restoreIntegrity.Issues),
				},
			},
			map[string]any{"phase": "restore_verify_failed", "backup_key": backupKey, "version": manifest.Version, "index_catalog_version": catalogIndex.Version, "restore_integrity": restoreIntegrity.Status},
		)
		return baseReport, integrityErr
	}
	// Final atomic activation: promote tenant from initializing -> active and register
	// ONLY after snapshot, context, index rebuild, and restore integrity all succeed.
	curMeta, hasCurMeta, _, metaErr := s.getTenantMetadataWithMetaFresh(ctx, task.TenantID)
	if metaErr != nil {
		return baseReport, metaErr
	}
	if rewroteSnapshot || !hasCurMeta || curMeta.Status == TenantStatusInitializing || !taskCheckpointBool(task, "metadata_written") {
		metadata := restoredTenantMetadata(record.Metadata, task.TenantID, mutationTime(ctx))
		if err := s.putTenantMetadata(withTenantMetadataOperation(ctx, "restore"), task.TenantID, metadata); err != nil {
			return baseReport, err
		}
		if err := s.addTenantToRegistry(ctx, task.TenantID); err != nil {
			return baseReport, err
		}
	}
	_ = s.updateTaskActionProgress(ctx, task, "restore_done", total, total, taskActionUpdate{
		ID:     "verify_restore",
		Status: "completed",
		Output: map[string]any{"version": manifest.Version, "index_catalog_version": catalogIndex.Version},
		Verification: map[string]any{
			"restore_integrity": restoreIntegrity.Status,
			"issues":            len(restoreIntegrity.Issues),
		},
	}, map[string]any{"phase": "restore_done", "backup_key": backupKey, "version": manifest.Version, "index_catalog_version": catalogIndex.Version, "restore_integrity": restoreIntegrity.Status, "metadata_written": true})
	return baseReport, nil
}

type tenantBackupInput struct {
	Record      TenantBackupRecord
	ManifestKey string
	Integrity   BackupIntegrityReport
	SHA256      string
}

func (s *TenantStore) loadTenantBackupInput(ctx context.Context, backupKey string) (tenantBackupInput, error) {
	return s.loadTenantBackupInputForTenant(ctx, backupKey, "")
}

func (s *TenantStore) loadTenantBackupInputForTenant(ctx context.Context, backupKey string, requiredSourceTenant string) (tenantBackupInput, error) {
	if strings.HasPrefix(backupKey, "s3://") {
		return s.loadObjectBackupInputForTenant(ctx, backupKey, requiredSourceTenant)
	}
	if manifestTenant, _, ok := s.backupManifestIdentityFromKey(backupKey); ok {
		if requiredSourceTenant != "" && manifestTenant != requiredSourceTenant {
			return tenantBackupInput{}, fmt.Errorf("%w: backup source is outside the required tenant scope", ErrInvalidArgument)
		}
		manifest, err := s.loadBackupManifest(ctx, backupKey)
		if err != nil {
			return tenantBackupInput{}, err
		}
		if requiredSourceTenant != "" && manifest.TenantID != requiredSourceTenant {
			return tenantBackupInput{}, fmt.Errorf("%w: backup source is outside the required tenant scope", ErrInvalidArgument)
		}
		integrity := s.validateBackupManifest(ctx, manifest)
		record, err := s.loadTenantBackupRecord(ctx, manifest.BackupRecordKey)
		if err != nil {
			return tenantBackupInput{}, err
		}
		if record.Version != manifest.Version || record.TenantID != manifest.TenantID {
			return tenantBackupInput{}, fmt.Errorf("backup manifest does not match backup record")
		}
		return tenantBackupInput{Record: record, ManifestKey: backupKey, Integrity: integrity}, nil
	}
	if keyTenant, _, ok := s.taskResultIdentityFromKey(backupKey); ok {
		if requiredSourceTenant != "" && keyTenant != requiredSourceTenant {
			return tenantBackupInput{}, fmt.Errorf("%w: backup source is outside the required tenant scope", ErrInvalidArgument)
		}
	}
	record, err := s.loadTenantBackupRecord(ctx, backupKey)
	if err != nil {
		return tenantBackupInput{}, err
	}
	if requiredSourceTenant != "" && record.TenantID != requiredSourceTenant {
		return tenantBackupInput{}, fmt.Errorf("%w: backup source is outside the required tenant scope", ErrInvalidArgument)
	}
	return tenantBackupInput{
		Record: record,
		Integrity: BackupIntegrityReport{
			Status:      "legacy",
			CheckedAt:   mutationTime(ctx),
			Objects:     1,
			ManifestKey: "",
			Issues:      []string{"backup manifest is missing; restored from legacy backup record only"},
		},
	}, nil
}

func (s *TenantStore) loadTenantBackupRecord(ctx context.Context, backupKey string) (TenantBackupRecord, error) {
	tenantID, _, ok := s.taskResultIdentityFromKey(backupKey)
	if !ok {
		return TenantBackupRecord{}, fmt.Errorf("%w: invalid tenant backup key", ErrInvalidArgument)
	}
	result, found, err := s.loadTaskResultByKey(ctx, backupKey)
	if err != nil {
		return TenantBackupRecord{}, err
	}
	if !found {
		return TenantBackupRecord{}, ErrNotFound
	}
	record, err := tenantBackupRecordFromResult(result)
	if err == nil && record.TenantID != tenantID {
		return TenantBackupRecord{}, fmt.Errorf("%w: backup key and record tenant mismatch", ErrInvalidArgument)
	}
	return record, err
}

func requiredTenantRestoreSource(task Task) string {
	return requiredTenantRestoreSourceFromParams(task.TenantID, task.Params)
}

func requiredTenantRestoreSourceFromParams(tenantID string, params map[string]any) string {
	source := stringTaskParam(params, "required_source_tenant")
	if source == "" {
		return tenantID
	}
	return source
}

func validateTenantRestoreSource(task Task, record TenantBackupRecord) error {
	source := requiredTenantRestoreSource(task)
	if record.TenantID != source {
		return fmt.Errorf("%w: backup source is outside the required tenant scope", ErrInvalidArgument)
	}
	return nil
}

func tenantBackupRecordFromResult(result map[string]any) (TenantBackupRecord, error) {
	var record TenantBackupRecord
	payload, err := json.Marshal(result)
	if err != nil {
		return TenantBackupRecord{}, err
	}
	if err := json.Unmarshal(payload, &record); err != nil {
		return TenantBackupRecord{}, err
	}
	if record.TenantID == "" || record.Snapshot.Version != record.Version {
		return TenantBackupRecord{}, fmt.Errorf("invalid tenant backup record")
	}
	return record, nil
}

func restoredTenantMetadata(metadata TenantMetadata, tenantID string, at ...time.Time) TenantMetadata {
	now := artifactTime(at)
	metadata.TenantID = tenantID
	metadata.Status = TenantStatusActive
	metadata.DisabledAt = time.Time{}
	metadata.DeletedAt = time.Time{}
	metadata.CreatedAt = firstTime(metadata.CreatedAt, now)
	metadata.UpdatedAt = now
	return metadata
}

func (s *TenantStore) taskResultIdentityFromKey(key string) (string, string, bool) {
	prefix := path.Join(s.Prefix, "tenants") + "/"
	if !strings.HasPrefix(key, prefix) {
		return "", "", false
	}
	rest := strings.TrimPrefix(key, prefix)
	tenantID, tail, ok := strings.Cut(rest, "/tasks/results/")
	if !ok || ValidateTenantID(tenantID) != nil {
		return "", "", false
	}
	name := path.Base(tail)
	if !strings.HasSuffix(name, ".parquet") {
		return "", "", false
	}
	taskID, err := url.PathUnescape(strings.TrimSuffix(name, ".parquet"))
	if err != nil || taskID == "" {
		return "", "", false
	}
	return tenantID, taskID, true
}

func (s *TenantStore) tenantRestoreDataExists(ctx context.Context, tenantID string) (bool, error) {
	return s.tenantDataExists(ctx, tenantID)
}

// The caller publishes the staged snapshot with its own manifest precondition.
func (s *TenantStore) stageRestoreSnapshot(ctx context.Context, tenantID string, snapshot graph.Snapshot, dataHash string) (Manifest, error) {
	catalog, err := s.putShardedSnapshot(ctx, tenantID, snapshot)
	if err != nil {
		return Manifest{}, err
	}
	snapshotKey := s.snapshotKey(tenantID, snapshot.Version)
	snapshotRecord := snapshotRecord{LayoutVersion: CurrentObjectLayoutVersion, TenantID: tenantID, Snapshot: snapshot}
	if err := s.putSnapshotRecordIfAbsentOrEquivalent(ctx, snapshotKey, snapshotRecord); err != nil {
		return Manifest{}, err
	}
	return Manifest{
		LayoutVersion:      CurrentObjectLayoutVersion,
		TenantID:           tenantID,
		Version:            snapshot.Version,
		SnapshotKey:        snapshotKey,
		SnapshotCatalogKey: catalog.Key,
		SnapshotVersion:    snapshot.Version,
		DataHash:           dataHash,
		UpdatedAt:          mutationTime(ctx),
	}, nil
}
