package storage

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"

	"gitlab.jiagouyun.com/guance/graphdb/internal/backupstore"
)

func (s *TenantStore) tenantObjectBackupTask(ctx context.Context, task Task) (map[string]any, string, error) {
	replicated, hasReplicated := ctx.Value(replicatedBackupKey{}).(replicatedBackupPayload)
	if !hasReplicated && s.Backups == nil {
		return nil, "", fmt.Errorf("object backups are not configured")
	}
	// Protect capture until its descriptor is open. The descriptor survives
	// GC, purge and restore without pinning the tenant during network IO.
	release, err := s.PinReadView(ctx, task.TenantID)
	if err != nil {
		return nil, "", err
	}
	release = sync.OnceFunc(release)
	defer release()
	backupID := objectBackupID(task)
	uri := replicated.BackupKey
	if !hasReplicated {
		uri, err = s.Backups.URI(task.TenantID, backupID)
		if err != nil {
			return nil, "", err
		}
	}
	resultKey := s.taskResultKey(task.TenantID, backupID)
	if err := s.updateTaskActionProgress(ctx, task, "backup_capture", 1, 5, taskActionUpdate{ID: "load_snapshot_metadata", Status: "running"}, map[string]any{
		"remote_backup_id": backupID, "source_result_key": resultKey,
	}); err != nil {
		return nil, "", err
	}
	// The identity is checkpointed before writing. A crash after the file rename
	// reuses that exact capture even if its subsequent checkpoint was not saved.
	record, err := s.loadTenantBackupRecord(ctx, resultKey)
	if errors.Is(err, ErrNotFound) {
		if taskCheckpointBool(task, "snapshot_captured") {
			return nil, "", fmt.Errorf("captured backup file is missing; cannot resume at another version")
		}
		_, record, _, err = s.captureTenantBackup(ctx, task.TenantID)
		if err == nil {
			err = s.putTaskResult(ctx, task.TenantID, backupID, taskResult(record))
		}
	}
	if err != nil {
		return nil, "", err
	}
	if record.TenantID != task.TenantID {
		return nil, "", fmt.Errorf("captured backup tenant mismatch")
	}
	if err := s.updateTaskActionProgress(ctx, task, "backup_captured", 2, 5, taskActionUpdate{ID: "load_snapshot_metadata", Status: "completed", Output: map[string]any{"version": record.Version}}, nil); err != nil {
		return nil, "", err
	}
	if err := s.updateTaskActionProgress(ctx, task, "backup_upload", 3, 5, taskActionUpdate{ID: "write_backup_record", Status: "completed", Output: map[string]any{"result_key": resultKey}}, map[string]any{
		"snapshot_captured": true, "version": record.Version, "backup_key": uri,
	}); err != nil {
		return nil, "", err
	}
	manifest := backupstore.Manifest{Automatic: boolTaskParam(task.Params, "automatic"), TenantID: record.TenantID, BackupID: backupID, Version: record.Version, CreatedAt: record.CreatedAt}
	entities, edges := len(record.Snapshot.Entities), len(record.Snapshot.Edges)
	// The durable file is the upload source; do not retain its decoded graph
	// for the duration of a potentially slow network transfer.
	record = TenantBackupRecord{}
	// Task checkpoints read from the same bounded object store. Write the
	// running checkpoint before taking a read slot for the upload.
	if err := s.updateTaskActionProgress(ctx, task, "backup_upload", 3, 5, taskActionUpdate{ID: "publish_object_backup", Status: "running", Input: map[string]any{"backup_key": uri}}, nil); err != nil {
		return nil, "", err
	}
	source, err := openFileReader(ctx, s.Objects, resultKey)
	if err != nil {
		return nil, "", err
	}
	closeSource := sync.OnceValue(source.Close)
	defer closeSource()
	size, err := source.Seek(0, io.SeekEnd)
	if err != nil {
		return nil, "", errors.Join(err, closeSource())
	}
	release()
	if admission, ok := s.taskAdmissionFromContext(ctx); ok {
		admission.release()
	}
	var entry backupstore.Entry
	if hasReplicated {
		entry = replicated.Entry
		if entry.TenantID != manifest.TenantID || entry.BackupID != manifest.BackupID || entry.Version != manifest.Version {
			err = fmt.Errorf("replicated object backup identity mismatch")
		}
	} else {
		entry, err = s.Backups.Publish(ctx, manifest, io.NewSectionReader(source, 0, size))
	}
	err = errors.Join(err, closeSource())
	if err != nil {
		_ = s.updateTaskActionProgress(context.WithoutCancel(ctx), task, "backup_upload", 3, 5, taskActionUpdate{ID: "publish_object_backup", Err: err}, nil)
		return nil, "", err
	}
	if err := s.updateTaskActionProgress(ctx, task, "backup_done", 5, 5, taskActionUpdate{ID: "publish_object_backup", Status: "completed", Output: map[string]any{"backup_key": entry.BackupKey}}, map[string]any{
		"backup_key": entry.BackupKey, "remote_snapshot_sha256": entry.SHA256,
	}); err != nil {
		return nil, "", err
	}
	var automation map[string]any
	if manifest.Automatic {
		if hasReplicated {
			automation = replicated.Automation
		} else {
			automation, err = s.finishAutomaticBackup(ctx, task, entry)
			if err != nil {
				return nil, "", err
			}
		}
		// The scheduler reclaims the capture only after observing durable task
		// success. Automatic backup results reference the remote manifest.
		resultKey = ""
	}
	return map[string]any{
		"automation": automation,
		"tenant_id":  manifest.TenantID, "version": manifest.Version, "destination": "object",
		"backup_key": entry.BackupKey, "backup_manifest": entry.Manifest,
		"entities": entities, "edges": edges,
	}, resultKey, nil
}

func (s *TenantStore) ListObjectBackups(ctx context.Context, tenantID, cursor string, limit int) (backupstore.Page, error) {
	if err := ValidateTenantID(tenantID); err != nil {
		return backupstore.Page{}, err
	}
	if s.Backups == nil {
		return backupstore.Page{}, fmt.Errorf("object backups are not configured")
	}
	return s.Backups.List(ctx, tenantID, cursor, limit)
}

func (s *TenantStore) loadObjectBackupInput(ctx context.Context, uri string) (tenantBackupInput, error) {
	return s.loadObjectBackupInputForTenant(ctx, uri, "")
}

func (s *TenantStore) loadObjectBackupInputForTenant(ctx context.Context, uri string, requiredSourceTenant string) (tenantBackupInput, error) {
	if s.Backups == nil {
		return tenantBackupInput{}, fmt.Errorf("object backups are not configured")
	}
	uriTenant, _, err := s.Backups.ParseURI(uri)
	if err != nil {
		return tenantBackupInput{}, err
	}
	if requiredSourceTenant != "" && uriTenant != requiredSourceTenant {
		return tenantBackupInput{}, fmt.Errorf("%w: backup source is outside the required tenant scope", ErrInvalidArgument)
	}
	release, err := s.Backups.Pin(uri)
	if err != nil {
		return tenantBackupInput{}, err
	}
	defer release()
	m, err := s.Backups.ReadManifest(ctx, uri)
	if err != nil {
		return tenantBackupInput{}, err
	}
	if requiredSourceTenant != "" && m.TenantID != requiredSourceTenant {
		return tenantBackupInput{}, fmt.Errorf("%w: backup source is outside the required tenant scope", ErrInvalidArgument)
	}
	file, closeFile, err := s.backupStagingFile(ctx)
	if err != nil {
		return tenantBackupInput{}, err
	}
	defer closeFile()
	if err := s.Backups.Download(ctx, m, file); err != nil {
		return tenantBackupInput{}, err
	}
	result, err := decodeParquetTaskResultReader(ctx, file, m.TenantID, m.BackupID)
	if err != nil {
		return tenantBackupInput{}, err
	}
	record, err := tenantBackupRecordFromResult(result)
	if err != nil {
		return tenantBackupInput{}, err
	}
	if record.TenantID != m.TenantID || record.Version != m.Version || !record.CreatedAt.Equal(m.CreatedAt) {
		return tenantBackupInput{}, fmt.Errorf("object backup manifest does not match snapshot")
	}
	return tenantBackupInput{Record: record, ManifestKey: uri, SHA256: m.SHA256, Integrity: BackupIntegrityReport{
		Status: "ok", CheckedAt: mutationTime(ctx), Objects: 1, Bytes: m.Bytes, ManifestKey: uri,
	}}, nil
}

func (s *TenantStore) backupStagingFile(ctx context.Context) (*os.File, func(), error) {
	files := s.localFileStore()
	if files == nil {
		return nil, nil, fmt.Errorf("object restore requires local disk storage")
	}
	release, err := files.beginLifecycleOperation(ctx)
	if err != nil {
		return nil, nil, err
	}
	unlock, err := files.lockDirectoryIO(ctx)
	if err != nil {
		release()
		return nil, nil, err
	}
	defer unlock()
	if err := files.ensureSafeParent(filepath.Join(files.root, ".tmp-backup"), nil); err != nil {
		release()
		return nil, nil, err
	}
	file, err := os.CreateTemp(files.root, ".tmp-backup-*")
	if err != nil {
		release()
		return nil, nil, err
	}
	// An unlinked staging file survives an overwrite of the target tenant and
	// is reclaimed by the OS on cancellation, normal close, or process death.
	if err := os.Remove(file.Name()); err != nil {
		file.Close()
		release()
		return nil, nil, err
	}
	return file, func() { file.Close(); release() }, nil
}
