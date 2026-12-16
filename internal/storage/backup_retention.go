package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/backupstore"
)

func (s *TenantStore) finishAutomaticBackup(ctx context.Context, task Task, entry backupstore.Entry) (map[string]any, error) {
	result := map[string]any{}
	if boolTaskParam(task.Params, "restore_drill") {
		report, err := s.automaticBackupDrill(ctx, task, entry)
		if err != nil {
			return nil, fmt.Errorf("automatic restore drill: %w", err)
		}
		if !report.Recoverable {
			return nil, fmt.Errorf("automatic restore drill did not establish recoverability: %s", report.Proof.Message)
		}
		result["restore_drill"] = report
	} else {
		verified, err := s.Backups.Verify(ctx, entry.BackupKey)
		if err != nil {
			return nil, fmt.Errorf("verify uploaded backup: %w", err)
		}
		if !entry.Equal(backupstore.Entry{Manifest: verified, BackupKey: entry.BackupKey}) {
			return nil, fmt.Errorf("uploaded backup changed before verification")
		}
	}
	// Restore input already verifies the entire download; do not transfer it twice.
	result["verified_at"] = mutationTime(ctx)
	deleted, err := s.retainObjectBackups(ctx, task, entry)
	if err != nil {
		return nil, err
	}
	result["retention_deleted"] = deleted
	return result, nil
}

func (s *TenantStore) automaticBackupDrill(ctx context.Context, task Task, entry backupstore.Entry) (TenantRestoreDrillReport, error) {
	if !acquireTaskSlot(ctx, s.taskResidentSlots) {
		return TenantRestoreDrillReport{}, ctx.Err()
	}
	defer releaseTaskSlot(s.taskResidentSlots)
	if admission, ok := s.taskAdmissionFromContext(ctx); ok {
		if !admission.acquire(ctx) {
			return TenantRestoreDrillReport{}, ctx.Err()
		}
		defer admission.release()
	}
	task.Params = map[string]any{"backup_key": entry.BackupKey, "cleanup": true, "automatic": true, "target_tenant_id": "backup-verification"}
	task.Checkpoint = mergeTaskMap(task.Checkpoint, map[string]any{"remote_snapshot_sha256": entry.SHA256})
	return s.tenantRestoreDrillTask(ctx, task)
}

type automaticBackupRepository interface {
	List(ctx context.Context, tenant, cursor string, limit int) (backupstore.Page, error)
	DeleteAutomatic(ctx context.Context, entry backupstore.Entry) error
	ResumeAutomaticDeletion(ctx context.Context, entry backupstore.Entry) error
}

func (s *TenantStore) retainObjectBackups(ctx context.Context, task Task, verified backupstore.Entry) (int, error) {
	return s.retainAutomaticBackups(ctx, task, verified, s.Backups)
}

// Collect the oldest bounded prefix before deleting anything. In ascending
// order, entry i has exactly total-i-1 newer entries. One extra slot covers
// the verified capture when it is itself among the oldest candidates.
const backupDeletionLimit = 100

func (s *TenantStore) retainAutomaticBackups(ctx context.Context, task Task, verified backupstore.Entry, repo automaticBackupRepository) (int, error) {
	keep := intTaskParam(task.Params, "keep_count")
	age := int64TaskParam(task.Params, "max_age_seconds")
	if keep < 0 || keep > 1000 || age < 0 || age > 10*365*86400 {
		return 0, fmt.Errorf("invalid automatic backup retention")
	}
	if keep == 0 && age == 0 {
		return 0, nil
	}
	var pending *backupstore.Entry
	state := task
	if task.ID != "" {
		current, err := s.GetTask(ctx, task.TenantID, task.ID)
		if err == nil {
			state = current
		} else if !errors.Is(err, ErrNotFound) {
			return 0, fmt.Errorf("read backup retention checkpoint: %w", err)
		}
	}
	if raw := state.Checkpoint["retention_pending"]; raw != nil {
		encoded, err := json.Marshal(raw)
		if err != nil {
			return 0, err
		}
		if err := json.Unmarshal(encoded, &pending); err != nil {
			return 0, err
		}
		if pending == nil || pending.BackupKey == "" || pending.TenantID != task.TenantID || !pending.Automatic {
			return 0, fmt.Errorf("invalid automatic backup retention checkpoint")
		}
	}
	older := func(a, b backupstore.Entry) int {
		if order := a.CreatedAt.Compare(b.CreatedAt); order != 0 {
			return order
		}
		return strings.Compare(a.BackupKey, b.BackupKey)
	}
	var oldest []backupstore.Entry
	var total int
	var verifiedSeen, pendingSeen bool
	cursor, previous := "", ""
	for {
		page, err := repo.List(ctx, task.TenantID, cursor, 100)
		if err != nil {
			return 0, err
		}
		if page.InvalidManifests > 0 {
			return 0, fmt.Errorf("backup retention found %d invalid manifests", page.InvalidManifests)
		}
		for _, entry := range page.Backups {
			if entry.BackupKey <= previous || entry.TenantID != task.TenantID {
				return 0, fmt.Errorf("invalid automatic backup listing at %q", entry.BackupKey)
			}
			previous = entry.BackupKey
			if pending != nil && entry.BackupKey == pending.BackupKey {
				if !entry.Equal(*pending) {
					return 0, fmt.Errorf("pending backup changed before retention")
				}
				pendingSeen = true
			}
			if !entry.Automatic {
				continue
			}
			if entry.BackupKey == verified.BackupKey {
				if !entry.Equal(verified) {
					return 0, fmt.Errorf("verified automatic backup changed before retention")
				}
				verifiedSeen = true
			}
			total++
			if i, _ := slices.BinarySearchFunc(oldest, entry, older); i <= backupDeletionLimit {
				oldest = slices.Insert(oldest, i, entry)
				oldest = oldest[:min(len(oldest), backupDeletionLimit+1)]
			}
		}
		if page.NextCursor == "" {
			break
		}
		if page.NextCursor <= cursor {
			return 0, fmt.Errorf("backup retention cursor did not advance")
		}
		cursor = page.NextCursor
	}
	if !verifiedSeen {
		return 0, fmt.Errorf("verified automatic backup missing from listing")
	}

	deleted := 0
	remove := func(entry backupstore.Entry, apply func(context.Context, backupstore.Entry) error) error {
		if err := s.updateTaskProgress(ctx, task, "backup_retention", deleted, 0, map[string]any{"retention_pending": taskResult(entry)}); err != nil {
			return err
		}
		err := apply(ctx, entry)
		if err == nil {
			deleted++
		} else if !errors.Is(err, backupstore.ErrBackupInUse) {
			return err
		}
		return s.updateTaskProgress(ctx, task, "backup_retention", deleted, 0, map[string]any{"retention_pending": nil})
	}
	// If the manifest is gone, finish payload cleanup. A still-visible
	// pending entry participates in the current policy like any other.
	if pending != nil && !pendingSeen {
		if err := remove(*pending, repo.ResumeAutomaticDeletion); err != nil {
			return deleted, err
		}
	}
	cutoff := mutationTime(ctx).Add(-time.Duration(age) * time.Second)
	for i, entry := range oldest {
		newer := total - i - 1
		if deleted == backupDeletionLimit || newer == 0 {
			break
		}
		if entry.BackupKey == verified.BackupKey {
			continue
		}
		if (keep > 0 && newer >= keep) || (age > 0 && entry.CreatedAt.Before(cutoff)) {
			if err := remove(entry, repo.DeleteAutomatic); err != nil {
				return deleted, err
			}
		}
	}
	return deleted, nil
}
