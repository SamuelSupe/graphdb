package storage

import (
	"context"
	"fmt"
)

func copyTenantMigrationStaged(ctx context.Context, source *TenantStore, sourceTenantID string, target *TenantStore, targetTenantID string, options TenantMigrationOptions, report TenantMigrationReport, manifest Manifest) (TenantMigrationReport, error) {
	resume, err := target.pauseLocalIngest(ctx, targetTenantID)
	if err != nil {
		return report, err
	}
	defer resume()
	unpin, err := target.lockReadViews(ctx, targetTenantID, true)
	if err != nil {
		return report, err
	}
	defer unpin()
	unlock, err := target.lockTenantMaintenance(ctx, targetTenantID)
	if err != nil {
		return report, err
	}
	defer unlock()
	report.TargetExists, err = target.tenantDataExists(ctx, targetTenantID)
	if err != nil {
		return report, err
	}
	if report.TargetExists && !options.Overwrite {
		return report, fmt.Errorf("%w: target tenant %q already exists", ErrConflict, targetTenantID)
	}
	ctx, err = target.acquireAndBindWriterFence(ctx, targetTenantID)
	if err != nil {
		return report, err
	}
	report.TargetExists, err = target.tenantDataExists(ctx, targetTenantID)
	if err != nil {
		return report, err
	}
	if report.TargetExists && !options.Overwrite {
		return report, fmt.Errorf("%w: target tenant %q already exists", ErrConflict, targetTenantID)
	}

	stageMem := NewMemoryStore()
	stage := NewTenantStore(stageMem, target.Prefix)
	stage.InstanceID = target.InstanceID
	stage.TaskLogger = target.TaskLogger
	stage.tenantMetadataStaging = true

	lease, err := target.Objects.Get(ctx, target.writerLeaseKey(targetTenantID))
	if err != nil {
		return report, err
	}
	if err := stageMem.Put(ctx, stage.writerLeaseKey(targetTenantID), lease); err != nil {
		return report, err
	}
	stagedReport, err := copyTenantObjects(ctx, source, sourceTenantID, stage, targetTenantID, TenantMigrationOptions{}, report, manifest)
	stagedReport.TargetExists = report.TargetExists
	if err != nil {
		return stagedReport, err
	}
	if err := ValidateTenantMigrationSource(ctx, stage, targetTenantID, nil); err != nil {
		return stagedReport, err
	}
	if err := target.advanceLocalIngestGeneration(ctx, targetTenantID); err != nil {
		stagedReport.FinishedAt = mutationTime(ctx)
		return stagedReport, err
	}
	stagedManifest, err := stage.CurrentManifest(ctx, targetTenantID)
	if err != nil {
		return stagedReport, err
	}
	_, err = copyTenantObjects(ctx, stage, targetTenantID, target, targetTenantID, options, report, stagedManifest)
	stagedReport.FinishedAt = mutationTime(ctx)
	return stagedReport, err
}
