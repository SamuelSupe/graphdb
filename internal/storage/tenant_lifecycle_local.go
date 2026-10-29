package storage

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// Initialization uses the same recoverable directory switch as restore. Until
// publication, neither a manifest nor active metadata can expose half a tenant.
func (s *TenantStore) publishLocalTenantLifecycle(ctx context.Context, tenantID string, requireEmpty bool, build func(*TenantStore) (TenantInfo, error)) (TenantInfo, error) {
	files := s.localFileStore()
	// Cleanup no longer holds tenant gates, but must finish before Close allows
	// another process to recover the same staging directory.
	releaseOperation, err := files.beginLifecycleOperation(ctx)
	if err != nil {
		return TenantInfo{}, err
	}
	defer releaseOperation()
	var dir string
	defer func() {
		if dir == "" {
			return
		}
		if _, err := os.Lstat(filepath.Join(dir, "journal.json")); os.IsNotExist(err) {
			_, done := s.startTenantLifecyclePhase(ctx, tenantID, "create.cleanup", map[string]any{"staging_directory": filepath.Base(dir)})
			// Cleanup failures do not roll back an already published tenant. The
			// unjournaled directory remains recoverable on the next startup.
			done(removeRestoreDirectory(dir))
		} else {
			s.logTenantMetadata(ctx, "tenant_create_cleanup_deferred", tenantID, map[string]any{"staging_directory": filepath.Base(dir), "journal_present": err == nil}, err)
		}
	}()
	pauseCtx, pauseDone := s.startTenantLifecyclePhase(ctx, tenantID, "create.pause_ingest", map[string]any{})
	resume, err := s.pauseLocalIngest(pauseCtx, tenantID)
	pauseDone(err)
	if err != nil {
		return TenantInfo{}, err
	}
	defer resume()
	viewCtx, viewDone := s.startTenantLifecyclePhase(ctx, tenantID, "create.lock_read_views", map[string]any{})
	unpin, err := s.lockReadViews(viewCtx, tenantID, true)
	viewDone(err)
	if err != nil {
		return TenantInfo{}, err
	}
	defer unpin()
	lockCtx, lockDone := s.startTenantLifecyclePhase(ctx, tenantID, "create.lock_maintenance", map[string]any{})
	unlock, err := s.lockTenantMaintenance(lockCtx, tenantID)
	lockDone(err)
	if err != nil {
		return TenantInfo{}, err
	}
	defer unlock()
	var metadata TenantMetadata
	var configured bool
	if requireEmpty {
		if exists, err := s.tenantDataExists(ctx, tenantID); err != nil {
			return TenantInfo{}, err
		} else if exists {
			return TenantInfo{}, fmt.Errorf("%w: target tenant %q already exists", ErrConflict, tenantID)
		}
	} else {
		metadata, configured, _, err = s.getTenantMetadataWithMetaFresh(ctx, tenantID)
		if err != nil {
			return TenantInfo{}, err
		}
		if configured && metadata.Status != TenantStatusDeleted && metadata.Status != TenantStatusInitializing {
			if err := s.addTenantToRegistry(ctx, tenantID); err != nil {
				return TenantInfo{}, err
			}
			return s.tenantInfoFromMetadata(ctx, metadata, true)
		}
	}
	// Check the live directory before building an empty stage; the stage does
	// not yet contain the existing graph objects needed to detect a lost head.
	manifest, manifestMeta, err := s.getManifest(ctx, tenantID)
	if err != nil {
		return TenantInfo{}, err
	}
	s.logTenantCreateState(ctx, tenantID, metadata, configured, manifest, manifestMeta)
	if err := s.prepareTenantCreateLease(ctx, tenantID); err != nil {
		return TenantInfo{}, err
	}
	dir, err = files.newRestoreDirectory()
	if err != nil {
		return TenantInfo{}, err
	}
	stageFiles := NewFileStore(filepath.Join(dir, "build"))
	stage := NewTenantStore(stageFiles, s.Prefix)
	stage.InstanceID = s.InstanceID
	stage.TaskLogger = s.TaskLogger
	stage.tenantMetadataStaging = true
	// Only these records are needed to preserve create-on-legacy and reactivation
	// semantics. All untouched files are linked at publication, so task progress
	// and idempotency finalization written during the build are not rolled back.
	for _, key := range []string{s.writerLeaseKey(tenantID), s.manifestKey(tenantID), s.tenantMetadataKey(tenantID)} {
		data, err := files.Get(ctx, key)
		if errors.Is(err, ErrNotFound) {
			continue
		}
		if err != nil {
			return TenantInfo{}, err
		}
		if err := stageFiles.Put(ctx, key, data); err != nil {
			return TenantInfo{}, err
		}
	}
	_, buildDone := s.startTenantLifecyclePhase(ctx, tenantID, "create.build", map[string]any{})
	info, err := build(stage)
	buildDone(err)
	if err != nil {
		return TenantInfo{}, err
	}
	if err := s.addTenantToRegistry(ctx, tenantID); err != nil {
		return TenantInfo{}, err
	}
	targetKey := strings.TrimSuffix(s.tenantObjectPrefix(tenantID), "/")
	ioCtx, ioDone := s.startTenantLifecyclePhase(ctx, tenantID, "create.lock_directory", map[string]any{})
	unlockIO, err := files.beginDirectoryChange(ioCtx, targetKey)
	ioDone(err)
	if err != nil {
		return TenantInfo{}, err
	}
	defer s.invalidateLocalRestoredTenant(tenantID)
	defer unlockIO()
	if err := files.syncPendingDirectories(); err != nil {
		return TenantInfo{}, err
	}
	target, err := files.path(targetKey)
	if err != nil {
		return TenantInfo{}, err
	}
	incoming := filepath.Join(dir, "build", filepath.FromSlash(targetKey))
	linkFields := map[string]any{}
	linkCtx, linkDone := s.startTenantLifecyclePhase(ctx, tenantID, "create.link_tree", linkFields)
	var stats tenantTreeLinkStats
	err = linkTenantTreeWithStats(linkCtx, target, incoming, true, &stats)
	linkFields["directories"] = stats.directories
	linkFields["files"] = stats.files
	linkFields["linked_files"] = stats.linked
	linkFields["retained_files"] = stats.retained
	linkDone(err)
	if err != nil {
		return TenantInfo{}, err
	}
	publishCtx, publishDone := s.startTenantLifecyclePhase(ctx, tenantID, "create.publish", map[string]any{})
	err = files.publishTenantDirectory(publishCtx, dir, targetKey)
	publishDone(err)
	if err != nil {
		return TenantInfo{}, err
	}
	return info, nil
}
