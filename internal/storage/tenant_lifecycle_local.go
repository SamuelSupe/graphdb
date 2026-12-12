package storage

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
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
		if dir != "" {
			// Preserve request correlation while cleanup outlives the request.
			cleanupCtx := context.WithoutCancel(ctx)
			files.scheduleRestoreCleanupWith(dir, func(dir string) error {
				_, done := s.startTenantLifecyclePhase(cleanupCtx, tenantID, "create.cleanup", map[string]any{"staging_directory": filepath.Base(dir)})
				err := removeRestoreDirectory(dir)
				done(err)
				return err
			})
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
			// An interrupted forced purge may leave the old active metadata
			// on a page that has not been deleted yet.
			if purged, err := s.tenantPurgeTombstoneExists(ctx, tenantID); err != nil {
				return TenantInfo{}, err
			} else if purged {
				return TenantInfo{}, ErrTenantDeleted
			}
			if err := s.addTenantToRegistry(ctx, tenantID); err != nil {
				return TenantInfo{}, err
			}
			return s.tenantInfoFromMetadata(ctx, metadata, true)
		}
	}
	// Check the live directory before building an empty stage; the stage does
	// not yet contain the existing graph objects needed to detect a lost head.
	liveManifest, liveManifestMeta, err := s.getManifest(ctx, tenantID)
	if err != nil {
		return TenantInfo{}, err
	}
	s.logTenantCreateState(ctx, tenantID, metadata, configured, liveManifest, liveManifestMeta)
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
		if key == s.tenantMetadataKey(tenantID) {
			metadata, configured, _, err := s.getTenantMetadataWithMeta(ctx, tenantID)
			if err != nil {
				return TenantInfo{}, err
			}
			if configured {
				data, err := marshalParquetTenantMetadata(ctx, metadata)
				if err != nil {
					return TenantInfo{}, err
				}
				if err := stageFiles.Put(ctx, key, data); err != nil {
					return TenantInfo{}, err
				}
			}
			continue
		}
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
	if !requireEmpty && liveManifestMeta.Exists {
		published, err := s.publishStagedTenantMetadata(ctx, tenantID, stage, liveManifest)
		if err != nil || published {
			return info, err
		}
	}
	targetKey := strings.TrimSuffix(s.tenantObjectPrefix(tenantID), "/")
	unlockMetadata, err := s.lockLocalTenantMetadata(ctx, tenantID)
	if err != nil {
		return TenantInfo{}, err
	}
	defer unlockMetadata()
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
	if err := files.syncPendingIndexDirectories(); err != nil {
		return TenantInfo{}, err
	}
	if err := files.syncPendingDeleteDirectories(); err != nil {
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
	// The completed stage supersedes any intent from an interrupted lifecycle
	// write in the old tree. Keep that intent only in the rollback directory.
	if err := stage.Objects.Delete(ctx, stage.tenantMetadataPendingKey(tenantID)); err != nil {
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

// An implicit tenant already has a published graph. Registering its management
// metadata needs one atomic file replacement, not a copy of every graph file.
// Templates and graph changes still use the journaled directory transaction.
func (s *TenantStore) publishStagedTenantMetadata(ctx context.Context, tenantID string, stage *TenantStore, live Manifest) (bool, error) {
	staged, _, err := stage.getManifest(ctx, tenantID)
	if err != nil {
		return false, err
	}
	if !reflect.DeepEqual(staged, live) {
		return false, nil
	}
	objects, err := stage.Objects.List(ctx, stage.tenantObjectPrefix(tenantID))
	if err != nil {
		return false, err
	}
	for _, object := range objects {
		if object.Key != s.manifestKey(tenantID) && object.Key != s.writerLeaseKey(tenantID) && object.Key != s.tenantMetadataKey(tenantID) && object.Key != s.tenantMetadataBackupKey(tenantID) {
			return false, nil
		}
	}
	metadata, configured, _, err := stage.getTenantMetadataWithMeta(ctx, tenantID)
	if err != nil {
		return false, err
	}
	if !configured {
		return false, nil
	}
	_, _, meta, err := s.getTenantMetadataWithMeta(ctx, tenantID)
	if err != nil {
		return false, err
	}
	ctx, err = s.bindCurrentWriterFence(ctx, tenantID)
	if err != nil {
		return false, err
	}
	_, err = s.putTenantMetadataWithMeta(ctx, tenantID, metadata, meta)
	return err == nil, err
}
