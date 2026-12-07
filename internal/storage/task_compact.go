package storage

import (
	"context"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
	"golang.org/x/sync/errgroup"
)

func (s *TenantStore) compactTask(ctx context.Context, task Task) (map[string]any, string, error) {
	total := taskProgressTotal(task.Type)
	boundCtx, err := s.acquireAndBindWriterFence(ctx, task.TenantID)
	if err != nil {
		return nil, "", err
	}
	ctx = boundCtx
	if err := s.EnsureTenantWritable(ctx, task.TenantID); err != nil {
		return nil, "", err
	}
	readCtx, releaseView, err := s.ReadViewContext(ctx, task.TenantID)
	if err != nil {
		return nil, "", err
	}
	loaded, err := s.loadForWriteLocked(readCtx, task.TenantID)
	releaseView()
	if err != nil {
		return nil, "", err
	}
	g := loaded.Graph
	current := loaded.Manifest
	version := g.Version
	if manifestCompacted(current, version) {
		_ = s.updateTaskActionProgress(ctx, task, "compact_done", total, total, taskActionUpdate{
			ID:     "publish_manifest",
			Status: "completed",
			Output: map[string]any{"version": current.Version, "snapshot_catalog_key": current.SnapshotCatalogKey, "resumed": true},
			Verification: map[string]any{
				"manifest_version": current.Version,
				"snapshot_version": current.SnapshotVersion,
			},
		}, map[string]any{"version": current.Version, "snapshot_catalog_key": current.SnapshotCatalogKey})
		return taskResult(current), "", nil
	}
	finishIndexMaintenance := s.beginLocalIndexMaintenance(ctx, task.TenantID)
	defer finishIndexMaintenance()
	ctx, releaseMemory, err := s.admitMaintenance(ctx, maintenanceGraphBytes(g))
	if err != nil {
		return nil, "", err
	}
	defer releaseMemory()
	releaseDisk, err := s.reserveCompactionDiskSpace(ctx, task.TenantID, g)
	if err != nil {
		return nil, "", err
	}
	defer releaseDisk()
	snapshot := g.SnapshotForStorage()
	dataHash := loaded.DataHash
	if dataHash == "" {
		dataHash, err = g.ContentHash()
		if err != nil {
			return nil, "", err
		}
	}
	if err := s.updateTaskActionProgress(ctx, task, "compact_load_current", 1, total, taskActionUpdate{
		ID:     "load_current",
		Status: "completed",
		Output: map[string]any{
			"version":          version,
			"commit_keys":      len(current.CommitKeys),
			"commit_segments":  len(current.CommitSegments),
			"snapshot_version": current.SnapshotVersion,
		},
	}, map[string]any{"version": version}); err != nil {
		return nil, "", err
	}
	snapshotKey := s.snapshotKey(task.TenantID, snapshot.Version)
	catalog, err := s.compactTaskSnapshots(ctx, task, snapshotKey, snapshot, total)
	if err != nil {
		return nil, "", err
	}
	if err := s.settleDirectCommitsBeforeCompaction(ctx, task.TenantID, snapshot.Version); err != nil {
		return nil, "", err
	}
	unlock, err := s.lockTenantMaintenance(ctx, task.TenantID)
	if err != nil {
		return nil, "", err
	}
	lockHeld := true
	defer func() {
		if lockHeld {
			unlock()
		}
	}()
	boundCtx, err = s.acquireAndBindWriterFence(ctx, task.TenantID)
	if err != nil {
		return nil, "", err
	}
	ctx = boundCtx
	if err := s.EnsureTenantWritable(ctx, task.TenantID); err != nil {
		return nil, "", err
	}
	manifest := Manifest{
		LayoutVersion:      CurrentObjectLayoutVersion,
		TenantID:           task.TenantID,
		Version:            snapshot.Version,
		SnapshotKey:        snapshotKey,
		SnapshotCatalogKey: catalog.Key,
		SnapshotVersion:    snapshot.Version,
		UpdatedAt:          mutationTime(ctx),
		DataHash:           dataHash,
	}
	if err := s.updateTaskActionProgress(ctx, task, "compact_publish_manifest", total-1, total, taskActionUpdate{
		ID:     "publish_manifest",
		Status: "running",
		Input:  map[string]any{"version": manifest.Version, "snapshot_key": manifest.SnapshotKey, "snapshot_catalog_key": manifest.SnapshotCatalogKey},
	}, map[string]any{"version": manifest.Version, "snapshot_key": manifest.SnapshotKey, "snapshot_catalog_key": manifest.SnapshotCatalogKey}); err != nil {
		return nil, "", err
	}

	manifest, _, err = s.publishLocalCompaction(
		ctx,
		task.TenantID,
		loaded,
		snapshotKey,
		catalog.Key,
		dataHash,
	)

	if err != nil {
		s.deleteWriteCache(task.TenantID)
		_ = s.updateTaskActionProgress(context.WithoutCancel(ctx), task, "compact_publish_manifest", total-1, total, taskActionUpdate{
			ID:  "publish_manifest",
			Err: err,
		}, nil)
		return nil, "", err
	}

	unlock()
	lockHeld = false
	_ = s.updateTaskActionProgress(ctx, task, "compact_done", total, total, taskActionUpdate{
		ID:     "publish_manifest",
		Status: "completed",
		Output: map[string]any{"version": manifest.Version, "snapshot_key": manifest.SnapshotKey, "snapshot_catalog_key": manifest.SnapshotCatalogKey},
		Verification: map[string]any{
			"manifest_version": manifest.Version,
			"snapshot_version": manifest.SnapshotVersion,
		},
	}, map[string]any{"phase": "compact_done", "version": manifest.Version, "snapshot_key": manifest.SnapshotKey, "snapshot_catalog_key": manifest.SnapshotCatalogKey})
	return taskResult(manifest), "", nil
}

func (s *TenantStore) compactTaskSnapshotCatalog(ctx context.Context, task Task, snapshot graph.Snapshot, total int) (ShardedSnapshotCatalog, error) {
	current := s.taskStateOrLocal(ctx, task)
	catalogKey := taskCheckpointString(current, "snapshot_catalog_key")
	if taskActionCompleted(current, "write_snapshot_catalog") && s.snapshotCatalogMatches(ctx, task.TenantID, catalogKey, snapshot.Version) {
		catalog, err := s.getShardedSnapshotCatalog(ctx, task.TenantID, catalogKey)
		if err == nil {
			_ = s.updateTaskActionProgress(ctx, task, "compact_snapshot_catalog_done", 2, total, taskActionUpdate{
				ID:     "write_snapshot_catalog",
				Status: "completed",
				Output: map[string]any{"snapshot_catalog_key": catalog.Key, "version": catalog.Version, "resumed": true},
				Verification: map[string]any{
					"catalog_version": catalog.Version,
					"entity_pages":    len(catalog.EntityPages),
					"edge_shards":     len(catalog.EdgeShards),
				},
			}, map[string]any{"snapshot_catalog_key": catalog.Key})
			return catalog, nil
		}
	}
	if err := s.updateTaskActionProgress(ctx, task, "compact_write_snapshot_catalog", 2, total, taskActionUpdate{
		ID:     "write_snapshot_catalog",
		Status: "running",
		Input:  map[string]any{"version": snapshot.Version, "entities": len(snapshot.Entities), "edges": len(snapshot.Edges)},
	}, nil); err != nil {
		return ShardedSnapshotCatalog{}, err
	}
	catalog, err := s.putShardedSnapshot(ctx, task.TenantID, snapshot)
	if err != nil {
		_ = s.updateTaskActionProgress(context.WithoutCancel(ctx), task, "compact_write_snapshot_catalog", 2, total, taskActionUpdate{ID: "write_snapshot_catalog", Err: err}, nil)
		return ShardedSnapshotCatalog{}, err
	}
	if err := s.updateTaskActionProgress(ctx, task, "compact_snapshot_catalog_done", 2, total, taskActionUpdate{
		ID:     "write_snapshot_catalog",
		Status: "completed",
		Output: map[string]any{"snapshot_catalog_key": catalog.Key, "version": catalog.Version},
		Verification: map[string]any{
			"catalog_version": catalog.Version,
			"entity_pages":    len(catalog.EntityPages),
			"edge_shards":     len(catalog.EdgeShards),
		},
	}, map[string]any{"snapshot_catalog_key": catalog.Key}); err != nil {
		return ShardedSnapshotCatalog{}, err
	}
	return catalog, nil
}

func (s *TenantStore) compactTaskSnapshots(ctx context.Context, task Task, snapshotKey string, snapshot graph.Snapshot, total int) (ShardedSnapshotCatalog, error) {
	current := s.taskStateOrLocal(ctx, task)
	resumed := taskActionCompleted(current, "write_snapshot_record") && s.snapshotRecordMatches(ctx, snapshotKey, task.TenantID, snapshot.Version)
	if !resumed {
		if err := s.updateTaskActionProgress(ctx, task, "compact_write_snapshot_record", 1, total, taskActionUpdate{
			ID: "write_snapshot_record", Status: "running", Input: map[string]any{"snapshot_key": snapshotKey, "version": snapshot.Version},
		}, nil); err != nil {
			return ShardedSnapshotCatalog{}, err
		}
	}
	writeRecord := func(workCtx context.Context) error {
		if resumed {
			return nil
		}
		record := snapshotRecord{LayoutVersion: CurrentObjectLayoutVersion, TenantID: task.TenantID, Snapshot: snapshot, normalized: true}
		return s.putSnapshotRecordIfAbsentOrEquivalent(workCtx, snapshotKey, record)
	}
	var catalog ShardedSnapshotCatalog
	var err error
	if s.localFileStore() != nil {
		group, buildCtx := errgroup.WithContext(ctx)
		group.Go(func() error {
			var buildErr error
			catalog, buildErr = s.compactTaskSnapshotCatalog(buildCtx, task, snapshot, total)
			return buildErr
		})
		group.Go(func() error {
			return s.runFileWriteJobs(buildCtx, 1, func(workCtx context.Context, _ int) error { return writeRecord(workCtx) })
		})
		err = group.Wait()
	} else {
		catalog, err = s.compactTaskSnapshotCatalog(ctx, task, snapshot, total)
		if err == nil {
			err = writeRecord(ctx)
		}
	}
	if err != nil {
		_ = s.updateTaskActionProgress(context.WithoutCancel(ctx), task, "compact_write_snapshot_record", 3, total, taskActionUpdate{ID: "write_snapshot_record", Err: err}, nil)
		return ShardedSnapshotCatalog{}, err
	}
	output := map[string]any{"snapshot_key": snapshotKey, "version": snapshot.Version}
	if resumed {
		output["resumed"] = true
	}
	err = s.updateTaskActionProgress(ctx, task, "compact_snapshot_record_done", 3, total, taskActionUpdate{
		ID: "write_snapshot_record", Status: "completed", Output: output, Verification: map[string]any{"snapshot_version": snapshot.Version},
	}, map[string]any{"snapshot_key": snapshotKey})
	return catalog, err
}

func manifestCompacted(manifest Manifest, version int64) bool {
	return manifest.Version == version && manifest.SnapshotVersion == version && manifest.SnapshotKey != "" && manifest.SnapshotCatalogKey != "" && len(manifest.CommitKeys) == 0 && len(manifest.CommitSegments) == 0
}

func (s *TenantStore) snapshotCatalogMatches(ctx context.Context, tenantID string, key string, version int64) bool {
	if key == "" {
		return false
	}
	catalog, err := s.getShardedSnapshotCatalog(ctx, tenantID, key)
	return err == nil && catalog.Version == version
}

func (s *TenantStore) snapshotRecordMatches(ctx context.Context, key string, tenantID string, version int64) bool {
	if key == "" {
		return false
	}
	record, err := s.loadSnapshotRecord(ctx, key)
	return err == nil && record.TenantID == tenantID && record.Snapshot.Version == version
}
