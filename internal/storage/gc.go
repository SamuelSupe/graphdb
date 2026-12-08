package storage

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"
)

type GCOptions struct {
	// RunBudget yields at an already completed checkpoint. A single batch
	// still follows the normal GC safety checks and may take longer.
	RunBudget time.Duration
	// UseReceiptHints is an automatic-GC optimization for exclusive local stores.
	// It is never persisted in tasks or used during replicated execution.
	UseReceiptHints     bool
	KeepSnapshots       int
	DeadLetterMaxAge    time.Duration
	TaskMaxAge          time.Duration
	IngestReceiptMaxAge time.Duration
	CleanupIndexOrphans bool
	ReaderMaxAge        time.Duration
	ReaderScanLimit     int
	CheckpointCursor    string
	MaxDeletes          int
	// MaxDuration is a cooperative local run budget, checked between batches
	// after making resumable progress. It never changes replicated deletion sets.
	MaxDuration             time.Duration
	DryRun                  bool
	SkipEntityRecordCleanup bool
	SkipSnapshotCleanup     bool
	listings                map[string]gcListing
	deferListings           bool
	listBefore              time.Time
	candidateEnumeration    *gcEnumerationLease
	candidateDirectories    *fileListDirectories
	view                    *gcView
	retainedAdjacency       *gcAdjacencyCache
	replicated              bool
	orderedIndex            bool
}

type GCReport struct {
	// Process-local diagnostics must not enter replicated/persisted task results.
	TraceID     string                `json:"-"`
	ReadViews   GCReadViewDiagnostics `json:"-"`
	FileChanges GCFileChanges         `json:"-"`

	TenantID                     string        `json:"tenant_id"`
	ManifestVersion              int64         `json:"manifest_version"`
	DeletedSnapshots             int           `json:"deleted_snapshots"`
	DeletedDeadLetters           int           `json:"deleted_deadletters"`
	DeletedIngestReceipts        int           `json:"deleted_ingest_receipts"`
	DeletedTasks                 int           `json:"deleted_tasks"`
	DeletedTaskResults           int           `json:"deleted_task_results"`
	DeletedImportSources         int           `json:"deleted_import_sources"`
	DeletedIndexTasks            int           `json:"deleted_index_tasks"`
	DeletedEntityRecords         int           `json:"deleted_entity_records"`
	DeletedIndexObjects          int           `json:"deleted_index_objects"`
	DeletedCoordinatorManifests  int           `json:"deleted_coordinator_manifests"`
	DeletedWriteContexts         int           `json:"deleted_write_contexts"`
	ReaderWatermarkVersion       int64         `json:"reader_watermark_version,omitempty"`
	ReaderWatermarkReaders       int           `json:"reader_watermark_readers,omitempty"`
	ReaderWatermarkIgnored       int           `json:"reader_watermark_ignored,omitempty"`
	IndexCleanupAttempt          bool          `json:"index_cleanup_attempt"`
	CommitCleanupSkippedReason   string        `json:"commit_cleanup_skipped_reason,omitempty"`
	IndexCleanupSkippedReason    string        `json:"index_cleanup_skipped_reason,omitempty"`
	SnapshotCleanupSkippedReason string        `json:"snapshot_cleanup_skipped_reason,omitempty"`
	IndexCleanupError            string        `json:"index_cleanup_error,omitempty"`
	CommitCleanup                CleanupReport `json:"commit_cleanup"`
	DeletedKeys                  []string      `json:"deleted_keys,omitempty"`
	Checkpoint                   GCCheckpoint  `json:"checkpoint,omitempty"`
	listing                      *gcListingRequest
	indexCleanupErr              error
}

type GCCheckpoint struct {
	ObjectsByKind       GCObjectCounts     `json:"-"`
	Cursor              string             `json:"cursor,omitempty"`
	NextCursor          string             `json:"next_cursor,omitempty"`
	LastKey             string             `json:"last_key,omitempty"`
	ScannedPrefixes     []string           `json:"scanned_prefixes,omitempty"`
	ScannedKeys         int                `json:"scanned_keys,omitempty"`
	VisitedObjects      int                `json:"visited_objects,omitempty"`
	DeferredFiles       int                `json:"deferred_files,omitempty"`
	DeferredReadViews   int                `json:"deferred_read_views,omitempty"`
	DeferredRootChanges int                `json:"deferred_root_changes,omitempty"`
	ReadViewBarrier     *GCReadViewBarrier `json:"-"`
	SkippedByCursor     int                `json:"skipped_by_cursor,omitempty"`
	DeletedKeys         []string           `json:"deleted_keys,omitempty"`
	PlannedKeys         []string           `json:"planned_keys,omitempty"`
	FailedKeys          []string           `json:"failed_keys,omitempty"`
	Deleted             int                `json:"deleted,omitempty"`
	Planned             int                `json:"planned,omitempty"`
	MaxDeletes          int                `json:"max_deletes,omitempty"`
	DryRun              bool               `json:"dry_run,omitempty"`
	Paused              bool               `json:"paused,omitempty"`
	Completed           bool               `json:"completed"`
}

func (s *TenantStore) runGCBatch(ctx context.Context, tenantID string, options GCOptions) (report GCReport, err error) {
	localFiles := s.localFileStore()
	batchedDeletes := false
	// Flush delete-directory barriers and prune empty parents AFTER releasing
	// tenant maintenance and read-view locks (LIFO defer order) so foreground
	// writes are not stalled behind directory fsyncs and exclusive IO barriers.
	if localFiles != nil {
		defer func() {
			if !batchedDeletes {
				return
			}
			started := time.Now()
			err = errors.Join(err, localFiles.syncPendingDeleteDirectories())
			if err == nil {
				err = localFiles.pruneEmptyObjectParents(ctx, report.Checkpoint.DeletedKeys)
			}
			s.recordMaintenance("gc_sync", started)
			if err != nil {
				report.Checkpoint.Completed = false
			}
		}()
	}
	viewStarted := time.Now()
	releaseViews, viewErr := s.lockGCReadViews(ctx, tenantID)
	s.recordMaintenance("gc_wait_views", viewStarted)
	if viewErr != nil {
		return GCReport{}, viewErr
	}
	defer releaseViews()
	if err := ValidateTenantID(tenantID); err != nil {
		return GCReport{}, err
	}

	lockStarted := time.Now()
	unlock, err := s.lockTenantMaintenance(ctx, tenantID)
	s.recordMaintenance("gc_wait_tenant", lockStarted)
	if err != nil {
		return GCReport{}, err
	}
	defer unlock()
	defer s.recordMaintenance("gc_hold", time.Now())
	boundCtx, err := s.acquireAndBindWriterFence(ctx, tenantID)
	if err != nil {
		return GCReport{}, err
	}
	ctx = boundCtx
	options.view = s.gcView(tenantID)
	if IsReplicatedContext(ctx) {
		// HA serializes graph application against active reads. Retained cursors
		// may expire after maintenance and cannot change replica deletion sets.
		options.view = nil
	}
	if err := s.EnsureTenantWritable(ctx, tenantID); err != nil {
		return GCReport{}, err
	}
	manifest, _, err := s.getManifest(ctx, tenantID)
	if err != nil {
		return GCReport{}, err
	}
	if err := s.validateGCSnapshotCursor(tenantID, manifest, options.CheckpointCursor); err != nil {
		return GCReport{}, err
	}
	if localFiles != nil {
		ctx = context.WithValue(ctx, gcDeleteBatchKey{}, localFiles)
		batchedDeletes = true
	}
	report = GCReport{TenantID: tenantID, ManifestVersion: manifest.Version}
	checkpoint := newGCCheckpointRunner(options)
	var indexErr error
	finish := func(err error) (GCReport, error) {
		sort.Strings(report.DeletedKeys)
		report.Checkpoint = checkpoint.result()
		report.listing = checkpoint.listing
		if gcPaused(err) {
			if indexErr != nil && report.listing == nil {
				report.Checkpoint.Completed = false
				return report, indexErr
			}
			return report, nil
		}
		if err != nil {
			report.Checkpoint.Completed = false
		}
		return report, err
	}
	commitReport, err := s.cleanupCommitsLocked(ctx, tenantID, manifest, checkpoint)
	report.CommitCleanup = commitReport
	report.DeletedKeys = append(report.DeletedKeys, commitReport.DeletedKeys...)
	if err != nil {
		return finish(err)
	}
	if options.CleanupIndexOrphans {
		report.IndexCleanupAttempt = true
		before := len(checkpoint.checkpoint.DeletedKeys)
		err := s.cleanupIndexOrphansLocked(ctx, tenantID, checkpoint, &report)
		deleted := checkpoint.checkpoint.DeletedKeys[before:]
		report.DeletedKeys = append(report.DeletedKeys, deleted...)
		for _, key := range deleted {
			if strings.HasPrefix(key, s.tenantObjectPrefix(tenantID)+"indexes/") {
				report.DeletedIndexObjects++
			}
		}
		if err != nil {
			if gcPaused(err) || ctx.Err() != nil {
				return finish(errors.Join(indexErr, err))
			}
			report.IndexCleanupError = err.Error()
			report.indexCleanupErr = err
			indexErr = err
		}
	}
	var deleted int
	var keys []string
	if options.TaskMaxAge > 0 {
		cutoff := mutationTime(ctx).Add(-options.TaskMaxAge)
		taskReport := taskCleanupReport{}
		if err := s.cleanupIndexTasksLocked(ctx, tenantID, cutoff, &taskReport, checkpoint); err != nil {
			return finish(errors.Join(indexErr, err))
		}
		report.DeletedIndexTasks = taskReport.DeletedIndexTasks
		report.DeletedKeys = append(report.DeletedKeys, taskReport.DeletedKeys...)
	}
	if options.DeadLetterMaxAge > 0 {
		deleted, keys, err = s.cleanupDeadLettersLocked(ctx, tenantID, options.DeadLetterMaxAge, checkpoint)
		report.DeletedDeadLetters = deleted
		report.DeletedKeys = append(report.DeletedKeys, keys...)
		if err != nil {
			return finish(errors.Join(indexErr, err))
		}
	}

	if !options.SkipSnapshotCleanup {
		deleted, keys, err = s.cleanupSnapshotsLocked(ctx, tenantID, manifest, options.KeepSnapshots, checkpoint)
		report.DeletedSnapshots = deleted
		report.DeletedKeys = append(report.DeletedKeys, keys...)
		if err != nil {
			return finish(errors.Join(indexErr, err))
		}
	}

	if options.TaskMaxAge > 0 {
		cutoff := mutationTime(ctx).Add(-options.TaskMaxAge)
		taskReport := taskCleanupReport{}
		err := s.cleanupUnifiedTasksLocked(ctx, tenantID, cutoff, &taskReport, checkpoint)
		report.DeletedTasks = taskReport.DeletedTasks
		report.DeletedTaskResults = taskReport.DeletedTaskResults
		report.DeletedImportSources = taskReport.DeletedImportSources
		report.DeletedKeys = append(report.DeletedKeys, taskReport.DeletedKeys...)
		if err != nil {
			return finish(errors.Join(indexErr, err))
		}
	}

	return finish(indexErr)
}

func (s *TenantStore) validateGCSnapshotCursor(tenantID string, manifest Manifest, cursor string) error {
	version, ok := shardedSnapshotVersionFromCursor(s.snapshotPrefix(tenantID), cursor)
	if !ok || !manifest.ProtectedSnapshotSelector().ProtectsVersion(version) {
		return nil
	}
	return fmt.Errorf("gc checkpoint cursor references current or future snapshot version %d", version)
}

func (s *TenantStore) cleanupCommitsLocked(ctx context.Context, tenantID string, manifest Manifest, checkpoint *gcCheckpointRunner) (CleanupReport, error) {
	report := CleanupReport{TenantID: tenantID, ManifestVersion: manifest.Version}
	referenced := referencedCommits(manifest)
	report.ReferencedKeys = len(referenced)
	checkpoint.addPrefix(s.commitPrefix(tenantID))
	commitPrefix := s.commitPrefix(tenantID)
	cursor := checkpoint.options.CheckpointCursor
	if cursor != "" && !strings.HasPrefix(cursor, commitPrefix) && cursor > commitPrefix {
		return report, nil
	}
	objects, next, _, err := checkpoint.listPage(ctx, s.Objects, commitPrefix)
	if err != nil {
		return report, err
	}
	for _, object := range objects {
		if strings.HasPrefix(object.Key, s.commitSegmentPrefix(tenantID)) {
			next = ""
			break
		}
		if err := checkpoint.visit(object); err != nil {
			return report, err
		}
		var scan commitObjectScan
		if err := s.appendCommitObject(ctx, tenantID, object, referenced, 0, &scan); err != nil {
			return report, err
		}
		report.InvalidKeys = append(report.InvalidKeys, scan.InvalidKeys...)
		if len(scan.Items) == 0 {
			continue
		}
		item := scan.Items[0]
		if item.Commit.Version > manifest.Version {
			report.KeptFuture++
			report.FutureKeys = append(report.FutureKeys, item.Key)
			continue
		}
		deleted, err := checkpoint.deleteKey(ctx, s.Objects, item.Key)
		if err != nil {
			return report, err
		}
		if deleted {
			report.Deleted++
			report.DeletedKeys = append(report.DeletedKeys, item.Key)
		}
	}
	if err := checkpoint.pauseAfterPage(next); err != nil {
		return report, err
	}
	if err := s.cleanupCommitSegmentsLocked(ctx, tenantID, manifest, referenced, &report, checkpoint); err != nil {
		return report, err
	}
	return report, nil
}

func (s *TenantStore) cleanupCommitSegmentsLocked(ctx context.Context, tenantID string, manifest Manifest, referenced map[string]struct{}, report *CleanupReport, checkpoint *gcCheckpointRunner) error {
	prefix := s.commitSegmentPrefix(tenantID)
	objects, next, skip, err := checkpoint.listPage(ctx, s.Objects, prefix)
	if err != nil {
		return err
	}
	if skip {
		return nil
	}
	for _, object := range objects {
		if err := checkpoint.visit(object); err != nil {
			return err
		}
		if _, ok := referenced[object.Key]; ok {
			continue
		}
		items, err := s.loadCommitSegment(ctx, tenantID, CommitSegmentRef{Key: object.Key})
		if err != nil {
			report.InvalidKeys = append(report.InvalidKeys, object.Key)
			continue
		}
		last := items[len(items)-1].Commit.Version
		if last > manifest.Version {
			report.KeptFuture++
			report.FutureKeys = append(report.FutureKeys, object.Key)
			continue
		}
		deleted, err := checkpoint.deleteKey(ctx, s.Objects, object.Key)
		if err != nil {
			return err
		}
		if deleted {
			report.Deleted++
			report.DeletedKeys = append(report.DeletedKeys, object.Key)
		}
	}
	return checkpoint.pauseAfterPage(next)
}

func (s *TenantStore) cleanupSnapshotsLocked(ctx context.Context, tenantID string, manifest Manifest, keepSnapshots int, checkpoint *gcCheckpointRunner) (int, []string, error) {
	optionsCursor, reportCursor := checkpoint.options.CheckpointCursor, checkpoint.checkpoint.Cursor
	defer func() {
		checkpoint.options.CheckpointCursor, checkpoint.checkpoint.Cursor = optionsCursor, reportCursor
	}()
	if keepSnapshots < 1 {
		keepSnapshots = 1
	}
	type snapshotObject struct {
		Key     string
		Version int64
	}
	prefix := s.snapshotPrefix(tenantID)
	checkpoint.addPrefix(prefix)
	deleted := 0
	keys := make([]string, 0)
	pageCursor := ""
	if version, ok := shardedSnapshotVersionFromCursor(prefix, checkpoint.options.CheckpointCursor); ok {
		shardedKeys, err := s.deleteShardedSnapshotVersionObjectsLocked(ctx, tenantID, version, checkpoint)
		keys = append(keys, shardedKeys...)
		if err != nil {
			return deleted, keys, err
		}
		removed, err := checkpoint.deleteExistingKeyIgnoringCursor(ctx, s.Objects, s.snapshotKey(tenantID, version))
		if err != nil {
			return deleted, keys, err
		}
		if removed {
			deleted++
			keys = append(keys, s.snapshotKey(tenantID, version))
		}
		if checkpoint.checkpoint.Paused {
			return deleted, keys, errGCPaused
		}
		pageCursor = s.snapshotKey(tenantID, version)
		// The group cursor orders children before their flat anchor. Once the
		// group is finished, resume the flat traversal even when its candidate
		// page is already cached (and no listing handoff rebases the cursor).
		checkpoint.options.CheckpointCursor, checkpoint.checkpoint.Cursor = pageCursor, pageCursor
	} else {
		var skip bool
		pageCursor, skip = checkpoint.pageCursor(prefix)
		if skip {
			return 0, nil, nil
		}
	}
	pageLimit := checkpoint.scanPageLimit()
	if pageLimit > 0 {
		pageLimit += keepSnapshots
	}
	items := make([]snapshotObject, 0)
	reachedSharded := false
	next := ""
	listCursor := pageCursor
	for {
		if err := ctx.Err(); err != nil {
			return deleted, keys, err
		}
		var objects []ObjectInfo
		var pageNext string
		var err error
		if checkpoint.options.deferListings {
			objects, pageNext, err = checkpoint.loadListing(ctx, s.Objects, prefix, listCursor, pageLimit)
			if page, ok := checkpoint.options.listings[prefix]; ok && err == nil && listCursor > page.after && pageNext != "" && len(objects) <= keepSnapshots {
				delete(checkpoint.options.listings, prefix)
				objects, pageNext, err = checkpoint.loadListing(ctx, s.Objects, prefix, listCursor, pageLimit)
			}
		} else {
			objects, pageNext, err = listObjectPage(ctx, s.Objects, prefix, listCursor, pageLimit)
		}
		if err != nil {
			return deleted, keys, err
		}
		next = pageNext
		for _, object := range objects {
			if strings.HasPrefix(object.Key, prefix+"sharded/") {
				reachedSharded = true
				break
			}
			version, ok := snapshotIdentityFromKey(object.Key)
			if !ok {
				continue
			}
			items = append(items, snapshotObject{Key: object.Key, Version: version})
		}
		if next == "" || reachedSharded || len(items) > keepSnapshots {
			break
		}
		listCursor = next
	}
	safeCount := max(0, len(items)-keepSnapshots)
	protected := manifest.ProtectedSnapshotSelector()
	for _, item := range items[:safeCount] {
		if protected.ProtectsSnapshotKey(item.Key, item.Version) {
			continue
		}
		shardedKeys, err := s.deleteShardedSnapshotVersionObjectsLocked(ctx, tenantID, item.Version, checkpoint)
		keys = append(keys, shardedKeys...)
		if err != nil {
			return deleted, keys, err
		}
		removedSnapshot, err := checkpoint.deleteKey(ctx, s.Objects, item.Key)
		if err != nil {
			return deleted, keys, err
		}
		if removedSnapshot {
			deleted++
			keys = append(keys, item.Key)
		}
	}
	if checkpoint.checkpoint.Paused {
		return deleted, keys, errGCPaused
	}
	if next != "" && !reachedSharded {
		resume := next
		if safeCount > 0 {
			resume = items[safeCount-1].Key
		}
		checkpoint.pauseAt(resume)
		return deleted, keys, errGCPaused
	}
	orphanKeys, err := s.cleanupShardedSnapshotOrphansLocked(ctx, tenantID, manifest, checkpoint)
	keys = append(keys, orphanKeys...)
	return deleted, keys, err
}

func (s *TenantStore) deleteShardedSnapshotVersionObjectsLocked(ctx context.Context, tenantID string, version int64, checkpoint *gcCheckpointRunner) ([]string, error) {
	prefix := s.snapshotVersionPrefix(tenantID, version) + "/"
	objects, next, skip, err := checkpoint.listPage(ctx, s.Objects, prefix)
	if err != nil {
		return nil, err
	}
	if skip {
		return nil, nil
	}
	keys := make([]string, 0, len(objects))
	for _, object := range objects {
		if err := checkpoint.visit(object); err != nil {
			return keys, err
		}
		deleted, err := checkpoint.deleteKey(ctx, s.Objects, object.Key)
		if err != nil {
			return keys, err
		}
		if deleted {
			keys = append(keys, object.Key)
		}
	}
	if err := checkpoint.pauseAfterPage(next); err != nil {
		return keys, err
	}
	return keys, nil
}

func shardedSnapshotVersionFromCursor(snapshotPrefix string, cursor string) (int64, bool) {
	marker := snapshotPrefix + "sharded/v"
	if !strings.HasPrefix(cursor, marker) {
		return 0, false
	}
	rest := strings.TrimPrefix(cursor, marker)
	if slash := strings.IndexByte(rest, '/'); slash >= 0 {
		rest = rest[:slash]
	}
	version, err := strconv.ParseInt(rest, 10, 64)
	return version, err == nil && version >= 0
}

func (s *TenantStore) cleanupEntityRecordsLocked(ctx context.Context, tenantID string, checkpoint *gcCheckpointRunner) (int, []string, error) {
	objects, next, skip, err := checkpoint.listPage(ctx, s.Objects, s.entityRecordPrefix(tenantID))
	if err != nil || skip {
		return 0, nil, err
	}
	var keys []string
	for _, object := range objects {
		if err := checkpoint.visit(object); err != nil {
			return len(keys), keys, err
		}
		if _, ok, err := s.entityIDFromRecordKey(tenantID, object.Key); err != nil {
			return len(keys), keys, err
		} else if !ok {
			continue
		}
		removed, err := checkpoint.deleteKey(ctx, s.Objects, object.Key)
		if err != nil {
			return len(keys), keys, err
		}
		if removed {
			keys = append(keys, object.Key)
		}
	}
	return len(keys), keys, checkpoint.pauseAfterPage(next)
}

type taskCleanupReport struct {
	DeletedTasks         int
	DeletedTaskResults   int
	DeletedImportSources int
	DeletedIndexTasks    int
	DeletedKeys          []string
}

func (s *TenantStore) cleanupUnifiedTasksLocked(ctx context.Context, tenantID string, cutoff time.Time, report *taskCleanupReport, checkpoint *gcCheckpointRunner) error {
	prefix := s.taskPrefix(tenantID)
	objects, next, skip, err := checkpoint.listPage(ctx, s.Objects, prefix)
	if err != nil {
		return err
	}
	if skip {
		return nil
	}
	schedule, err := s.BackupAutomationStatus(ctx, tenantID)
	if err != nil {
		return err
	}
	for _, object := range objects {
		if err := checkpoint.visit(object); err != nil {
			return err
		}
		rest := strings.TrimPrefix(object.Key, prefix)
		if strings.Contains(rest, "/") {
			continue
		}
		taskID, ok := taskIDFromKey(object.Key)
		if !ok {
			continue
		}
		data, err := s.Objects.Get(ctx, object.Key)
		if errors.Is(err, ErrNotFound) {
			continue
		}
		if err != nil {
			return err
		}
		if !isParquetBytes(data) {
			continue
		}
		task, err := decodeParquetTask(ctx, data)
		if err != nil {
			continue
		}
		if task.ID == schedule.TaskID || task.TenantID != tenantID ||
			task.ID != taskID ||
			(taskStillActive(task) &&
				(s.ReplicationMode || !s.taskOwnerStopped(task))) ||
			!taskExpired(
				task.StartedAt,
				task.UpdatedAt,
				task.FinishedAt,
				cutoff,
			) {
			continue
		}
		// Local manifests reference the task result as their durable backup.
		// Task retention must not remove either the record or its lookup metadata.
		if task.Type == TaskTypeTenantBackup && task.ResultKey != "" && stringTaskParam(task.Params, "destination") != "object" {
			continue
		}
		if checkpoint.options.DryRun {
			if err := s.planExpiredTaskGroup(
				ctx, tenantID, task, object.Key, checkpoint,
			); err != nil {
				return err
			}
			if checkpoint.checkpoint.Paused {
				return errGCPaused
			}
			continue
		}
		if task.Type == TaskTypeBulkImport {
			sourceKey := stringTaskParam(task.Params, "source_key")
			if sourceKey != "" {
				if err := s.validateImportSourceKey(tenantID, sourceKey); err != nil {
					return err
				}
				deleted, err := checkpoint.deleteExistingKeyIgnoringCursor(
					ctx, s.Objects, sourceKey,
				)
				if gcPaused(err) || checkpoint.checkpoint.Paused {
					checkpoint.pauseBeforeObject(object.Key)
					return errGCPaused
				}
				if err != nil && !errors.Is(err, ErrNotFound) {
					return err
				}
				if deleted {
					report.DeletedImportSources++
					report.DeletedKeys = append(report.DeletedKeys, sourceKey)
				}
			}
		}
		resultKeys := s.expiredTaskResultKeys(tenantID, task)
		for _, resultKey := range resultKeys {
			if err := s.validateTenantObjectKey(tenantID, resultKey); err != nil {
				return err
			}
			deleted, err := checkpoint.deleteExistingKeyIgnoringCursor(
				ctx, s.Objects, resultKey,
			)
			if gcPaused(err) || checkpoint.checkpoint.Paused {
				checkpoint.pauseBeforeObject(object.Key)
				return errGCPaused
			}
			if err != nil && !errors.Is(err, ErrNotFound) {
				return err
			}
			if deleted {
				report.DeletedTaskResults++
				report.DeletedKeys = append(report.DeletedKeys, resultKey)
			}
		}
		deleted, err := checkpoint.deleteKeyIgnoringCursor(
			ctx, s.Objects, object.Key,
		)
		if err != nil {
			return err
		}
		if deleted {
			report.DeletedTasks++
			report.DeletedKeys = append(report.DeletedKeys, object.Key)
		}
		if checkpoint.checkpoint.Paused {
			return errGCPaused
		}
	}
	return checkpoint.pauseAfterPage(next)
}

func (s *TenantStore) cleanupIndexTasksLocked(ctx context.Context, tenantID string, cutoff time.Time, report *taskCleanupReport, checkpoint *gcCheckpointRunner) error {
	prefix := s.indexTaskPrefix(tenantID)
	objects, next, skip, err := checkpoint.listPage(ctx, s.Objects, prefix)
	if err != nil {
		return err
	}
	if skip {
		return nil
	}
	for _, object := range objects {
		if err := checkpoint.visit(object); err != nil {
			return err
		}
		taskID, ok := indexTaskIDFromKey(object.Key)
		if !ok {
			continue
		}
		task, _, err := s.getIndexTaskObjectWithMeta(
			ctx,
			tenantID,
			taskID,
		)
		if errors.Is(err, ErrNotFound) || errors.Is(err, errInvalidIndexTask) {
			continue
		}
		if err != nil {
			return err
		}
		if indexTaskStillActive(task) {
			active, err := s.indexTaskActive(
				ctx,
				tenantID,
				task,
				mutationTime(ctx),
			)
			if err != nil {
				return err
			}
			if active {
				continue
			}
		}
		if !taskExpired(
			task.StartedAt,
			task.UpdatedAt,
			task.FinishedAt,
			cutoff,
		) {
			continue
		}
		deleted, err := checkpoint.deleteKey(ctx, s.Objects, object.Key)
		if err != nil {
			return err
		}
		if deleted {
			report.DeletedIndexTasks++
			report.DeletedKeys = append(report.DeletedKeys, object.Key)
		}
	}
	return checkpoint.pauseAfterPage(next)
}

func taskStillActive(task Task) bool {
	return task.Status == "queued" || task.Status == "running"
}

func indexTaskStillActive(task IndexTask) bool {
	return task.Status == "queued" || task.Status == "running"
}

func taskExpired(startedAt time.Time, updatedAt time.Time, finishedAt time.Time, cutoff time.Time) bool {
	at := finishedAt
	if at.IsZero() {
		at = updatedAt
	}
	if at.IsZero() {
		at = startedAt
	}
	return !at.IsZero() && at.Before(cutoff)
}

func (s *TenantStore) cleanupShardedSnapshotOrphansLocked(ctx context.Context, tenant string, manifest Manifest, checkpoint *gcCheckpointRunner) ([]string, error) {
	prefix := s.snapshotPrefix(tenant) + "sharded/"
	// The older sharded cursor resumes deletion of an entire snapshot version.
	// An orphan scan also visits retained/current/future versions, so its cursor
	// must identify this phase and cannot enter that deletion branch on resume.
	cursorPrefix := s.snapshotPrefix(tenant) + "~sharded-orphans/"
	optionsCursor, reportCursor := checkpoint.options.CheckpointCursor, checkpoint.checkpoint.Cursor
	resume := optionsCursor
	if strings.HasPrefix(resume, cursorPrefix) {
		resume = prefix + strings.TrimPrefix(resume, cursorPrefix)
	}
	checkpoint.options.CheckpointCursor, checkpoint.checkpoint.Cursor = resume, resume
	defer func() {
		checkpoint.options.CheckpointCursor, checkpoint.checkpoint.Cursor = optionsCursor, reportCursor
		if next := checkpoint.checkpoint.NextCursor; checkpoint.checkpoint.Paused && strings.HasPrefix(next, prefix) {
			checkpoint.checkpoint.NextCursor = cursorPrefix + strings.TrimPrefix(next, prefix)
		}
	}()
	objects, next, skip, err := checkpoint.listPage(ctx, s.Objects, prefix)
	if err != nil || skip {
		return nil, err
	}
	var keys []string
	anchors := make(map[int64]bool)
	for _, object := range objects {
		if err := checkpoint.visit(object); err != nil {
			return keys, err
		}
		version, ok := shardedSnapshotVersionFromCursor(s.snapshotPrefix(tenant), object.Key)
		if !ok || manifest.ProtectedSnapshotSelector().ProtectsShardedOrphanVersion(version) {
			continue
		}
		anchored, checked := anchors[version]
		if !checked {
			exists, err := objectExists(ctx, s.Objects, s.snapshotKey(tenant, version))
			if err != nil {
				return keys, err
			}
			anchored = exists
			anchors[version] = anchored
		}
		if anchored {
			continue
		}
		removed, err := checkpoint.deleteKey(ctx, s.Objects, object.Key)
		if err != nil {
			return keys, err
		}
		if removed {
			keys = append(keys, object.Key)
		}
	}
	return keys, checkpoint.pauseAfterPage(next)
}

func (s *TenantStore) cleanupDeadLettersLocked(ctx context.Context, tenantID string, maxAge time.Duration, checkpoint *gcCheckpointRunner) (int, []string, error) {
	prefix := s.tenantObjectPrefix(tenantID) + "ingest/"
	objects, next, skip, err := checkpoint.listPage(ctx, s.Objects, prefix)
	if err != nil {
		return 0, nil, err
	}
	if skip {
		return 0, nil, nil
	}
	cutoff := mutationTime(ctx).Add(-maxAge)
	deleted := 0
	keys := make([]string, 0)
	for _, object := range objects {
		if err := checkpoint.visit(object); err != nil {
			return deleted, keys, err
		}
		if !strings.Contains(object.Key, "/deadletters/") || !strings.HasSuffix(object.Key, ".parquet") {
			continue
		}
		data, err := s.Objects.Get(ctx, object.Key)
		if errors.Is(err, ErrNotFound) {
			continue
		}
		if err != nil {
			return deleted, keys, err
		}
		if !isParquetBytes(data) {
			continue
		}
		letter, err := decodeParquetDeadLetter(ctx, data)
		if err != nil {
			continue
		}
		updated := letter.UpdatedAt
		if updated.IsZero() {
			updated = letter.CreatedAt
		}
		if updated.IsZero() || updated.After(cutoff) {
			continue
		}
		removed, err := checkpoint.deleteKey(ctx, s.Objects, object.Key)
		if err != nil {
			return deleted, keys, err
		}
		if removed {
			deleted++
			keys = append(keys, object.Key)
		}
	}
	return deleted, keys, checkpoint.pauseAfterPage(next)
}
