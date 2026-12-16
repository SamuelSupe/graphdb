package storage

import (
	"context"
	"errors"
	"fmt"
	"path"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

type gcProtectedShardedCache struct {
	manifestVersion    int64
	snapshotVersion    int64
	snapshotCatalogKey string
	keepSnapshots      int
	wmVersion          int64
	pitrAnchor         int64
	wmBaseVersion      int64
	protectedKeys      map[string]struct{}
	ready              bool
}

type GCOptions struct {
	// RunBudget yields at an already completed checkpoint. A single batch
	// still follows the normal GC safety checks and may take longer.
	RunBudget time.Duration
	// UseReceiptHints lets automatic GC retain recent receipts without decoding them.
	// It is never persisted in tasks or used during replicated execution.
	UseReceiptHints     bool
	KeepSnapshots       int
	KeepCoordArchives   int
	DeadLetterMaxAge    time.Duration
	TaskMaxAge          time.Duration
	IngestReceiptMaxAge time.Duration
	RetainHistoryWindow time.Duration
	CleanupIndexOrphans bool
	ReaderMaxAge        time.Duration
	ReaderScanLimit     int
	CheckpointCursor    string
	MaxDeletes          int
	// MaxDuration is a cooperative local run budget, checked between batches
	// after making resumable progress. It never changes replicated deletion sets.
	MaxDuration             time.Duration
	MinObjectAge            time.Duration
	DryRun                  bool
	SkipEntityRecordCleanup bool
	SkipSnapshotCleanup     bool
	listings                map[string]gcListing
	deferListings           bool
	remoteCandidates        bool
	resume                  *gcResumeSession
	listBefore              time.Time
	view                    *gcView
	retainedAdjacency       *gcAdjacencyCache
	fenceCheck              func(context.Context) error
	deterministicTime       bool
	orderedIndex            bool
	deferReaderScan         bool
	automatic               bool
	pitrCutoff              time.Time
	pitrAnchorVersion       int64
	protectedSharded        *gcProtectedShardedCache
}

type GCReport struct {
	readerScanSkipped bool
	// Process-local diagnostics must not enter replicated/persisted task results.
	TraceID     string                `json:"-"`
	ReadViews   GCReadViewDiagnostics `json:"-"`
	FileChanges GCFileChanges         `json:"-"`

	TenantID                            string        `json:"tenant_id"`
	ManifestVersion                     int64         `json:"manifest_version"`
	DeletedSnapshots                    int           `json:"deleted_snapshots"`
	DeletedDeadLetters                  int           `json:"deleted_deadletters"`
	DeletedIngestReceipts               int           `json:"deleted_ingest_receipts"`
	DeletedTasks                        int           `json:"deleted_tasks"`
	DeletedTaskResults                  int           `json:"deleted_task_results"`
	DeletedImportSources                int           `json:"deleted_import_sources"`
	DeletedIndexTasks                   int           `json:"deleted_index_tasks"`
	DeletedEntityRecords                int           `json:"deleted_entity_records"`
	DeletedIndexObjects                 int           `json:"deleted_index_objects"`
	DeletedCoordinatorManifests         int           `json:"deleted_coordinator_manifests"`
	DeletedCoordinatorMetadataSnapshots int           `json:"deleted_coordinator_metadata_snapshots,omitempty"`
	DeletedCoordinatorControlArchives   int           `json:"deleted_coordinator_control_archives,omitempty"`
	DeletedWriteContexts                int           `json:"deleted_write_contexts"`
	ReaderWatermarkVersion              int64         `json:"reader_watermark_version,omitempty"`
	ReaderWatermarkReaders              int           `json:"reader_watermark_readers,omitempty"`
	ReaderWatermarkIgnored              int           `json:"reader_watermark_ignored,omitempty"`
	IndexCleanupAttempt                 bool          `json:"index_cleanup_attempt"`
	CommitCleanupSkippedReason          string        `json:"commit_cleanup_skipped_reason,omitempty"`
	IndexCleanupSkippedReason           string        `json:"index_cleanup_skipped_reason,omitempty"`
	SnapshotCleanupSkippedReason        string        `json:"snapshot_cleanup_skipped_reason,omitempty"`
	IndexCleanupError                   string        `json:"index_cleanup_error,omitempty"`
	CommitCleanup                       CleanupReport `json:"commit_cleanup"`
	DeletedKeys                         []string      `json:"deleted_keys,omitempty"`
	Checkpoint                          GCCheckpoint  `json:"checkpoint,omitempty"`
	listing                             *gcListingRequest
	indexCleanupErr                     error
}

type GCCheckpoint struct {
	ObjectsByKind   GCObjectCounts `json:"-"`
	Cursor          string         `json:"cursor,omitempty"`
	NextCursor      string         `json:"next_cursor,omitempty"`
	LastKey         string         `json:"last_key,omitempty"`
	ScannedPrefixes []string       `json:"scanned_prefixes,omitempty"`
	ScannedKeys     int            `json:"scanned_keys,omitempty"`
	VisitedObjects  int            `json:"visited_objects,omitempty"`
	DeferredFiles   int            `json:"deferred_files,omitempty"`
	// Scheduling hints for a completed S3 pass. Never persist them in a task.
	DeferredGrace       int                `json:"-"`
	GraceRetryAt        time.Time          `json:"-"`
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
	var lastFenceCheck time.Time
	options.fenceCheck = func(checkCtx context.Context) error {
		bound, ok := s.writerFenceFromContext(checkCtx, tenantID)
		if !ok {
			return nil
		}
		now := mutationTime(checkCtx)
		if s.coordStore() != nil {
			now = time.Now().UTC()
		}
		if l, _, has := s.getCachedWriterLeaseAny(tenantID); !has || !writerLeaseMatchesFence(l, bound.fence) || !s.cachedWriterLeaseUsable(l, now) || time.Since(lastFenceCheck) >= 250*time.Millisecond {
			if err := s.ensureBoundWriterLease(checkCtx, tenantID, bound.fence); err != nil {
				return err
			}
			lastFenceCheck = time.Now()
		}
		return nil
	}
	options.view = s.gcView(tenantID)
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
	if options.resume != nil {
		// Binding the writer may invalidate a session held by an old owner.
		s.gcResumeSessions.restorePage(options.resume, options.listings)
	}
	if err := s.initHistoryRetentionLocked(ctx, tenantID, manifest, &options); err != nil {
		return GCReport{}, err
	}
	report = GCReport{TenantID: tenantID, ManifestVersion: manifest.Version, readerScanSkipped: true}
	checkpoint := newGCCheckpointRunner(options)
	// The first batch preserves the public report and heartbeat cleanup. A
	// subsequent listing handoff has no reason to enumerate readers. Never
	// reuse a negative result after releasing either maintenance lock.
	checkpoint.readers = sync.OnceValues(func() (gcReaderWatermark, error) {
		wm, err := s.computeGCReaderWatermark(ctx, tenantID, options)
		report.ReaderWatermarkVersion = wm.version
		report.ReaderWatermarkReaders = wm.readers
		report.ReaderWatermarkIgnored = wm.ignored
		report.readerScanSkipped = false
		return wm, err
	})
	if !options.deferReaderScan {
		if _, err := checkpoint.readerWatermark(); err != nil {
			return GCReport{}, err
		}
	}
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
	// Lexicographical cursor order: commits/ -> control-archives/ -> indexes/ -> ingest/ -> manifests/ -> metadata-snapshots/ -> snapshots/ -> tasks/.
	if s.coordStore() != nil {
		if err := s.cleanupControlArchivesLocked(ctx, tenantID, options, checkpoint, &report); err != nil {
			return finish(err)
		}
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
	if options.DeadLetterMaxAge > 0 || options.IngestReceiptMaxAge > 0 {
		ingestReport, err := s.cleanupIngestRecordsLocked(ctx, tenantID, options, checkpoint)
		report.DeletedDeadLetters = ingestReport.deadLetters
		report.DeletedIngestReceipts = ingestReport.receipts
		report.DeletedKeys = append(report.DeletedKeys, ingestReport.keys...)
		if err != nil {
			return finish(errors.Join(indexErr, err))
		}
	}

	// Lexicographical cursor order: commits/ -> indexes/ -> ingest/ -> manifests/ -> metadata-snapshots/ -> snapshots/ -> tasks/.
	if s.coordStore() != nil {
		if err := s.cleanupCoordArchivesLocked(ctx, tenantID, manifest, options, checkpoint, &report); err != nil {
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

func (s *TenantStore) initHistoryRetentionLocked(ctx context.Context, tenantID string, manifest Manifest, options *GCOptions) error {
	if options.RetainHistoryWindow <= 0 {
		cfg, ok, err := s.GetTenantConfig(ctx, tenantID)
		if err != nil {
			return err
		}
		if !ok || cfg.Maintenance.RetainHistoryWindowSeconds == nil || *cfg.Maintenance.RetainHistoryWindowSeconds <= 0 {
			return nil
		}
		options.RetainHistoryWindow = time.Duration(*cfg.Maintenance.RetainHistoryWindowSeconds) * time.Second
	}
	options.pitrCutoff = mutationTime(ctx).Add(-options.RetainHistoryWindow)
	anchor, err := s.computePITRAnchorSnapshotVersionLocked(ctx, tenantID, manifest, options.pitrCutoff)
	if err != nil {
		return err
	}
	options.pitrAnchorVersion = anchor
	return nil
}

func (o *GCOptions) retainsHistoryCommit(version int64, createdAt, modified time.Time) bool {
	// Without a snapshot at or before the cutoff, the only replay base is
	// version zero. Even commits older than the window are then required.
	return o.RetainHistoryWindow > 0 && (version >= o.pitrAnchorVersion ||
		(!createdAt.IsZero() && !createdAt.Before(o.pitrCutoff)) ||
		modified.IsZero() || !modified.Before(o.pitrCutoff))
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
	// The recursive commits listing would otherwise reread every segment
	// page on resume before the dedicated segment scan reads it again.
	if strings.HasPrefix(cursor, s.commitSegmentPrefix(tenantID)) {
		err := s.cleanupCommitSegmentsLocked(ctx, tenantID, manifest, referenced, &report, checkpoint)
		return report, err
	}
	objects, next, _, err := checkpoint.listPage(ctx, s.Objects, commitPrefix)
	if err != nil {
		return report, err
	}
	if checkpoint.options.remoteCandidates && checkpoint.options.listings != nil {
		// S3 returns flat commits and segments in a single lexical listing.
		// Pass the covered suffix to the segment pass, preserving pagination.
		prefix := s.commitSegmentPrefix(tenantID)
		if cursor < prefix && (next == "" || next >= prefix) {
			start := sort.Search(len(objects), func(i int) bool { return objects[i].Key >= prefix })
			end := start
			for end < len(objects) && strings.HasPrefix(objects[end].Key, prefix) {
				end++
			}
			// Detach a partial slice: a resumable page must not retain the
			// preceding commit keys outside its memory accounting.
			segments := objects[start:end]
			if start != 0 || end != len(objects) {
				segments = append([]ObjectInfo(nil), segments...)
			}
			page := gcListing{limit: checkpoint.scanPageLimit(), items: segments}
			if strings.HasPrefix(next, prefix) {
				page.next = next
			}
			checkpoint.options.listings[prefix] = page
		}
	}
	grace := checkpoint.options.MinObjectAge
	if grace == 0 {
		grace = s.GCGracePeriod
	}
	now := mutationTime(ctx)
	for _, object := range objects {
		if strings.HasPrefix(object.Key, s.commitSegmentPrefix(tenantID)) {
			next = ""
			break
		}
		if err := checkpoint.visit(object); err != nil {
			return report, err
		}
		if _, ok := referenced[object.Key]; ok {
			s.clearGCRetiredKey(object.Key)
			continue
		}
		if checkpoint.deferRetiring(s, object.Key, object.LastModified, now, grace) {
			continue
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
		wm, err := checkpoint.readerWatermark()
		if err != nil {
			return report, err
		}
		if wm.active && wm.version > 0 && wm.version < manifest.Version && (wm.snapshotFloor == 0 || item.Commit.Version > wm.snapshotFloor) {
			checkpoint.deferRecheck(item.Key)
			continue
		}
		if checkpoint.options.retainsHistoryCommit(item.Commit.Version, item.Commit.CreatedAt, object.LastModified) {
			checkpoint.deferRecheck(item.Key)
			continue
		}
		deleted, err := checkpoint.deleteKey(ctx, s.Objects, item.Key)
		if err != nil {
			return report, err
		}
		if deleted {
			s.clearGCRetiredKey(item.Key)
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
	grace := checkpoint.options.MinObjectAge
	if grace == 0 {
		grace = s.GCGracePeriod
	}
	now := mutationTime(ctx)
	type segmentCheck struct {
		object  ObjectInfo
		version int64
		created time.Time
		valid   bool
	}
	for len(objects) > 0 {
		wave, err := checkpoint.visitImmutable(objects, 4)
		if err != nil {
			return err
		}
		objects = objects[len(wave):]
		checks := make([]segmentCheck, 0, len(wave))
		for _, object := range wave {
			if _, ok := referenced[object.Key]; ok {
				s.clearGCRetiredKey(object.Key)
				continue
			}
			if checkpoint.deferRetiring(s, object.Key, object.LastModified, now, grace) {
				continue
			}
			// The automatic sweep does not need to report invalid keys. An
			// active local view is already sufficient reason to defer one.
			if checkpoint.options.remoteCandidates && checkpoint.options.automatic &&
				!checkpoint.options.DryRun && checkpoint.deferPinnedKey(object.Key) {
				continue
			}
			checks = append(checks, segmentCheck{object: object})
		}
		// Keep the last commit's retention inputs, never entire decoded segments.
		if err := runGCChecks(ctx, len(checks), func(readCtx context.Context, i int) error {
			c := &checks[i]
			items, err := s.loadCommitSegment(readCtx, tenantID, CommitSegmentRef{Key: c.object.Key})
			if err == nil && len(items) > 0 {
				last := items[len(items)-1].Commit
				c.version, c.created, c.valid = last.Version, last.CreatedAt, true
			}
			return readCtx.Err()
		}); err != nil {
			return err
		}
		keys := make([]string, 0, len(checks))
		for _, c := range checks {
			key := c.object.Key
			if !c.valid {
				report.InvalidKeys = append(report.InvalidKeys, key)
				continue
			}
			if c.version > manifest.Version {
				report.KeptFuture++
				report.FutureKeys = append(report.FutureKeys, key)
				continue
			}
			if checkpoint.options.remoteCandidates && !checkpoint.options.DryRun && checkpoint.deferPinnedKey(key) {
				continue
			}
			wm, err := checkpoint.readerWatermark()
			if err != nil {
				return err
			}
			if wm.active && wm.version > 0 && wm.version < manifest.Version && (wm.snapshotFloor == 0 || c.version > wm.snapshotFloor) {
				checkpoint.deferRecheck(key)
				continue
			}
			if checkpoint.options.retainsHistoryCommit(c.version, c.created, c.object.LastModified) {
				checkpoint.deferRecheck(key)
				continue
			}
			keys = append(keys, key)
		}
		deleted, err := s.deleteImmutableWave(ctx, checkpoint, keys)
		if err != nil {
			return err
		}
		report.Deleted += len(deleted)
		report.DeletedKeys = append(report.DeletedKeys, deleted...)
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
		Key          string
		Version      int64
		LastModified time.Time
	}
	prefix := s.snapshotPrefix(tenantID)
	checkpoint.addPrefix(prefix)
	if _, skip := checkpoint.pageCursor(prefix); skip && checkpoint.options.remoteCandidates {
		return 0, nil, nil
	}
	// Always compute (or hit cached) COMPLETE protected sharded keys across ALL
	// flat snapshots—including resumed sharded/vN/ and ~sharded-orphans/ cursors—so
	// KeepSnapshots, PITR, reader watermarks, and grace-deferred snapshots can NEVER
	// lose live reused shards (INV-43 / INV-46).
	protectedShardedKeys, wmBaseVersion, protErr := s.resolveProtectedShardedSnapshotStateLocked(ctx, tenantID, manifest, keepSnapshots, checkpoint)
	if protErr != nil {
		return 0, nil, protErr
	}
	deleted := 0
	keys := make([]string, 0)
	pageCursor := ""
	if version, ok := shardedSnapshotVersionFromCursor(prefix, checkpoint.options.CheckpointCursor); ok {
		pageCursor = s.snapshotKey(tenantID, version)
		// A pause can span a new reader heartbeat or a change of retention
		// policy. A child cursor only records progress, never permission
		// to remove a now-retained group or its flat anchor.
		if _, retained := protectedShardedKeys[pageCursor]; retained {
			checkpoint.deferRecheck(pageCursor)
		} else {
			shardedKeys, err := s.deleteShardedSnapshotVersionObjectsLocked(ctx, tenantID, version, protectedShardedKeys, checkpoint)
			keys = append(keys, shardedKeys...)
			if err != nil {
				return deleted, keys, err
			}
			removed, err := checkpoint.deleteExistingKeyIgnoringCursor(ctx, s.Objects, pageCursor)
			if err != nil {
				return deleted, keys, err
			}
			if removed {
				s.clearGCRetiredKey(pageCursor)
				deleted++
				keys = append(keys, pageCursor)
			}
			if checkpoint.checkpoint.Paused {
				return deleted, keys, errGCPaused
			}
		}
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
			items = append(items, snapshotObject{Key: object.Key, Version: version, LastModified: object.LastModified})
		}
		if next == "" || reachedSharded || len(items) > keepSnapshots {
			break
		}
		listCursor = next
	}
	safeCount := max(0, len(items)-keepSnapshots)
	protected := manifest.ProtectedSnapshotSelector()
	wm, err := checkpoint.readerWatermark()
	if err != nil {
		return 0, nil, err
	}
	grace := checkpoint.options.MinObjectAge
	if grace == 0 {
		grace = s.GCGracePeriod
	}
	now := mutationTime(ctx)
	pitrActive := checkpoint.options.RetainHistoryWindow > 0
	pitrCutoff := checkpoint.options.pitrCutoff
	pitrAnchor := checkpoint.options.pitrAnchorVersion
	pitrProtectsSnapshot := func(ver int64, lastMod time.Time) bool {
		if !pitrActive {
			return false
		}
		if pitrAnchor > 0 && ver >= pitrAnchor {
			return true
		}
		// Fail closed on missing LastModified when PITR retention is enabled.
		return lastMod.IsZero() || !lastMod.Before(pitrCutoff)
	}
	for _, item := range items[:safeCount] {
		if protected.ProtectsSnapshotKey(item.Key, item.Version) {
			s.clearGCRetiredKey(item.Key)
			continue
		}
		if pitrProtectsSnapshot(item.Version, item.LastModified) {
			checkpoint.deferRecheck(item.Key)
			continue
		}
		if wm.active && wm.version > 0 && (item.Version >= wm.version || (wmBaseVersion > 0 && item.Version == wmBaseVersion)) {
			checkpoint.deferRecheck(item.Key)
			continue
		}
		if checkpoint.deferRetiring(s, item.Key, item.LastModified, now, grace) {
			continue
		}
		shardedKeys, err := s.deleteShardedSnapshotVersionObjectsLocked(ctx, tenantID, item.Version, protectedShardedKeys, checkpoint)
		keys = append(keys, shardedKeys...)
		if err != nil {
			return deleted, keys, err
		}
		removedSnapshot, err := checkpoint.deleteKey(ctx, s.Objects, item.Key)
		if err != nil {
			return deleted, keys, err
		}
		if removedSnapshot {
			s.clearGCRetiredKey(item.Key)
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
	orphanKeys, err := s.cleanupShardedSnapshotOrphansWithProtectedLocked(ctx, tenantID, manifest, protectedShardedKeys, wmBaseVersion, checkpoint)
	keys = append(keys, orphanKeys...)
	return deleted, keys, err
}

// resolveProtectedShardedSnapshotStateLocked computes (and caches across GC
// batches) the COMPLETE set of immutable sharded snapshot keys referenced by
// EVERY retained snapshot (manifest + KeepSnapshots + PITR + reader watermark +
// GCGracePeriod) so resumed cursors and orphan scans can NEVER delete live
// reused shards (INV-43 / INV-46) and never re-decode catalogs per batch.
func (s *TenantStore) resolveProtectedShardedSnapshotStateLocked(
	ctx context.Context,
	tenantID string,
	manifest Manifest,
	keepSnapshots int,
	checkpoint *gcCheckpointRunner,
) (map[string]struct{}, int64, error) {
	if keepSnapshots < 1 {
		keepSnapshots = 1
	}
	wm, err := checkpoint.readerWatermark()
	if err != nil {
		return nil, 0, err
	}
	pitrAnchor := checkpoint.options.pitrAnchorVersion
	if c := checkpoint.options.protectedSharded; c != nil && c.ready &&
		c.manifestVersion == manifest.Version &&
		c.snapshotVersion == manifest.SnapshotVersion &&
		c.snapshotCatalogKey == manifest.SnapshotCatalogKey &&
		c.keepSnapshots == keepSnapshots &&
		c.wmVersion == wm.version &&
		c.pitrAnchor == pitrAnchor {
		return c.protectedKeys, c.wmBaseVersion, nil
	}

	prefix := s.snapshotPrefix(tenantID)
	type flatSnap struct {
		Key          string
		Version      int64
		LastModified time.Time
	}
	var allFlat []flatSnap
	after := ""
	for {
		if err := ctx.Err(); err != nil {
			return nil, 0, err
		}
		limit := 1000
		var page []ObjectInfo
		var next string
		complete := false
		if after == "" && checkpoint.options.remoteCandidates {
			limit = gcSnapshotFirstPage
			if store := underlyingS3Store(s.Objects); store != nil && !store.delimiterUnsupported.Load() && s.coordStore() == nil {
				page, complete, err = snapshotAnchorPage(ctx, s.Objects, prefix)
				if err != nil {
					return nil, 0, err
				}
			}
		}
		if !complete {
			page, next, err = listObjectPage(ctx, s.Objects, prefix, after, limit)
			if err != nil {
				return nil, 0, err
			}
		}
		reachedSharded := false
		for _, obj := range page {
			if strings.HasPrefix(obj.Key, prefix+"sharded/") {
				reachedSharded = true
				break
			}
			if ver, ok := snapshotIdentityFromKey(obj.Key); ok {
				allFlat = append(allFlat, flatSnap{Key: obj.Key, Version: ver, LastModified: obj.LastModified})
			}
		}
		if reachedSharded || next == "" {
			break
		}
		after = next
	}

	// The complete anchor scan already found the candidates for a short
	// history. Keep its observation boundary identical to prefetchGCListing.
	if checkpoint.options.remoteCandidates && checkpoint.options.deferListings && len(allFlat) <= checkpoint.scanPageLimit() {
		if _, exists := checkpoint.options.listings[prefix]; !exists {
			page := gcListing{limit: checkpoint.scanPageLimit() + keepSnapshots}
			for _, anchor := range allFlat {
				if !checkpoint.options.listBefore.IsZero() && anchor.LastModified.After(checkpoint.options.listBefore) {
					continue
				}
				page.items = append(page.items, ObjectInfo{Key: anchor.Key, LastModified: anchor.LastModified})
			}
			checkpoint.options.listings[prefix] = page
		}
	}
	var wmBaseVersion int64
	if wm.active && wm.version > 0 {
		for _, item := range allFlat {
			if item.Version <= wm.version && item.Version > wmBaseVersion {
				wmBaseVersion = item.Version
			}
		}
	}
	grace := checkpoint.options.MinObjectAge
	if grace == 0 {
		grace = s.GCGracePeriod
	}
	now := mutationTime(ctx)
	pitrActive := checkpoint.options.RetainHistoryWindow > 0
	pitrCutoff := checkpoint.options.pitrCutoff
	protectedSel := manifest.ProtectedSnapshotSelector()
	safeCount := max(0, len(allFlat)-keepSnapshots)
	retainedVersions := make([]int64, 0, keepSnapshots+4)
	for idx, item := range allFlat {
		pitrKeep := pitrActive && ((pitrAnchor > 0 && item.Version >= pitrAnchor) || item.LastModified.IsZero() || !item.LastModified.Before(pitrCutoff))
		wmKeep := wm.active && wm.version > 0 && (item.Version >= wm.version || (wmBaseVersion > 0 && item.Version == wmBaseVersion))
		graceKeep := grace > 0 && s.gcObjectWithinRetirementGrace(item.Key, item.LastModified, now, grace, true)
		if idx >= safeCount || protectedSel.ProtectsSnapshotKey(item.Key, item.Version) || pitrKeep || wmKeep || graceKeep {
			retainedVersions = append(retainedVersions, item.Version)
		}
	}

	protectedKeys, err := s.collectProtectedShardedSnapshotKeysLocked(ctx, tenantID, manifest, retainedVersions)
	if err != nil {
		return nil, 0, err
	}
	for _, version := range retainedVersions {
		protectedKeys[s.snapshotKey(tenantID, version)] = struct{}{}
	}
	if c := checkpoint.options.protectedSharded; c != nil {
		c.manifestVersion = manifest.Version
		c.snapshotVersion = manifest.SnapshotVersion
		c.snapshotCatalogKey = manifest.SnapshotCatalogKey
		c.keepSnapshots = keepSnapshots
		c.wmVersion = wm.version
		c.pitrAnchor = pitrAnchor
		c.wmBaseVersion = wmBaseVersion
		c.protectedKeys = protectedKeys
		c.ready = true
	}
	return protectedKeys, wmBaseVersion, nil
}

// collectProtectedShardedSnapshotKeysLocked gathers every immutable sharded
// snapshot object key (schema, entity pages, edge shards, catalog) referenced
// by the live manifest OR any retained snapshot version using bounded parallel
// catalog reads so incremental dirty-shard compaction can safely reuse older
// shards without GC ever deleting a live reused shard (INV-43). Fails closed.
func (s *TenantStore) collectProtectedShardedSnapshotKeysLocked(ctx context.Context, tenantID string, manifest Manifest, retainedVersions []int64) (map[string]struct{}, error) {
	seenCatalogKeys := make(map[string]struct{}, len(retainedVersions)+2)
	catalogKeys := make([]string, 0, len(retainedVersions)+2)
	enqueue := func(k string) {
		if k == "" {
			return
		}
		if _, dup := seenCatalogKeys[k]; dup {
			return
		}
		seenCatalogKeys[k] = struct{}{}
		catalogKeys = append(catalogKeys, k)
	}
	enqueue(manifest.SnapshotCatalogKey)
	if manifest.SnapshotVersion > 0 {
		enqueue(s.snapshotCatalogKey(tenantID, manifest.SnapshotVersion))
	}
	for _, ver := range retainedVersions {
		if ver > 0 {
			enqueue(s.snapshotCatalogKey(tenantID, ver))
		}
	}
	protected := make(map[string]struct{})
	if len(catalogKeys) == 0 {
		return protected, nil
	}
	var (
		mu       sync.Mutex
		firstErr error
		wg       sync.WaitGroup
		sem      = make(chan struct{}, min(8, len(catalogKeys)))
	)
	for _, ck := range catalogKeys {
		wg.Add(1)
		sem <- struct{}{}
		go func(catalogKey string) {
			defer wg.Done()
			defer func() { <-sem }()
			raw, err := s.Objects.Get(withExpectedObjectNotFound(ctx), catalogKey)
			if errors.Is(err, ErrNotFound) {
				return
			}
			if err != nil {
				mu.Lock()
				if firstErr == nil {
					firstErr = fmt.Errorf("collect protected sharded snapshot keys from %q: %w", catalogKey, err)
				}
				mu.Unlock()
				return
			}
			keys := []string{catalogKey}
			if isParquetBytes(raw) {
				cat, decErr := decodeShardedSnapshotCatalogObject(ctx, raw)
				if decErr != nil {
					mu.Lock()
					if firstErr == nil {
						firstErr = fmt.Errorf("collect protected sharded snapshot keys from %q: %w", catalogKey, decErr)
					}
					mu.Unlock()
					return
				}
				if cat.Schema.Key != "" {
					keys = append(keys, cat.Schema.Key)
				}
				for _, p := range cat.EntityPages {
					if p.Key != "" {
						keys = append(keys, p.Key)
					}
				}
				for _, es := range cat.EdgeShards {
					if es.Key != "" {
						keys = append(keys, es.Key)
					}
				}
			}
			mu.Lock()
			for _, k := range keys {
				protected[k] = struct{}{}
			}
			mu.Unlock()
		}(ck)
	}
	wg.Wait()
	if firstErr != nil {
		return nil, firstErr
	}
	return protected, nil
}

func (s *TenantStore) deleteShardedSnapshotVersionObjectsLocked(ctx context.Context, tenantID string, version int64, protectedKeys map[string]struct{}, checkpoint *gcCheckpointRunner) ([]string, error) {
	prefix := s.snapshotVersionPrefix(tenantID, version) + "/"
	objects, next, skip, err := checkpoint.listPage(ctx, s.Objects, prefix)
	if err != nil {
		return nil, err
	}
	if skip {
		return nil, nil
	}
	// Siblings are independent. Keep the flat anchor in a separate
	// operation, strictly after every eligible child has been handled.
	keys := make([]string, 0, len(objects))
	width := 128
	if store := underlyingS3Store(s.Objects); store != nil && store.deleteBatchUnsupported.Load() {
		width = 1
	}
	for len(objects) != 0 {
		wave, err := checkpoint.visitImmutable(objects, width)
		if err != nil {
			return keys, err
		}
		objects = objects[len(wave):]
		eligible := make([]string, 0, len(wave))
		for _, object := range wave {
			if _, live := protectedKeys[object.Key]; live {
				s.clearGCRetiredKey(object.Key)
				continue
			}
			eligible = append(eligible, object.Key)
		}
		removed, err := s.deleteImmutableWave(ctx, checkpoint, eligible)
		keys = append(keys, removed...)
		if err != nil {
			return keys, err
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
	// Collect source_key and result_key references held by ANY live or non-expired
	// task (e.g., an active retried bulk_import or tenant_backup) so deleting an
	// older failed/canceled attempt never deletes artifacts still needed by a retry.
	protectedRefs := make(map[string]struct{})
	allTasks, listErr := s.Objects.List(ctx, prefix)
	if listErr != nil {
		return listErr
	}
	for _, item := range allTasks {
		rest := strings.TrimPrefix(item.Key, prefix)
		if strings.Contains(rest, "/") {
			continue
		}
		tID, ok := taskIDFromKey(item.Key)
		if !ok {
			continue
		}
		raw, getErr := s.Objects.Get(ctx, item.Key)
		if errors.Is(getErr, ErrNotFound) {
			continue
		}
		if getErr != nil {
			return getErr
		}
		if !isParquetBytes(raw) {
			continue
		}
		t, decErr := decodeParquetTask(ctx, raw)
		if decErr != nil || t.TenantID != tenantID || t.ID != tID {
			continue
		}
		if t.ID == schedule.TaskID ||
			(taskStillActive(t) && !s.taskOwnerStopped(t)) ||
			!taskExpired(t.StartedAt, t.UpdatedAt, t.FinishedAt, cutoff) {
			if sk := stringTaskParam(t.Params, "source_key"); sk != "" {
				protectedRefs[sk] = struct{}{}
			}
			if t.ResultKey != "" {
				protectedRefs[t.ResultKey] = struct{}{}
			}
			for _, ck := range []string{"result_key", "backup_key", "source_result_key"} {
				if v := taskCheckpointString(t, ck); v != "" {
					protectedRefs[v] = struct{}{}
				}
			}
		}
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
			(taskStillActive(task) && !s.taskOwnerStopped(task)) ||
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
				if _, protected := protectedRefs[sourceKey]; protected {
					sourceKey = ""
				}
			}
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
			if _, protected := protectedRefs[resultKey]; protected {
				continue
			}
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
	protected, wmBaseVersion, err := s.resolveProtectedShardedSnapshotStateLocked(ctx, tenant, manifest, checkpoint.options.KeepSnapshots, checkpoint)
	if err != nil {
		return nil, err
	}
	return s.cleanupShardedSnapshotOrphansWithProtectedLocked(ctx, tenant, manifest, protected, wmBaseVersion, checkpoint)
}

func (s *TenantStore) cleanupShardedSnapshotOrphansWithProtectedLocked(ctx context.Context, tenant string, manifest Manifest, protectedKeys map[string]struct{}, wmBaseVersion int64, checkpoint *gcCheckpointRunner) ([]string, error) {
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
	grace := checkpoint.options.MinObjectAge
	if grace == 0 {
		grace = s.GCGracePeriod
	}
	now := mutationTime(ctx)
	wm, err := checkpoint.readerWatermark()
	if err != nil {
		return nil, err
	}
	pitrActive := checkpoint.options.RetainHistoryWindow > 0
	pitrCutoff := checkpoint.options.pitrCutoff
	pitrAnchor := checkpoint.options.pitrAnchorVersion
	for _, object := range objects {
		if err := checkpoint.visit(object); err != nil {
			return keys, err
		}
		if _, live := protectedKeys[object.Key]; live {
			s.clearGCRetiredKey(object.Key)
			continue
		}
		version, ok := shardedSnapshotVersionFromCursor(s.snapshotPrefix(tenant), object.Key)
		if !ok || manifest.ProtectedSnapshotSelector().ProtectsShardedOrphanVersion(version) {
			continue
		}
		if pitrActive && ((pitrAnchor > 0 && version >= pitrAnchor) || object.LastModified.IsZero() || !object.LastModified.Before(pitrCutoff)) {
			checkpoint.deferRecheck(object.Key)
			continue
		}
		if wm.active && wm.version > 0 && (version >= wm.version || (wmBaseVersion > 0 && version == wmBaseVersion)) {
			checkpoint.deferRecheck(object.Key)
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
			s.clearGCRetiredKey(object.Key)
			continue
		}
		if checkpoint.deferRetiring(s, object.Key, object.LastModified, now, grace) {
			continue
		}
		removed, err := checkpoint.deleteKey(ctx, s.Objects, object.Key)
		if err != nil {
			return keys, err
		}
		if removed {
			s.clearGCRetiredKey(object.Key)
			keys = append(keys, object.Key)
		}
	}
	return keys, checkpoint.pauseAfterPage(next)
}

const defaultCoordArchiveKeep = 5

func parseManifestArchiveVersion(prefix, key string) (int64, bool) {
	base := strings.TrimPrefix(key, prefix)
	if !strings.HasSuffix(base, ".parquet") || strings.Contains(base, "/") {
		return 0, false
	}
	verStr, _, ok := strings.Cut(base, "-")
	if !ok {
		return 0, false
	}
	ver, err := strconv.ParseInt(verStr, 10, 64)
	return ver, err == nil && ver >= 0
}

func (s *TenantStore) cleanupCoordArchivesLocked(ctx context.Context, tenantID string, manifest Manifest, options GCOptions, checkpoint *gcCheckpointRunner, report *GCReport) error {
	keep := options.KeepCoordArchives
	if keep <= 0 {
		keep = max(options.KeepSnapshots, defaultCoordArchiveKeep)
	}
	grace := checkpoint.options.MinObjectAge
	if grace == 0 {
		grace = s.GCGracePeriod
	}
	now := mutationTime(ctx)

	// Phase 1: Reclaim historical manifest archives while always keeping at least
	// the newest `keep` archives and never deleting version >= manifest.Version.
	if deleted, keys, err := s.cleanupCoordArchivePrefixLocked(
		ctx,
		s.tenantObjectPrefix(tenantID)+"manifests/",
		keep,
		grace,
		now,
		func(prefix, key string) bool {
			ver, ok := parseManifestArchiveVersion(prefix, key)
			return !ok || ver >= manifest.Version
		},
		checkpoint,
	); true {
		report.DeletedCoordinatorManifests += deleted
		report.DeletedKeys = append(report.DeletedKeys, keys...)
		if err != nil {
			return err
		}
	}

	// Phase 2: Reclaim historical metadata snapshots while keeping the newest `keep`.
	if deleted, keys, err := s.cleanupCoordArchivePrefixLocked(
		ctx,
		s.tenantObjectPrefix(tenantID)+"metadata-snapshots/",
		keep,
		grace,
		now,
		func(prefix, key string) bool {
			base := strings.TrimPrefix(key, prefix)
			return !strings.HasSuffix(base, ".parquet") || strings.Contains(base, "/")
		},
		checkpoint,
	); true {
		report.DeletedCoordinatorMetadataSnapshots += deleted
		report.DeletedKeys = append(report.DeletedKeys, keys...)
		if err != nil {
			return err
		}
	}
	return nil
}

func (s *TenantStore) cleanupCoordArchivePrefixLocked(
	ctx context.Context,
	prefix string,
	keep int,
	grace time.Duration,
	now time.Time,
	isProtected func(prefix, key string) bool,
	checkpoint *gcCheckpointRunner,
) (int, []string, error) {
	checkpoint.addPrefix(prefix)
	cursor := checkpoint.options.CheckpointCursor
	if cursor != "" && !strings.HasPrefix(cursor, prefix) && cursor > prefix {
		return 0, nil, nil
	}
	listCursor := ""
	if strings.HasPrefix(cursor, prefix) {
		listCursor = cursor
	}
	pageLimit := max(keep+1, 256)
	var items []ObjectInfo
	var next string
	for {
		objects, pageNext, err := listObjectPage(ctx, s.Objects, prefix, listCursor, pageLimit)
		if err != nil {
			return 0, nil, err
		}
		next = pageNext
		items = append(items, objects...)
		if next == "" || len(items) > keep {
			break
		}
		listCursor = next
	}
	safeCount := max(0, len(items)-keep)
	deleted := 0
	var keys []string
	for _, obj := range items[:safeCount] {
		if err := checkpoint.visit(obj); err != nil {
			return deleted, keys, err
		}
		if isProtected != nil && isProtected(prefix, obj.Key) {
			continue
		}
		if checkpoint.deferRetiring(s, obj.Key, obj.LastModified, now, grace) {
			continue
		}
		removed, err := checkpoint.deleteKey(ctx, s.Objects, obj.Key)
		if err != nil {
			return deleted, keys, err
		}
		if removed {
			s.clearGCRetiredKey(obj.Key)
			deleted++
			keys = append(keys, obj.Key)
		}
	}
	if checkpoint.checkpoint.Paused {
		return deleted, keys, errGCPaused
	}
	if next != "" {
		resume := next
		if safeCount > 0 {
			resume = items[safeCount-1].Key
		}
		checkpoint.pauseAt(resume)
		return deleted, keys, errGCPaused
	}
	return deleted, keys, nil
}

const defaultControlArchiveKeepPerKey = 2

func (s *TenantStore) cleanupControlArchivesLocked(ctx context.Context, tenantID string, options GCOptions, checkpoint *gcCheckpointRunner, report *GCReport) error {
	prefix := s.tenantObjectPrefix(tenantID) + controlArchivesDirName + "/"
	checkpoint.addPrefix(prefix)
	cursor := checkpoint.options.CheckpointCursor
	if cursor != "" && !strings.HasPrefix(cursor, prefix) && cursor > prefix {
		return nil
	}
	listCursor := ""
	if strings.HasPrefix(cursor, prefix) {
		listCursor = cursor
	}
	grace := checkpoint.options.MinObjectAge
	if grace == 0 {
		grace = s.GCGracePeriod
	}
	now := mutationTime(ctx)

	objects, next, err := listObjectPage(ctx, s.Objects, prefix, listCursor, 512)
	if err != nil {
		return err
	}
	if len(objects) == 0 {
		return nil
	}
	// Group contiguous archive revisions per logical key (<escapedRest>/).
	type archGroup struct {
		dir   string
		items []ObjectInfo
	}
	var groups []archGroup
	for _, obj := range objects {
		relUnder := strings.TrimPrefix(obj.Key, prefix)
		dir, _, ok := strings.Cut(relUnder, "/")
		if !ok || dir == "" {
			continue
		}
		if len(groups) == 0 || groups[len(groups)-1].dir != dir {
			groups = append(groups, archGroup{dir: dir, items: []ObjectInfo{obj}})
		} else {
			groups[len(groups)-1].items = append(groups[len(groups)-1].items, obj)
		}
	}
	// If another page follows, the final group may be truncated across page boundaries;
	// avoid pruning its tail until resumed from the start of that group.
	processCount := len(groups)
	resumeCursor := next
	singleTruncatedGroup := false
	if next != "" && processCount > 0 {
		lastGrp := groups[processCount-1]
		processCount--
		if processCount > 0 {
			prevGrp := groups[processCount-1]
			resumeCursor = prevGrp.items[len(prevGrp.items)-1].Key
		} else {
			// Single group spans >512 revisions: reclaim only up to safeCount and resume
			// right after the last pruned item so the kept tail is re-evaluated with the
			// remaining revisions on the next page (P0-R7-20).
			processCount = 1
			singleTruncatedGroup = true
			if safe := max(0, len(lastGrp.items)-defaultControlArchiveKeepPerKey); safe > 0 && safe < len(lastGrp.items) {
				resumeCursor = lastGrp.items[safe-1].Key
			} else {
				resumeCursor = lastGrp.items[len(lastGrp.items)-1].Key
			}
		}
	}
	var snapRev uint64
	if cs := FindCoordinatedObjectStore(s.Objects); cs != nil {
		snapRev = latestCoordSnapshotRev(ctx, cs.Blobs(), s.Prefix)
	}
	for _, grp := range groups[:processCount] {
		safeCount := max(0, len(grp.items)-defaultControlArchiveKeepPerKey)
		var delTombstone *ObjectInfo
		if !singleTruncatedGroup && len(grp.items) > 0 {
			lastObj := grp.items[len(grp.items)-1]
			if rev, isDel, parsed := parseControlArchiveName(path.Base(lastObj.Key)); parsed && isDel {
				safeCount = max(0, len(grp.items)-1)
				if snapRev > 0 && rev <= snapRev {
					// Retain metadata.parquet / manifest.parquet -del- markers while older
					// snapshots exist in metadata-snapshots/ or manifests/ (P0-R7-20).
					keepTombstone := false
					if grp.dir == "metadata.parquet" {
						if snaps, _, snapErr := listObjectPage(ctx, s.Objects, s.tenantObjectPrefix(tenantID)+"metadata-snapshots/", "", 1); snapErr != nil || len(snaps) > 0 {
							keepTombstone = true
						}
					} else if grp.dir == "manifest.parquet" {
						if manifests, _, manErr := listObjectPage(ctx, s.Objects, s.tenantObjectPrefix(tenantID)+"manifests/", "", 1); manErr != nil || len(manifests) > 0 {
							keepTombstone = true
						}
					}
					if !keepTombstone {
						tomb := lastObj
						delTombstone = &tomb
					}
				}
			}
		}
		allEarlierDeleted := true
		for _, obj := range grp.items[:safeCount] {
			if err := checkpoint.visit(obj); err != nil {
				return err
			}
			if checkpoint.deferRetiring(s, obj.Key, obj.LastModified, now, grace) {
				allEarlierDeleted = false
				continue
			}
			removed, err := checkpoint.deleteKey(ctx, s.Objects, obj.Key)
			if err != nil {
				return err
			}
			if removed {
				s.clearGCRetiredKey(obj.Key)
				report.DeletedCoordinatorControlArchives++
				report.DeletedKeys = append(report.DeletedKeys, obj.Key)
			} else {
				allEarlierDeleted = false
			}
		}
		// Only delete the trailing -del- tombstone AFTER every older revision in the
		// group has actually been removed (never leaving earlier -put- revisions behind
		// when grace/budget defers them) (P0-R7-20).
		if delTombstone != nil && allEarlierDeleted && !checkpoint.checkpoint.Paused {
			obj := *delTombstone
			if err := checkpoint.visit(obj); err != nil {
				return err
			}
			if checkpoint.deferRetiring(s, obj.Key, obj.LastModified, now, grace) {
			} else {
				removed, err := checkpoint.deleteKey(ctx, s.Objects, obj.Key)
				if err != nil {
					return err
				}
				if removed {
					s.clearGCRetiredKey(obj.Key)
					report.DeletedCoordinatorControlArchives++
					report.DeletedKeys = append(report.DeletedKeys, obj.Key)
				}
			}
		}
	}
	if checkpoint.checkpoint.Paused {
		return errGCPaused
	}
	if next != "" {
		checkpoint.pauseAt(resumeCursor)
		return errGCPaused
	}
	return nil
}
