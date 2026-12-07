package storage

import (
	"context"
	"fmt"
	"os"
	"sort"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
)

const gcBatchDeletes = 4096

func (s *TenantStore) RunGC(ctx context.Context, tenantID string, options GCOptions) (report GCReport, err error) {
	if options.IngestReceiptMaxAge < 0 {
		return GCReport{}, fmt.Errorf("%w: ingest receipt max age must be non-negative", ErrInvalidArgument)
	}
	if options.IngestReceiptMaxAge > 0 && s.offlineIngestWAL.dir != "" {
		pending, lock, err := s.offlineIngestWAL.inspect(ctx, tenantID)
		if err != nil {
			return GCReport{}, fmt.Errorf("inspect ingest WAL for offline receipt GC: %w", err)
		}
		if lock != nil {
			defer lock.Close()
		}
		options.pendingReceipts = pending
	} else if options.IngestReceiptMaxAge > 0 {
		options.pendingReceipts, err = replicatedPendingReceipts(ctx, tenantID)
		if err != nil {
			return GCReport{}, err
		}
	}
	started := time.Now()
	ctx, span := startStorageSpan(ctx, "graphdb.storage.gc", tenantTraceAttr(tenantID))
	changes := &gcFileChanges{}
	ctx = context.WithValue(ctx, gcFileChangesKey{}, changes)
	defer func() { s.finishGCObservation(ctx, span, tenantID, options, &report, changes, started, err) }()
	files := s.localFileStore()
	options.orderedIndex = files != nil && !files.replicatedWrites.Load() && !s.ReplicationMode && !IsReplicatedContext(ctx) && supportsGCIndexListing(s.Objects)
	indexPrefix := s.parquetVersionRootPrefix(tenantID)
	if strings.Contains(options.CheckpointCursor, gcIndexVersionsPath+gcIndexCursorMarker) {
		key, _, valid := decodeGCIndexCursor(options.CheckpointCursor)
		if !valid || !options.orderedIndex || gcIndexPrefix(key) != indexPrefix {
			return GCReport{}, fmt.Errorf("%w: invalid or unsupported index GC cursor", ErrInvalidArgument)
		}
	} else if options.orderedIndex && (strings.HasPrefix(options.CheckpointCursor, indexPrefix) || options.CheckpointCursor == strings.TrimSuffix(indexPrefix, "/")) {
		// A legacy lexical cursor cannot prove that numerically earlier versions
		// have been visited. Restart only this phase rather than skipping them.
		options.CheckpointCursor = encodeGCIndexCursor(indexPrefix, indexPrefix, false)
	}
	if files == nil {
		return s.runGCBatch(ctx, tenantID, options)
	}
	initialCursor := options.CheckpointCursor
	var indexCleanupErr error
	var enumeration *gcEnumerationLease
	defer func() {
		// A listing handoff can advance beyond the index prefix. Preserve an
		// earlier catalog failure while independent retention continues.
		if indexCleanupErr != nil {
			report.IndexCleanupError = indexCleanupErr.Error()
			report.Checkpoint.Completed = false
			if err == nil {
				err = indexCleanupErr
			}
		}
		report.listing, report.indexCleanupErr = nil, nil
		sort.Strings(report.DeletedKeys)
		if enumeration != nil {
			checkpoint := report.Checkpoint
			enumeration.finish(checkpoint.NextCursor, err == nil && ctx.Err() == nil &&
				checkpoint.Paused && !checkpoint.Completed && checkpoint.NextCursor != "", time.Now())
			span.SetAttributes(
				attribute.Bool("graphdb.gc.enumeration.resumed", enumeration.resumed),
				attribute.Int("graphdb.gc.enumeration.directory_hits", enumeration.hits),
				attribute.Int("graphdb.gc.enumeration.directory_reads", enumeration.reads),
			)
		}
	}()
	cache := &gcAdjacencyCache{}
	options.retainedAdjacency = cache
	prefix := s.tenantObjectPrefix(tenantID)
	stop := files.OnChange(func(key string) {
		if !strings.HasPrefix(key, prefix) {
			return
		}
		name := strings.TrimPrefix(key, prefix)
		if root, historical := gcRootFile(key, name); root {
			// Historical removal cannot introduce a reference. GC itself removes
			// catalogs; treating those deletions as publication defeats the mark cache.
			if historical {
				if filename, err := files.path(key); err == nil {
					if _, err = os.Lstat(filename); os.IsNotExist(err) {
						return
					}
				}
			}
			cache.generation.Add(1)
		}
	})
	defer stop()
	// Each batch reacquires the read-view and tenant locks, then reloads the
	// manifest and catalogs. A listing is only a candidate list, never a root.
	maxDeletes := max(0, options.MaxDeletes)
	options.MaxDeletes = gcBatchDeletes
	if maxDeletes > 0 {
		options.MaxDeletes = min(options.MaxDeletes, maxDeletes)
	}
	options.listings = make(map[string]gcListing)
	options.replicated = IsReplicatedContext(ctx)
	if !options.replicated {
		options.listBefore = time.Now()
		options.deferListings = true
		enumeration = files.gcEnumeration.acquire(prefix, options, options.listBefore)
		if enumeration != nil {
			options.listBefore = enumeration.session.before
			options.candidateEnumeration = enumeration
		}
	}
	if enumeration == nil {
		options.candidateDirectories = newFileListDirectories()
	}
	ctx = WithFileListPageCache(ctx)
	var admission *taskExecutionAdmission
	if parent, ok := s.taskAdmissionFromContext(ctx); ok {
		parent.release()
		admission = &taskExecutionAdmission{store: s, execution: parent.execution}
		defer func() {
			admission.release()
			if !parent.acquire(ctx) && err == nil {
				err = ctx.Err()
			}
		}()
	}
	for {
		if admission != nil && !admission.acquire(ctx) {
			return report, ctx.Err()
		}
		batch, err := s.runGCBatch(ctx, tenantID, options)
		if admission != nil {
			admission.release()
		}
		mergeGCReport(&report, batch)
		if indexCleanupErr == nil {
			indexCleanupErr = batch.indexCleanupErr
		}
		report.Checkpoint.MaxDeletes = maxDeletes
		used := report.Checkpoint.Deleted + report.Checkpoint.Planned
		// A failed directory sync or other real error must never be hidden by
		// a pending listing. Only a successful paused batch may be resumed.
		if err != nil {
			return report, err
		}
		// Yield only at a resumable boundary, never at an initial listing
		// handoff with no progress. Otherwise every retry could spend its budget
		// loading the same roots without ever visiting an object.
		if !options.replicated && options.MaxDuration > 0 && time.Since(started) >= options.MaxDuration &&
			batch.Checkpoint.Paused && batch.Checkpoint.NextCursor != "" &&
			(s.gcCursorAdvanced(tenantID, initialCursor, batch.Checkpoint.NextCursor) || used > 0) {
			return report, nil
		}
		if listing := batch.listing; listing != nil {
			if maxDeletes > 0 && used >= maxDeletes {
				return report, nil
			}
			options.CheckpointCursor = batch.Checkpoint.NextCursor
			if maxDeletes > 0 {
				options.MaxDeletes = min(gcBatchDeletes, maxDeletes-used)
			}
			if err := s.prefetchGCListing(ctx, tenantID, options, listing); err != nil {
				return report, err
			}
			continue
		}
		if !batch.Checkpoint.Paused || batch.IndexCleanupError != "" || (maxDeletes > 0 && used >= maxDeletes) {
			return report, err
		}
		next := batch.Checkpoint.NextCursor
		if next == "" || (!s.gcCursorAdvanced(tenantID, options.CheckpointCursor, next) && batch.Checkpoint.Deleted+batch.Checkpoint.Planned == 0) {
			return report, fmt.Errorf("gc checkpoint did not advance from %q", options.CheckpointCursor)
		}
		if options.RunBudget > 0 && time.Since(started) >= options.RunBudget {
			sort.Strings(report.DeletedKeys)
			return report, nil
		}
		options.CheckpointCursor = next
		if maxDeletes > 0 {
			options.MaxDeletes = min(gcBatchDeletes, maxDeletes-used)
		}
		// Give waiting foreground operations a turn before requesting exclusivity.
		timer := time.NewTimer(time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return report, ctx.Err()
		case <-timer.C:
		}
	}
}

func gcCursorAdvanced(prev, next string) bool {
	if next == "" || next == prev {
		return false
	}
	if prev == "" {
		return true
	}
	if prevPrefix, prevVer, ok := splitShardedSnapshotCursor(prev); ok {
		if nextPrefix, nextVer, nextSharded := splitShardedSnapshotCursor(next); nextSharded && nextPrefix == prevPrefix {
			return nextVer > prevVer || (nextVer == prevVer && next > prev)
		}
		if strings.HasPrefix(next, prevPrefix) {
			if nextVer, ok := snapshotIdentityFromKey(next); ok {
				return nextVer >= prevVer
			}
			// Transition from sharded/v<N>/... into ~sharded-orphans/ is forward.
			return next > prev
		}
		return next > prevPrefix
	}
	return next > prev
}

func splitShardedSnapshotCursor(cursor string) (snapshotPrefix string, version int64, ok bool) {
	idx := strings.Index(cursor, "/snapshots/sharded/v")
	if idx < 0 {
		return "", 0, false
	}
	snapshotPrefix = cursor[:idx+len("/snapshots/")]
	version, ok = shardedSnapshotVersionFromCursor(snapshotPrefix, cursor)
	return snapshotPrefix, version, ok
}

const gcReportKeySampleLimit = 10000

func appendBoundedKeys(dst []string, src []string) []string {
	if len(src) == 0 || len(dst) >= gcReportKeySampleLimit {
		return dst
	}
	remaining := gcReportKeySampleLimit - len(dst)
	if len(src) > remaining {
		src = src[:remaining]
	}
	return append(dst, src...)
}

func mergeGCReport(total *GCReport, batch GCReport) {
	if total.TenantID == "" {
		*total = batch
		if len(total.DeletedKeys) > gcReportKeySampleLimit {
			total.DeletedKeys = total.DeletedKeys[:gcReportKeySampleLimit]
		}
		if len(total.CommitCleanup.DeletedKeys) > gcReportKeySampleLimit {
			total.CommitCleanup.DeletedKeys = total.CommitCleanup.DeletedKeys[:gcReportKeySampleLimit]
		}
		if len(total.Checkpoint.DeletedKeys) > gcReportKeySampleLimit {
			total.Checkpoint.DeletedKeys = total.Checkpoint.DeletedKeys[:gcReportKeySampleLimit]
		}
		if len(total.Checkpoint.PlannedKeys) > gcReportKeySampleLimit {
			total.Checkpoint.PlannedKeys = total.Checkpoint.PlannedKeys[:gcReportKeySampleLimit]
		}
		return
	}
	total.ManifestVersion = batch.ManifestVersion
	total.DeletedSnapshots += batch.DeletedSnapshots
	total.DeletedDeadLetters += batch.DeletedDeadLetters
	total.DeletedIngestReceipts += batch.DeletedIngestReceipts
	total.DeletedTasks += batch.DeletedTasks
	total.DeletedTaskResults += batch.DeletedTaskResults
	total.DeletedImportSources += batch.DeletedImportSources
	total.DeletedIndexTasks += batch.DeletedIndexTasks
	total.DeletedEntityRecords += batch.DeletedEntityRecords
	total.DeletedIndexObjects += batch.DeletedIndexObjects
	total.DeletedCoordinatorManifests += batch.DeletedCoordinatorManifests
	total.DeletedWriteContexts += batch.DeletedWriteContexts
	total.ReaderWatermarkVersion = batch.ReaderWatermarkVersion
	total.ReaderWatermarkReaders = batch.ReaderWatermarkReaders
	total.ReaderWatermarkIgnored = batch.ReaderWatermarkIgnored
	total.IndexCleanupAttempt = total.IndexCleanupAttempt || batch.IndexCleanupAttempt
	if batch.CommitCleanupSkippedReason != "" {
		total.CommitCleanupSkippedReason = batch.CommitCleanupSkippedReason
	}
	if batch.IndexCleanupSkippedReason != "" {
		total.IndexCleanupSkippedReason = batch.IndexCleanupSkippedReason
	}
	if batch.SnapshotCleanupSkippedReason != "" {
		total.SnapshotCleanupSkippedReason = batch.SnapshotCleanupSkippedReason
	}
	total.IndexCleanupError = batch.IndexCleanupError
	total.DeletedKeys = appendBoundedKeys(total.DeletedKeys, batch.DeletedKeys)
	c, b := &total.CommitCleanup, batch.CommitCleanup
	c.ManifestVersion = b.ManifestVersion
	c.ReferencedKeys = b.ReferencedKeys
	c.Deleted += b.Deleted
	c.KeptFuture += b.KeptFuture
	c.DeletedKeys = appendBoundedKeys(c.DeletedKeys, b.DeletedKeys)
	c.FutureKeys = appendBoundedKeys(c.FutureKeys, b.FutureKeys)
	c.InvalidKeys = appendBoundedKeys(c.InvalidKeys, b.InvalidKeys)
	cp, bp := &total.Checkpoint, batch.Checkpoint
	cp.NextCursor, cp.LastKey = bp.NextCursor, bp.LastKey
	cp.ScannedKeys += bp.ScannedKeys
	cp.VisitedObjects += bp.VisitedObjects
	cp.DeferredFiles += bp.DeferredFiles
	cp.DeferredReadViews += bp.DeferredReadViews
	cp.DeferredRootChanges += bp.DeferredRootChanges
	mergeGCObjectCounts(&cp.ObjectsByKind, bp.ObjectsByKind)
	cp.ReadViewBarrier = cp.ReadViewBarrier.Merge(bp.ReadViewBarrier)
	cp.SkippedByCursor += bp.SkippedByCursor
	cp.Deleted += bp.Deleted
	cp.Planned += bp.Planned
	cp.DeletedKeys = appendBoundedKeys(cp.DeletedKeys, bp.DeletedKeys)
	cp.PlannedKeys = appendBoundedKeys(cp.PlannedKeys, bp.PlannedKeys)
	cp.FailedKeys = appendBoundedKeys(cp.FailedKeys, bp.FailedKeys)
	for _, prefix := range bp.ScannedPrefixes {
		found := false
		for _, seen := range cp.ScannedPrefixes {
			if seen == prefix {
				found = true
				break
			}
		}
		if !found {
			cp.ScannedPrefixes = append(cp.ScannedPrefixes, prefix)
		}
	}
	cp.Paused, cp.Completed = bp.Paused, bp.Completed
}

// A snapshot group visits sharded/vN/... before its padded flat snapshot key.
// Raw object-key order reverses at the anchor and at decimal boundaries (v9 ->
// v10). Compare traversal positions, while still rejecting a genuinely stalled
// scan. Orphan-snapshot and other prefix cursors keep their existing order.
func (s *TenantStore) gcCursorAdvanced(tenant, previous, next string) bool {
	_, _, previousIndex := decodeGCIndexCursor(previous)
	_, _, nextIndex := decodeGCIndexCursor(next)
	if previousIndex || nextIndex {
		return compareGCIndexPositions(previous, next) < 0
	}
	position := func(cursor string) string {
		prefix := s.snapshotPrefix(tenant)
		if version, ok := shardedSnapshotVersionFromCursor(prefix, cursor); ok {
			child := strings.TrimPrefix(cursor, s.snapshotVersionPrefix(tenant, version)+"/")
			return s.snapshotKey(tenant, version) + "/0/" + child
		}
		if strings.HasPrefix(cursor, prefix) && !strings.Contains(strings.TrimPrefix(cursor, prefix), "/") {
			if _, ok := snapshotIdentityFromKey(cursor); ok {
				return cursor + "/1"
			}
		}
		return cursor
	}
	return position(next) > position(previous)
}
