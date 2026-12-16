package storage

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"
)

const (
	gcBatchDeletes      = 4096
	gcResumeMaxSessions = 256
	gcResumeSessionTTL  = 5 * time.Minute
)

type gcResumePolicy struct {
	keepSnapshots, keepCoordArchives         int
	deadLetterAge, taskAge, receiptAge       time.Duration
	readerAge, minObjectAge, historyWindow   time.Duration
	skipSnapshots                            bool
	readerLimit                              int
	cleanupIndexes, dryRun, skipEntityRecord bool
}

func newGCResumePolicy(options GCOptions) gcResumePolicy {
	return gcResumePolicy{
		keepSnapshots:     options.KeepSnapshots,
		keepCoordArchives: options.KeepCoordArchives,
		deadLetterAge:     options.DeadLetterMaxAge,
		taskAge:           options.TaskMaxAge,
		receiptAge:        options.IngestReceiptMaxAge,
		readerAge:         options.ReaderMaxAge,
		minObjectAge:      options.MinObjectAge,
		historyWindow:     options.RetainHistoryWindow,
		skipSnapshots:     options.SkipSnapshotCleanup,
		readerLimit:       options.ReaderScanLimit,
		cleanupIndexes:    options.CleanupIndexOrphans,
		dryRun:            options.DryRun,
		skipEntityRecord:  options.SkipEntityRecordCleanup,
	}
}

type gcResumeSession struct {
	prefix     string
	policy     gcResumePolicy
	cursor     string
	before     time.Time
	touched    time.Time
	inUse      bool
	pagePrefix string
	page       gcListing
	pageBytes  int
}

func gcResumePageBytes(page gcListing) int {
	n := cap(page.items)*80 + len(page.after) + len(page.next)
	for _, item := range page.items {
		n += len(item.Key) + len(item.ETag)
	}
	return n
}

type gcResumeSessionCache struct {
	mu       sync.Mutex
	sessions map[string]*gcResumeSession
}

func (c *gcResumeSessionCache) acquire(prefix string, options GCOptions, now time.Time) *gcResumeSession {
	c.mu.Lock()
	defer c.mu.Unlock()
	for key, session := range c.sessions {
		if !session.inUse && now.Sub(session.touched) >= gcResumeSessionTTL {
			delete(c.sessions, key)
		}
	}
	policy := newGCResumePolicy(options)
	if previous := c.sessions[prefix]; previous != nil {
		if previous.inUse {
			return nil
		}
		if options.CheckpointCursor != "" && previous.cursor == options.CheckpointCursor && previous.policy == policy {
			previous.inUse = true
			return previous
		}
		delete(c.sessions, prefix)
	}
	if len(c.sessions) >= gcResumeMaxSessions {
		var oldestKey string
		var oldestTime time.Time
		for key, session := range c.sessions {
			if !session.inUse && (oldestKey == "" || session.touched.Before(oldestTime)) {
				oldestKey, oldestTime = key, session.touched
			}
		}
		if oldestKey == "" {
			return nil
		}
		delete(c.sessions, oldestKey)
	}
	if c.sessions == nil {
		c.sessions = make(map[string]*gcResumeSession)
	}
	session := &gcResumeSession{
		prefix:  prefix,
		policy:  policy,
		before:  now,
		touched: now,
		inUse:   true,
	}
	c.sessions[prefix] = session
	return session
}

func (c *gcResumeSessionCache) invalidate(prefix string) {
	c.mu.Lock()
	delete(c.sessions, prefix)
	c.mu.Unlock()
}

// Only candidate names and object metadata travel across a yield. Roots,
// reader watermarks, retention decisions and authorization never do.
func (c *gcResumeSessionCache) restorePage(session *gcResumeSession, listings map[string]gcListing) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.sessions[session.prefix] == session && session.pagePrefix != "" {
		listings[session.pagePrefix] = session.page
		session.pagePrefix, session.page = "", gcListing{}
	}
}

func (s *TenantStore) resumableGCPage(tenant, cursor string, options GCOptions) (string, gcListing) {
	if !options.remoteCandidates || cursor == "" {
		return "", gcListing{}
	}
	// Do not cache snapshot anchors, catalog roots, or any page used for a
	// negative proof. Select the most specific prefix for nested segments.
	for _, prefix := range []string{s.commitSegmentPrefix(tenant), s.commitPrefix(tenant), s.parquetVersionRootPrefix(tenant), s.reverseIndexPrefix(tenant), s.tenantObjectPrefix(tenant) + "ingest/"} {
		if !strings.HasPrefix(cursor, prefix) {
			continue
		}
		page, ok := options.listings[prefix]
		if ok && page.err == nil && page.after <= cursor && (page.next == "" || cursor < page.next) &&
			len(page.items) <= gcRemotePageSize && page.limit > 0 {
			return prefix, page
		}
		break
	}
	return "", gcListing{}
}

func (c *gcResumeSessionCache) finish(session *gcResumeSession, cursor string, keep bool, now time.Time, prefix string, page gcListing) {
	if session == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.sessions[session.prefix] != session {
		return
	}
	if !keep {
		delete(c.sessions, session.prefix)
		return
	}
	if prefix != "" {
		// Bound retained page data separately from the small cursor cache.
		bytes := gcResumePageBytes(page)
		for _, other := range c.sessions {
			if other.pagePrefix != "" {
				bytes += other.pageBytes
			}
		}
		if bytes <= 8<<20 {
			session.pagePrefix, session.page = prefix, page
			session.pageBytes = gcResumePageBytes(page)
		}
	}
	session.cursor = cursor
	session.touched = now
	session.inUse = false
}

// RunMaintenanceGC resumes automatic work without producing a separate
// public reader inventory at every scheduler yield. Any retirement or
// deletion requiring readers still resolves them anew inside that lock slice.
func (s *TenantStore) RunMaintenanceGC(ctx context.Context, tenantID string, options GCOptions) (GCReport, error) {
	options.UseReceiptHints = true
	options.automatic = true
	if s.s3IndexOptimizations && !options.DryRun && options.CheckpointCursor != "" && !hasExplicitMutationTime(ctx) {
		options.deferReaderScan = true
	}
	return s.RunGC(ctx, tenantID, options)
}

func (s *TenantStore) RunGC(ctx context.Context, tenantID string, options GCOptions) (report GCReport, err error) {
	if options.IngestReceiptMaxAge < 0 {
		return GCReport{}, fmt.Errorf("%w: ingest receipt max age must be non-negative", ErrInvalidArgument)
	}
	started := time.Now()
	ctx, span := startStorageSpan(ctx, "graphdb.storage.gc", tenantTraceAttr(tenantID))
	changes := &gcFileChanges{}
	ctx = context.WithValue(ctx, gcFileChangesKey{}, changes)
	defer func() { s.finishGCObservation(ctx, span, tenantID, options, &report, changes, started, err) }()
	options.orderedIndex = false
	indexPrefix := s.parquetVersionRootPrefix(tenantID)
	if strings.Contains(options.CheckpointCursor, gcIndexVersionsPath+gcIndexCursorMarker) {
		key, _, valid := decodeGCIndexCursor(options.CheckpointCursor)
		if !valid || !options.orderedIndex || gcIndexPrefix(key) != indexPrefix {
			return GCReport{}, fmt.Errorf("%w: invalid or unsupported index GC cursor", ErrInvalidArgument)
		}
	}
	options.deterministicTime = hasExplicitMutationTime(ctx)
	options.remoteCandidates = s.s3IndexOptimizations && !options.deterministicTime
	if !hasRandomAccessObjectStore(s.Objects) {
		return s.runGCBatch(ctx, tenantID, options)
	}
	initialCursor := options.CheckpointCursor
	var indexCleanupErr error
	var resumeSession *gcResumeSession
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
		if resumeSession != nil {
			cp := report.Checkpoint
			prefix, page := s.resumableGCPage(tenantID, cp.NextCursor, options)
			s.gcResumeSessions.finish(resumeSession, cp.NextCursor,
				err == nil && ctx.Err() == nil && cp.Paused && !cp.Completed && cp.NextCursor != "",
				time.Now(), prefix, page)
		}
	}()
	// Each batch reacquires the read-view and tenant locks, then reloads the
	// manifest and catalogs. A listing is only a candidate list, never a root.
	maxDeletes := max(0, options.MaxDeletes)
	options.MaxDeletes = gcBatchDeletes
	if maxDeletes > 0 {
		options.MaxDeletes = min(options.MaxDeletes, maxDeletes)
	}
	cache := &gcAdjacencyCache{}
	options.retainedAdjacency = cache
	options.protectedSharded = &gcProtectedShardedCache{}
	prefix := s.tenantObjectPrefix(tenantID)
	if source, ok := unwrapTenantMigrationStore(s.Objects).(interface{ OnChange(func(string)) func() }); ok {
		stop := source.OnChange(func(key string) {
			if !strings.HasPrefix(key, prefix) {
				return
			}
			name := strings.TrimPrefix(key, prefix)
			if root, historical := gcRootFile(key, name); root {
				if historical {
					if exists, existsErr := objectExists(context.Background(), s.Objects, key); existsErr == nil && !exists {
						return
					}
				}
				cache.generation.Add(1)
			}
		})
		defer stop()
	}
	options.listings = make(map[string]gcListing)
	if !options.deterministicTime {
		options.listBefore = time.Now()
		options.deferListings = true
		resumeSession = s.gcResumeSessions.acquire(prefix, options, options.listBefore)
		if resumeSession != nil {
			options.listBefore = resumeSession.before
			if options.remoteCandidates {
				options.resume = resumeSession
			}
		}
	}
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
	var lastListing gcListingRequest
	hasLastListing := false
	for {
		if admission != nil && !admission.acquire(ctx) {
			return report, ctx.Err()
		}
		batch, err := s.runGCBatch(ctx, tenantID, options)
		options.deferReaderScan = options.remoteCandidates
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
		if !options.deterministicTime && options.MaxDuration > 0 && time.Since(started) >= options.MaxDuration &&
			batch.Checkpoint.Paused && batch.Checkpoint.NextCursor != "" &&
			(s.gcCursorAdvanced(tenantID, initialCursor, batch.Checkpoint.NextCursor) || used > 0) {
			return report, nil
		}
		if listing := batch.listing; listing != nil {
			if hasLastListing && *listing == lastListing && batch.Checkpoint.Deleted+batch.Checkpoint.Planned == 0 {
				return report, fmt.Errorf("gc listing did not advance for prefix %q after %q", listing.prefix, listing.after)
			}
			lastListing, hasLastListing = *listing, true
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
		hasLastListing = false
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

func gcRootFile(key, relative string) (root, historical bool) {
	switch relative {
	case "manifest.parquet", "indexes/catalog.parquet", "extensions/v1.1/reverse-index/catalog.json":
		return true, false
	}
	if isVersionedIndexCatalogKey(key) {
		return true, true
	}
	return false, false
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
	total.DeletedCoordinatorMetadataSnapshots += batch.DeletedCoordinatorMetadataSnapshots
	total.DeletedCoordinatorControlArchives += batch.DeletedCoordinatorControlArchives
	total.DeletedWriteContexts += batch.DeletedWriteContexts
	if !batch.readerScanSkipped {
		total.ReaderWatermarkVersion = batch.ReaderWatermarkVersion
		total.ReaderWatermarkReaders = batch.ReaderWatermarkReaders
		total.ReaderWatermarkIgnored = batch.ReaderWatermarkIgnored
	}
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
	mergeGCCheckpoint(&total.Checkpoint, batch.Checkpoint)
}

func mergeGCCheckpoint(cp *GCCheckpoint, bp GCCheckpoint) {
	cp.NextCursor, cp.LastKey = bp.NextCursor, bp.LastKey
	cp.ScannedKeys += bp.ScannedKeys
	cp.VisitedObjects += bp.VisitedObjects
	cp.DeferredFiles += bp.DeferredFiles
	cp.DeferredGrace += bp.DeferredGrace
	if !bp.GraceRetryAt.IsZero() && (cp.GraceRetryAt.IsZero() || bp.GraceRetryAt.Before(cp.GraceRetryAt)) {
		cp.GraceRetryAt = bp.GraceRetryAt
	}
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
			child := strings.TrimPrefix(strings.TrimPrefix(cursor, s.snapshotVersionPrefix(tenant, version)), "/")
			return s.snapshotKey(tenant, version) + "/0/" + child
		}
		if strings.HasPrefix(cursor, prefix) && !strings.Contains(strings.TrimPrefix(cursor, prefix), "/") {
			if _, ok := flatSnapshotVersion(prefix, cursor); ok {
				return cursor + "/1"
			}
		}
		return cursor
	}
	return position(next) > position(previous)
}
