package maintenance

import (
	"context"
	"errors"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/storage"
)

const (
	defaultMaintenanceGCMaxDeletes = 1024
	maintenanceGCRunBudget         = 250 * time.Millisecond
	maintenanceGCYield             = 10 * time.Millisecond
	maintenanceGCBusyRetry         = time.Second
	maintenanceGCErrorRetry        = 5 * time.Second
	maintenanceGCMaxErrorRetry     = time.Minute
	maintenanceGCDeferredRetry     = 30 * time.Second
	maintenanceGCDeferredRescan    = 5 * time.Minute
	maintenanceGCDiscoveryInterval = 30 * time.Second
	maintenanceGCPressureInterval  = time.Minute
)

type gcWorkState struct {
	running, queued, deferred bool
	dispatched                bool
	retryAt                   time.Time
	retryDelay                time.Duration
	// Periodic deadlines may move when configuration or disk pressure changes;
	// continuation, busy, error and read-view retries must keep their backoff.
	periodic        bool
	interval        time.Duration
	policy          gcRetentionPolicy
	policySet       bool
	readViewBarrier *storage.GCReadViewBarrier
	rescanAt        time.Time
}

type gcRetentionPolicy struct {
	keepSnapshots                int
	deadLetterMaxAge, taskMaxAge int64
	ingestReceiptMaxAge          int64
	cleanupIndexOrphans          bool
}

func gcPolicy(config storage.TenantMaintenanceConfig) gcRetentionPolicy {
	return gcRetentionPolicy{
		keepSnapshots:       max(1, intValue(config.KeepSnapshots, 1)),
		deadLetterMaxAge:    int64Value(config.DeadLetterMaxAgeSeconds, 0),
		taskMaxAge:          int64Value(config.TaskMaxAgeSeconds, 0),
		ingestReceiptMaxAge: int64Value(config.IngestReceiptMaxAgeSeconds, int64(storage.DefaultIngestReceiptMaxAge/time.Second)),
		cleanupIndexOrphans: boolPtrValue(config.CleanupIndexOrphans, true),
	}
}

// Resolve the process policy before selecting/resuming a retention cursor.
// Never persist an inherited value into tenant configuration.
func (s *Runner) effectiveGCConfig(config storage.TenantMaintenanceConfig) storage.TenantMaintenanceConfig {
	maxAge := s.IngestReceiptMaxAge
	if maxAge <= 0 {
		maxAge = storage.DefaultIngestReceiptMaxAge
	}
	seconds := int64Value(config.IngestReceiptMaxAgeSeconds, int64(maxAge/time.Second))
	if s.IngestReceiptGCEnabled != nil && !*s.IngestReceiptGCEnabled {
		seconds = 0
	}
	config.IngestReceiptMaxAgeSeconds = &seconds
	return config
}

func (s *Runner) scheduleGC(ctx context.Context, tenant string, now time.Time, config storage.TenantMaintenanceConfig, report *MaintenanceReport, tenantReport *TenantMaintenanceReport) {
	config = s.effectiveGCConfig(config)
	if config.GCIntervalSeconds == nil || *config.GCIntervalSeconds <= 0 {
		s.forgetGC(tenant)
		return
	}
	state := &s.maintenance
	state.mu.Lock()
	started := state.gcStarted
	if started {
		work := state.gcWorkFor(tenant)
		work.interval = time.Duration(*config.GCIntervalSeconds) * time.Second
		if !work.running && !work.dispatched && (!work.queued || work.periodic) {
			if last, completed := state.lastGC[tenant]; completed && state.gcCursor[tenant] == "" && !work.deferred {
				state.queuePeriodicGC(tenant, last.Add(state.gcInterval(work.interval)))
			} else {
				state.queueGC(tenant, max(0, time.Until(work.retryAt)))
			}
		}
	}
	state.mu.Unlock()
	if !started {
		// Keep the explicit one-shot Run API synchronous. The background loop
		// uses bounded GC workers, independent of slow usage scans/compaction.
		s.maybeRunGC(ctx, tenant, now, config, report, tenantReport)
	}
}

func (s *Runner) maybeRunGC(ctx context.Context, tenantID string, now time.Time, config storage.TenantMaintenanceConfig, report *MaintenanceReport, tenantReport *TenantMaintenanceReport) {
	config = s.effectiveGCConfig(config)
	if config.GCIntervalSeconds == nil || *config.GCIntervalSeconds <= 0 {
		s.forgetGC(tenantID)
		return
	}
	interval := time.Duration(*config.GCIntervalSeconds) * time.Second
	cursor, ok := s.claimGC(tenantID, now, interval, gcPolicy(config))
	if !ok {
		return
	}
	ctx, release, ok := s.enterScheduledMaintenance(ctx, tenantID, "gc", report, tenantReport)
	if !ok {
		s.retryGC(tenantID, false)
		return
	}
	defer release()
	started := time.Now()
	keepSnapshots := intValue(config.KeepSnapshots, 1)
	gcReport, err := s.Store.RunGC(ctx, tenantID, storage.GCOptions{
		UseReceiptHints:     true,
		KeepSnapshots:       keepSnapshots,
		DeadLetterMaxAge:    time.Duration(int64Value(config.DeadLetterMaxAgeSeconds, 0)) * time.Second,
		TaskMaxAge:          time.Duration(int64Value(config.TaskMaxAgeSeconds, 0)) * time.Second,
		IngestReceiptMaxAge: time.Duration(int64Value(config.IngestReceiptMaxAgeSeconds, 0)) * time.Second,
		CleanupIndexOrphans: boolPtrValue(config.CleanupIndexOrphans, true),
		CheckpointCursor:    cursor,
		MaxDeletes:          defaultMaintenanceGCMaxDeletes,
		MaxDuration:         maintenanceGCRunBudget,
	})
	fields := map[string]any{
		"gc_trace_id":     gcReport.TraceID,
		"objects_by_kind": gcReport.Checkpoint.ObjectsByKind,
		"deleted_files":   gcReport.FileChanges.DeletedFiles, "deleted_directories": gcReport.FileChanges.DeletedDirectories,
		"active_read_views": gcReport.ReadViews.Active, "retired_keys": gcReport.ReadViews.RetiredKeys,
		"oldest_read_view_age_seconds": gcReport.ReadViews.OldestAgeSeconds,
		"oldest_read_view_trace_id":    gcReport.ReadViews.OldestTraceID, "oldest_read_view_span_id": gcReport.ReadViews.OldestSpanID,
		"commit_cleanup_skipped_reason":   gcReport.CommitCleanupSkippedReason,
		"index_cleanup_skipped_reason":    gcReport.IndexCleanupSkippedReason,
		"snapshot_cleanup_skipped_reason": gcReport.SnapshotCleanupSkippedReason,
		"index_cleanup_error":             gcReport.IndexCleanupError,
		"keep_snapshots":                  keepSnapshots, "manifest_version": gcReport.ManifestVersion,
		"deleted_snapshots": gcReport.DeletedSnapshots, "deleted_commits": gcReport.CommitCleanup.Deleted,
		"deleted_deadletters": gcReport.DeletedDeadLetters, "deleted_tasks": gcReport.DeletedTasks,
		"deleted_ingest_receipts":        gcReport.DeletedIngestReceipts,
		"ingest_receipt_max_age_seconds": int64Value(config.IngestReceiptMaxAgeSeconds, 0),
		"deleted_index_objects":          gcReport.DeletedIndexObjects, "deleted_objects": gcReport.Checkpoint.Deleted,
		"visited_objects": gcReport.Checkpoint.VisitedObjects, "deferred_files": gcReport.Checkpoint.DeferredFiles,
		"deferred_read_views": gcReport.Checkpoint.DeferredReadViews, "deferred_root_changes": gcReport.Checkpoint.DeferredRootChanges,
		"cursor": cursor, "next_cursor": gcReport.Checkpoint.NextCursor,
		"paused": gcReport.Checkpoint.Paused, "completed": gcReport.Checkpoint.Completed,
		"duration_ms": float64(time.Since(started)) / float64(time.Millisecond),
	}
	if err != nil {
		// Do not acknowledge a partial cursor on errors: a failed directory
		// barrier must be retried from the last successful checkpoint.
		s.retryGC(tenantID, true)
		if gcTenantGone(err) {
			s.forgetGC(tenantID)
		}
		report.addError(tenantID, "gc", err)
		s.auditError("maintenance_gc_failed", tenantID, err, fields)
		return
	}
	s.markGC(tenantID, now.Add(time.Since(started)), gcReport.Checkpoint)
	s.maintenance.mu.Lock()
	if work := s.maintenance.gcWork[tenantID]; work != nil {
		fields["next_run_at"] = work.retryAt
		fields["gc_interval_seconds"] = s.maintenance.gcInterval(work.interval).Seconds()
	}
	fields["inode_pressure"] = s.maintenance.gcInodePressure
	s.maintenance.mu.Unlock()
	report.GCRuns++
	tenantReport.GCRun = true
	s.auditInfo("maintenance_gc_completed", tenantID, fields)
}

func (s *Runner) claimGC(tenant string, now time.Time, interval time.Duration, policy gcRetentionPolicy) (string, bool) {
	state := &s.maintenance
	state.mu.Lock()
	defer state.mu.Unlock()
	work := state.gcWorkFor(tenant)
	if work.running || (!work.periodic && time.Now().Before(work.retryAt)) {
		return "", false
	}
	work.interval = interval
	interval = state.gcInterval(interval)
	// A sharded snapshot cursor authorizes finishing a previously selected
	// group. Changed retention invalidates that selection, so start a fresh
	// pass rather than deleting a snapshot the new policy intends to retain.
	if work.policySet && work.policy != policy {
		delete(state.gcCursor, tenant)
		delete(state.lastGC, tenant)
		work.deferred = false
		work.readViewBarrier, work.rescanAt = nil, time.Time{}
	}
	work.policy, work.policySet = policy, true
	if state.gcCursor[tenant] == "" {
		// A completed pass already visited every candidate. Rechecking the same
		// long-lived readers needs no directory scan or maintenance slot. New
		// readers do not extend this barrier; periodically rescan even if an old
		// reader is stuck, so unrelated newly reclaimable objects still progress.
		if now.Before(work.rescanAt) && work.readViewBarrier.Pending() {
			state.queueGC(tenant, maintenanceGCDeferredRetry)
			return "", false
		}
		work.readViewBarrier, work.rescanAt = nil, time.Time{}
	}
	if last, ok := state.lastGC[tenant]; ok && state.gcCursor[tenant] == "" && !work.deferred && now.Before(last.Add(interval)) {
		if state.gcStarted {
			state.queuePeriodicGC(tenant, last.Add(interval))
		}
		return "", false
	}
	work.periodic = false
	work.running = true
	return state.gcCursor[tenant], true
}

func (s *state) gcWorkFor(tenant string) *gcWorkState {
	if s.gcWork == nil {
		s.gcWork = make(map[string]*gcWorkState)
	}
	if s.gcWork[tenant] == nil {
		s.gcWork[tenant] = &gcWorkState{}
	}
	return s.gcWork[tenant]
}

// The queue contains at most one entry per tenant. Successful partial runs go
// to its tail, so a large tenant cannot monopolize the continuation worker.
func (s *state) queueGC(tenant string, delay time.Duration) {
	s.queueGCAt(tenant, time.Now().Add(delay), false)
}

func (s *state) queuePeriodicGC(tenant string, at time.Time) {
	s.queueGCAt(tenant, at, true)
}

func (s *state) queueGCAt(tenant string, at time.Time, periodic bool) {
	work := s.gcWorkFor(tenant)
	if work.queued && work.retryAt.Equal(at) && work.periodic == periodic {
		return
	}
	work.retryAt, work.periodic = at, periodic
	if !work.queued {
		work.queued = true
		s.gcQueue = append(s.gcQueue, tenant)
	}
	s.wakeGC()
}

// Broadcast queue changes: a single buffered notification would wake only one
// idle worker when several tenants are queued together. Called under mu.
func (s *state) wakeGC() {
	if s.gcWake != nil {
		close(s.gcWake)
	}
	s.gcWake = make(chan struct{})
}

func (s *Runner) markGC(tenant string, now time.Time, checkpoint storage.GCCheckpoint) {
	state := &s.maintenance
	state.mu.Lock()
	defer state.mu.Unlock()
	work := state.gcWorkFor(tenant)
	work.running, work.retryDelay = false, 0
	work.deferred = work.deferred || checkpoint.DeferredFiles > 0
	work.readViewBarrier = work.readViewBarrier.Merge(checkpoint.ReadViewBarrier)
	if state.gcCursor == nil {
		state.gcCursor = make(map[string]string)
	}
	if checkpoint.Paused && checkpoint.NextCursor != "" {
		state.gcCursor[tenant] = checkpoint.NextCursor
		state.queueGC(tenant, 0)
		return
	}
	delete(state.gcCursor, tenant)
	if work.deferred || !checkpoint.Completed {
		// Remember pins seen in earlier batches until the entire pass ends.
		// A fresh pass rechecks them without spinning on a long-lived reader.
		work.deferred = false
		work.rescanAt = now.Add(maintenanceGCDeferredRescan)
		delete(state.lastGC, tenant)
		state.queueGC(tenant, maintenanceGCDeferredRetry)
		return
	}
	if state.lastGC == nil {
		state.lastGC = make(map[string]time.Time)
	}
	state.lastGC[tenant] = now
	work.readViewBarrier, work.rescanAt = nil, time.Time{}
	work.retryAt = time.Time{}
	if state.gcStarted && work.interval > 0 {
		state.queuePeriodicGC(tenant, now.Add(state.gcInterval(work.interval)))
	}
}

func (s *Runner) retryGC(tenant string, failed bool) {
	state := &s.maintenance
	state.mu.Lock()
	defer state.mu.Unlock()
	work := state.gcWorkFor(tenant)
	work.running = false
	delay := maintenanceGCBusyRetry
	if failed {
		work.retryDelay = min(maintenanceGCMaxErrorRetry, max(maintenanceGCErrorRetry, work.retryDelay*2))
		delay = work.retryDelay
	}
	state.queueGC(tenant, delay)
}

func (s *Runner) forgetGC(tenant string) {
	state := &s.maintenance
	state.mu.Lock()
	defer state.mu.Unlock()
	if work := state.gcWork[tenant]; work != nil && work.running {
		return
	}
	if work := state.gcWork[tenant]; work != nil && work.dispatched {
		// Keep the reservation until the worker finishes configuration/error
		// handling, even when the tenant was disabled or removed meanwhile.
		*work = gcWorkState{dispatched: true}
	} else {
		delete(state.gcWork, tenant)
	}
	delete(state.gcCursor, tenant)
	delete(state.lastGC, tenant)
	// Remove stale entries before a later re-enabled tenant can be queued.
	for i := 0; i < len(state.gcQueue); {
		if state.gcQueue[i] == tenant {
			state.gcQueue = append(state.gcQueue[:i], state.gcQueue[i+1:]...)
		} else {
			i++
		}
	}
}

func gcTenantGone(err error) bool {
	return errors.Is(err, storage.ErrNotFound) || errors.Is(err, storage.ErrTenantDeleted) ||
		errors.Is(err, storage.ErrTenantDisabled) || errors.Is(err, storage.ErrTenantMetadataMissing)
}

func (s *Runner) nextGC(now time.Time) (tenant string, wait time.Duration, wake <-chan struct{}) {
	state := &s.maintenance
	state.mu.Lock()
	defer state.mu.Unlock()
	if state.gcWake == nil {
		state.gcWake = make(chan struct{})
	}
	wait, wake = time.Minute, state.gcWake
	for range len(state.gcQueue) {
		tenant := state.gcQueue[0]
		state.gcQueue = state.gcQueue[1:]
		work := state.gcWork[tenant]
		if work == nil {
			continue
		}
		if delay := work.retryAt.Sub(now); delay > 0 || work.running || work.dispatched {
			state.gcQueue = append(state.gcQueue, tenant)
			if work.running || work.dispatched {
				delay = max(delay, maintenanceGCBusyRetry)
			}
			wait = min(wait, delay)
			continue
		}
		work.queued = false
		work.dispatched = true
		return tenant, 0, wake
	}
	return "", wait, wake
}

func (s *Runner) finishGCDispatch(tenant string) {
	state := &s.maintenance
	state.mu.Lock()
	defer state.mu.Unlock()
	if work := state.gcWork[tenant]; work != nil {
		work.dispatched = false
		if work.queued {
			state.wakeGC()
		} else if !work.policySet && !work.running {
			delete(state.gcWork, tenant)
		}
	}
}

func (s *Runner) runGCWorker(ctx context.Context) {
	for ctx.Err() == nil {
		tenant, wait, wake := s.nextGC(time.Now())
		if tenant != "" {
			s.resumeGC(ctx, tenant)
			s.finishGCDispatch(tenant)
			wait, wake = maintenanceGCYield, nil
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-wake:
			timer.Stop()
		case <-timer.C:
		}
	}
}

func (s *Runner) resumeGC(ctx context.Context, tenant string) {
	// Reload retention and enablement on every turn; a continuation never runs
	// a usage scan, compaction or index rebuild and never carries stale roots.
	config, _, err := s.Store.GetTenantConfig(ctx, tenant)
	if err != nil {
		s.auditError("maintenance_gc_failed", tenant, err, map[string]any{"phase": "tenant_config"})
		if gcTenantGone(err) {
			s.forgetGC(tenant)
		} else {
			state := &s.maintenance
			state.mu.Lock()
			state.queueGC(tenant, maintenanceGCErrorRetry)
			state.mu.Unlock()
		}
		return
	}
	config = storage.TenantConfigWithDefaults(config)
	report, tenantReport := MaintenanceReport{}, TenantMaintenanceReport{TenantID: tenant}
	s.maybeRunGC(ctx, tenant, time.Now().UTC(), config.Maintenance, &report, &tenantReport)
}
