package maintenance

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/SamuelSupe/graphdb/v2/internal/storage"
)

type Runner struct {
	Store       *storage.TenantStore
	Usage       func(context.Context, string) (storage.TenantUsageReport, error)
	Audit       func(event, tenant string, err error, fields map[string]any)
	GC          GCConfig
	maintenance state
}

type GCConfig struct {
	MaxDeletes              int
	RunBudget               time.Duration
	ContinuationInterval    time.Duration
	InodePressureInterval   time.Duration
	InodePressureMultiplier int64
}

func DefaultGCConfig() GCConfig {
	return GCConfig{
		MaxDeletes:              4096,
		RunBudget:               2 * time.Second,
		ContinuationInterval:    time.Second,
		InodePressureInterval:   30 * time.Second,
		InodePressureMultiplier: 2,
	}
}

func (s *Runner) gcConfig() GCConfig {
	if s.GC == (GCConfig{}) {
		return DefaultGCConfig()
	}
	config := s.GC
	defaults := DefaultGCConfig()
	if config.ContinuationInterval <= 0 {
		config.ContinuationInterval = defaults.ContinuationInterval
	}
	if config.InodePressureMultiplier <= 0 {
		config.InodePressureMultiplier = defaults.InodePressureMultiplier
	}
	return config
}

func (s *Runner) tenantUsage(ctx context.Context, tenant string) (storage.TenantUsageReport, error) {
	if s.Usage != nil {
		return s.Usage(ctx, tenant)
	}
	return s.Store.TenantUsage(ctx, tenant)
}

func (s *Runner) auditError(event, tenant string, err error, fields map[string]any) {
	if s.Audit != nil {
		s.Audit(event, tenant, err, fields)
	}
}

func (s *Runner) auditInfo(event, tenant string, fields map[string]any) {
	s.auditError(event, tenant, nil, fields)
}

type state struct {
	mu        sync.Mutex
	lastGC    map[string]time.Time
	gcCursor  map[string]string
	gcRetryAt map[string]time.Time
}

const gcContinuationRetryBackoff = 30 * time.Second

const autoCompactObjectMinTail = 16

type MaintenanceReport struct {
	StartedAt      time.Time                 `json:"started_at"`
	FinishedAt     time.Time                 `json:"finished_at"`
	TenantsChecked int                       `json:"tenants_checked"`
	Compacted      int                       `json:"compacted"`
	GCRuns         int                       `json:"gc_runs"`
	IndexRebuilds  int                       `json:"index_rebuilds"`
	Errors         []MaintenanceError        `json:"errors,omitempty"`
	Tenants        []TenantMaintenanceReport `json:"tenants,omitempty"`
}

type TenantMaintenanceReport struct {
	TenantID        string                          `json:"tenant_id"`
	Backup          *storage.BackupAutomationStatus `json:"backup,omitempty"`
	Manifest        int64                           `json:"manifest"`
	CommitTail      int                             `json:"commit_tail"`
	Compacted       bool                            `json:"compacted,omitempty"`
	CompactReason   string                          `json:"compact_reason,omitempty"`
	GCRun           bool                            `json:"gc_run,omitempty"`
	IndexStatus     string                          `json:"index_status,omitempty"`
	IndexTaskID     string                          `json:"index_task_id,omitempty"`
	IndexTaskReused bool                            `json:"index_task_reused,omitempty"`
	Skipped         string                          `json:"skipped,omitempty"`
	StorageFindings []StorageLayoutFinding          `json:"storage_findings,omitempty"`
}

type StorageLayoutFinding struct {
	Code      string `json:"code"`
	Target    string `json:"target"`
	Current   int64  `json:"current"`
	Threshold int64  `json:"threshold"`
	Action    string `json:"action"`
}

type MaintenanceError struct {
	TenantID string `json:"tenant_id,omitempty"`
	Action   string `json:"action"`
	Message  string `json:"message"`
}

func (s *Runner) Start(ctx context.Context, interval time.Duration) {
	if interval <= 0 || s.Store == nil {
		return
	}
	// Run full multi-tenant sweeps independently from fast receipt packing and
	// inode-pressure/GC continuation so a slow compaction cannot starve them.
	s.Store.StartBackground(ctx, func(ctx context.Context) {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				_ = s.Run(ctx, time.Now().UTC())
			}
		}
	})
	if s.Store.LocalReceiptPackingEnabled() {
		s.Store.StartBackground(ctx, func(ctx context.Context) {
			receipts := time.NewTicker(time.Second)
			defer receipts.Stop()
			packs := map[string]receiptPackProgress{}
			var discovery receiptPackDiscovery
			receiptOffset := 0
			for {
				select {
				case <-ctx.Done():
					return
				case <-receipts.C:
					s.packLocalReceipts(ctx, &discovery, packs, &receiptOffset)
				}
			}
		})
	}
	s.Store.StartBackground(ctx, func(ctx context.Context) {
		gc := s.gcConfig()
		followup := time.NewTicker(gc.ContinuationInterval)
		defer followup.Stop()
		var pressureTick <-chan time.Time
		if gc.InodePressureInterval > 0 {
			pressure := time.NewTicker(gc.InodePressureInterval)
			defer pressure.Stop()
			pressureTick = pressure.C
		}
		gcOffset := 0
		for {
			select {
			case <-ctx.Done():
				return
			case <-pressureTick:
				_ = s.run(ctx, time.Now().UTC(), true)
			case <-followup.C:
				s.continueGC(ctx, &gcOffset)
			}
		}
	})
}

type receiptPackProgress struct {
	revision uint64
	cursor   string
	retryAt  time.Time
}

type receiptPackDiscovery struct {
	done    bool
	retryAt time.Time
}

func (s *Runner) packLocalReceipts(ctx context.Context, discovery *receiptPackDiscovery, packs map[string]receiptPackProgress, offset *int) {
	if !discovery.done && !time.Now().Before(discovery.retryAt) {
		list, cancel := context.WithTimeout(ctx, 5*time.Second)
		err := s.Store.QueueExistingLocalReceiptPacks(list)
		cancel()
		if err == nil {
			discovery.done = true
		} else if ctx.Err() == nil {
			discovery.retryAt = time.Now().Add(30 * time.Second)
			s.auditError("receipt_pack_list_failed", "", err, map[string]any{"retry_at": discovery.retryAt.UTC()})
		}
	}
	work, cancel := context.WithTimeout(ctx, 750*time.Millisecond)
	defer cancel()
	pending := s.Store.PendingLocalReceiptPacks()
	for tenant := range packs {
		if _, ok := pending[tenant]; !ok {
			delete(packs, tenant)
		}
	}
	tenants := slices.Sorted(maps.Keys(pending))
	for count := 0; count < len(tenants) && work.Err() == nil; count++ {
		tenant := tenants[*offset%len(tenants)]
		*offset = (*offset + 1) % len(tenants)
		progress := packs[tenant]
		if time.Now().Before(progress.retryAt) {
			continue
		}
		if progress.revision == 0 {
			progress.revision = pending[tenant]
		}
		next, _, err := s.Store.PackLocalReceipts(work, tenant, progress.cursor)
		if err != nil {
			if work.Err() == nil {
				s.auditError("receipt_pack_failed", tenant, err, nil)
				progress.retryAt = time.Now().Add(30 * time.Second)
			}
			packs[tenant] = progress
			continue
		}
		if next == "" {
			s.Store.CompleteLocalReceiptPack(tenant, progress.revision)
			delete(packs, tenant)
		} else {
			progress.cursor = next
			packs[tenant] = progress
		}
	}
}

// Continue one tenant per tick, rotating across the active cursors. A
// continuation uses the existing GC cursor and maintenance admission.
func (s *Runner) continueGC(ctx context.Context, offset *int) {
	now := time.Now()
	state := &s.maintenance
	state.mu.Lock()
	ready := false
	for tenant := range state.gcCursor {
		if !now.Before(state.gcRetryAt[tenant]) {
			ready = true
			break
		}
	}
	state.mu.Unlock()
	if !ready {
		return
	}
	opCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	tenants, err := s.Store.ListManagedTenants(opCtx)
	if err != nil {
		s.auditError("maintenance_gc_list_failed", "", err, nil)
		return
	}
	state.mu.Lock()
	for tenant := range state.gcCursor {
		if _, managed := slices.BinarySearch(tenants, tenant); !managed {
			delete(state.gcCursor, tenant)
			delete(state.gcRetryAt, tenant)
		}
	}
	for tenant := range state.gcRetryAt {
		if _, managed := slices.BinarySearch(tenants, tenant); !managed {
			delete(state.gcRetryAt, tenant)
		}
	}
	state.mu.Unlock()
	now = time.Now()
	for range tenants {
		tenant := tenants[*offset%len(tenants)]
		*offset = (*offset + 1) % len(tenants)
		if s.gcCursor(tenant) == "" || now.Before(s.gcRetryAfter(tenant)) {
			continue
		}
		config, _, err := s.Store.GetTenantConfig(opCtx, tenant)
		if err != nil {
			s.auditError("maintenance_gc_config_failed", tenant, err, nil)
			if opCtx.Err() == nil {
				s.deferGCContinuation(tenant, now.Add(gcContinuationRetryBackoff))
			}
			continue
		}
		config = storage.TenantConfigWithDefaults(config)
		if int64Value(config.Maintenance.GCIntervalSeconds, 0) <= 0 {
			state.mu.Lock()
			delete(state.gcCursor, tenant)
			delete(state.gcRetryAt, tenant)
			state.mu.Unlock()
			continue
		}
		var runReport MaintenanceReport
		var tenantReport TenantMaintenanceReport
		s.maybeRunGC(opCtx, tenant, now, config.Maintenance, false, &runReport, &tenantReport)
		if len(runReport.Errors) > 0 && opCtx.Err() == nil {
			s.deferGCContinuation(tenant, now.Add(gcContinuationRetryBackoff))
		}
		return
	}
}

func (s *Runner) Run(ctx context.Context, now time.Time) MaintenanceReport {
	return s.run(ctx, now, false)
}

func (s *Runner) run(ctx context.Context, now time.Time, pressureOnly bool) (report MaintenanceReport) {
	report.StartedAt = now
	defer func() {
		report.FinishedAt = time.Now().UTC()
	}()
	if s.Store == nil {
		return report
	}
	inodePressure := s.inodePressure(ctx)
	if pressureOnly && !inodePressure {
		return report
	}
	tenants, err := s.Store.ListManagedTenants(ctx)
	if err != nil {
		report.addError("", "list_tenants", err)
		return report
	}
	state := &s.maintenance
	state.mu.Lock()
	for tenant := range state.gcCursor {
		if _, managed := slices.BinarySearch(tenants, tenant); !managed {
			delete(state.gcCursor, tenant)
		}
	}
	for tenant := range state.lastGC {
		if _, managed := slices.BinarySearch(tenants, tenant); !managed {
			delete(state.lastGC, tenant)
		}
	}
	for tenant := range state.gcRetryAt {
		if _, managed := slices.BinarySearch(tenants, tenant); !managed {
			delete(state.gcRetryAt, tenant)
		}
	}
	state.mu.Unlock()
	for _, tenantID := range tenants {
		if err := ctx.Err(); err != nil {
			report.addError(tenantID, "context", err)
			break
		}
		if pressureOnly && s.gcCursor(tenantID) != "" {
			continue
		}
		tenantCtx, cancelTenant := context.WithTimeout(ctx, 2*time.Minute)
		tenantReport := s.maintainTenant(tenantCtx, tenantID, now, inodePressure, pressureOnly, &report)
		cancelTenant()
		report.TenantsChecked++
		report.Tenants = append(report.Tenants, tenantReport)
	}
	return report
}

func (s *Runner) inodePressure(ctx context.Context) bool {
	gc := s.gcConfig()
	if gc.InodePressureInterval <= 0 {
		return false
	}
	disk, err := s.Store.DiskSpace(ctx)
	return err == nil && disk.InodesKnown && disk.MinimumFreeInodes > 0 &&
		disk.AvailableInodes/gc.InodePressureMultiplier < disk.MinimumFreeInodes
}

func (s *Runner) maintainTenant(ctx context.Context, tenantID string, now time.Time, inodePressure, pressureOnly bool, report *MaintenanceReport) TenantMaintenanceReport {
	manifest, err := s.Store.CurrentManifest(ctx, tenantID)
	if err != nil {
		report.addError(tenantID, "manifest", err)
		return TenantMaintenanceReport{TenantID: tenantID, Skipped: "manifest_error"}
	}
	tenantReport := TenantMaintenanceReport{TenantID: tenantID, Manifest: manifest.Version, CommitTail: storage.ManifestCommitTailLength(manifest)}
	if uninitializedManifest(manifest) {
		tenantReport.Skipped = "uninitialized"
		return tenantReport
	}
	config, configured, err := s.Store.GetTenantConfig(ctx, tenantID)
	if err != nil {
		report.addError(tenantID, "tenant_config", err)
		tenantReport.Skipped = "tenant_config_error"
		return tenantReport
	}
	if !configured {
		config = storage.DefaultTenantConfig()
	} else {
		config = storage.TenantConfigWithDefaults(config)
	}
	if pressureOnly {
		s.maybeRunGC(ctx, tenantID, now, config.Maintenance, inodePressure, report, &tenantReport)
		return tenantReport
	}
	state, err := s.Store.ScheduleObjectBackup(ctx, tenantID, now)
	if boolValue(config.Backup.Enabled) || state.TaskID != "" || err != nil {
		state = state.Public()
		tenantReport.Backup = &state
		if err != nil {
			report.addError(tenantID, "backup_schedule", err)
			s.auditError("backup_schedule_failed", tenantID, err, nil)
		}
	}
	manifest = s.maybeAutoCompact(ctx, tenantID, manifest, config.Maintenance, report, &tenantReport)
	s.maybeRunGC(ctx, tenantID, now, config.Maintenance, inodePressure, report, &tenantReport)
	tenantReport.StorageFindings = s.storageLayoutFindings(ctx, tenantID, config.Maintenance, report)
	s.RebuildIndexesIfNeeded(ctx, tenantID, config.Indexes, report, &tenantReport)
	tenantReport.Manifest = manifest.Version
	tenantReport.CommitTail = storage.ManifestCommitTailLength(manifest)
	return tenantReport
}

func (s *Runner) maybeAutoCompact(ctx context.Context, tenantID string, manifest storage.Manifest, config storage.TenantMaintenanceConfig, report *MaintenanceReport, tenantReport *TenantMaintenanceReport) storage.Manifest {
	if !boolValue(config.AutoCompact) {
		return manifest
	}
	decision := s.CompactDecision(ctx, tenantID, manifest, config, report)
	if !decision.Compact {
		return manifest
	}
	ctx, release, ok := s.enterScheduledMaintenance(ctx, tenantID, "compact", report, tenantReport)
	if !ok {
		return manifest
	}
	defer release()
	next, err := s.Store.Compact(ctx, tenantID)
	if err != nil {
		report.addError(tenantID, "compact", err)
		s.auditError("maintenance_compact_failed", tenantID, err, map[string]any{"reason": decision.Reason, "current": decision.Current, "threshold": decision.Threshold})
		return manifest
	}
	report.Compacted++
	tenantReport.Compacted = true
	tenantReport.CompactReason = decision.Reason
	s.auditInfo("maintenance_compact_applied", tenantID, map[string]any{"version": next.Version, "reason": decision.Reason, "current": decision.Current, "threshold": decision.Threshold})
	return next
}

type CompactDecision struct {
	Compact   bool
	Reason    string
	Current   int64
	Threshold int64
}

func (s *Runner) CompactDecision(ctx context.Context, tenantID string, manifest storage.Manifest, config storage.TenantMaintenanceConfig, report *MaintenanceReport) CompactDecision {
	tailThreshold := intValue(config.CompactCommitTailThreshold, 1000)
	tailLength := storage.ManifestCommitTailLength(manifest)
	if tailThreshold > 0 && tailLength >= tailThreshold {
		return CompactDecision{Compact: true, Reason: "commit_tail", Current: int64(tailLength), Threshold: int64(tailThreshold)}
	}
	// Compaction cannot reduce historical object inventory once the current
	// version is already snapshotted. Retention/GC owns those old objects.
	if tailLength == 0 && manifest.Version == manifest.SnapshotVersion && manifest.SnapshotKey != "" && manifest.SnapshotCatalogKey != "" {
		return CompactDecision{}
	}
	// Historical objects remain after compaction until retention removes them.
	// Require a meaningful amount of new tail data before object-count/byte
	// heuristics can trigger another compaction. The explicit tail threshold
	// above still wins when operators configure a lower threshold.
	if manifest.SnapshotKey != "" && tailLength < autoCompactObjectMinTail {
		return CompactDecision{}
	}
	objectThreshold := intValue(config.CompactObjectCountThreshold, 0)
	bytesThreshold := int64Value(config.CompactBytesThreshold, 0)
	smallObjectThreshold := intValue(config.SmallFileObjectThreshold, 0)
	smallBytesThreshold := int64Value(config.SmallFileBytesThreshold, 0)
	if objectThreshold <= 0 && bytesThreshold <= 0 && (smallObjectThreshold <= 0 || smallBytesThreshold <= 0) {
		return CompactDecision{}
	}
	usage, err := s.tenantUsage(ctx, tenantID)
	if err != nil {
		report.addError(tenantID, "tenant_usage", err)
		s.auditError("maintenance_usage_failed", tenantID, err, map[string]any{})
		return CompactDecision{}
	}
	if objectThreshold > 0 && usage.ObjectCount >= objectThreshold {
		return CompactDecision{Compact: true, Reason: "object_count", Current: int64(usage.ObjectCount), Threshold: int64(objectThreshold)}
	}
	if bytesThreshold > 0 && usage.TotalBytes >= bytesThreshold {
		return CompactDecision{Compact: true, Reason: "total_bytes", Current: usage.TotalBytes, Threshold: bytesThreshold}
	}
	if smallObjectThreshold > 0 && smallBytesThreshold > 0 && usage.ObjectCount >= smallObjectThreshold {
		averageBytes := int64(0)
		if usage.ObjectCount > 0 {
			averageBytes = usage.TotalBytes / int64(usage.ObjectCount)
		}
		if averageBytes <= smallBytesThreshold {
			return CompactDecision{Compact: true, Reason: "small_files", Current: int64(usage.ObjectCount), Threshold: int64(smallObjectThreshold)}
		}
	}
	return CompactDecision{}
}

func (s *Runner) maybeRunGC(ctx context.Context, tenantID string, now time.Time, config storage.TenantMaintenanceConfig, inodePressure bool, report *MaintenanceReport, tenantReport *TenantMaintenanceReport) {
	if config.GCIntervalSeconds == nil || *config.GCIntervalSeconds <= 0 {
		return
	}
	gc := s.gcConfig()
	interval := time.Duration(*config.GCIntervalSeconds) * time.Second
	if inodePressure {
		interval = min(interval, gc.InodePressureInterval)
	}
	if !tenantReport.Compacted && !s.gcDue(tenantID, now, interval) {
		return
	}
	ctx, release, ok := s.enterScheduledMaintenance(ctx, tenantID, "gc", report, tenantReport)
	if !ok {
		return
	}
	defer release()
	keepSnapshots := intValue(config.KeepSnapshots, 1)
	gcReport, err := s.Store.RunGC(ctx, tenantID, storage.GCOptions{
		KeepSnapshots:       keepSnapshots,
		DeadLetterMaxAge:    time.Duration(int64Value(config.DeadLetterMaxAgeSeconds, 0)) * time.Second,
		TaskMaxAge:          time.Duration(int64Value(config.TaskMaxAgeSeconds, 0)) * time.Second,
		CleanupIndexOrphans: boolPtrValue(config.CleanupIndexOrphans, true),
		CheckpointCursor:    s.gcCursor(tenantID),
		MaxDeletes:          gc.MaxDeletes,
		RunBudget:           gc.RunBudget,
	})
	if err != nil {
		if strings.Contains(err.Error(), "gc checkpoint") {
			s.clearGCCursor(tenantID)
		}
		report.addError(tenantID, "gc", err)
		s.auditError("maintenance_gc_failed", tenantID, err, map[string]any{"keep_snapshots": keepSnapshots})
		return
	}
	s.markGC(tenantID, now, gcReport.Checkpoint)
	report.GCRuns++
	tenantReport.GCRun = true
	s.auditInfo("maintenance_gc_completed", tenantID, map[string]any{
		"manifest_version":    gcReport.ManifestVersion,
		"deleted_snapshots":   gcReport.DeletedSnapshots,
		"deleted_deadletters": gcReport.DeletedDeadLetters,
		"deleted_tasks":       gcReport.DeletedTasks,
		"deleted_commits":     gcReport.CommitCleanup.Deleted,
		"deleted_objects":     gcReport.Checkpoint.Deleted,
		"deferred_files":      gcReport.Checkpoint.DeferredFiles,
		"paused":              gcReport.Checkpoint.Paused,
		"inode_pressure":      inodePressure,
	})
}

func (s *Runner) RebuildIndexesIfNeeded(ctx context.Context, tenantID string, config storage.TenantIndexConfig, report *MaintenanceReport, tenantReport *TenantMaintenanceReport) {
	autoRebuild := boolValue(config.AutoRebuild)
	rebuildOnStale := boolValue(config.RebuildOnStale)
	if !autoRebuild && !rebuildOnStale {
		return
	}
	health, err := s.Store.IndexHealthWithOptions(ctx, tenantID, storage.IndexHealthOptions{})
	if err != nil {
		report.addError(tenantID, "index_health", err)
		s.auditError("maintenance_index_health_failed", tenantID, err, map[string]any{})
		return
	}
	tenantReport.IndexStatus = health.Status
	// A local commit publishes its manifest before its ordered index update.
	// Rebuilding during that interval duplicates work and throttles new writes.
	if health.Updating {
		return
	}
	if !shouldRebuildIndex(health.Status, autoRebuild, rebuildOnStale) {
		return
	}
	task, err := s.Store.StartIndexRebuild(ctx, tenantID)
	if err != nil {
		report.addError(tenantID, "index_rebuild", err)
		s.auditError("maintenance_index_rebuild_failed", tenantID, err, map[string]any{"status": health.Status})
		return
	}
	report.IndexRebuilds++
	tenantReport.IndexTaskID = task.ID
	tenantReport.IndexTaskReused = task.Phase != "queued"
	s.auditInfo("maintenance_index_rebuild_started", tenantID, map[string]any{"task_id": task.ID, "status": health.Status})
}

func (s *Runner) enterScheduledMaintenance(ctx context.Context, tenantID string, action string, report *MaintenanceReport, tenantReport *TenantMaintenanceReport) (context.Context, func(), bool) {
	ctx, release, err := s.Store.TryAcquireMaintenanceContext(ctx, tenantID)
	if err == nil {
		return ctx, release, true
	}
	if errors.Is(err, storage.ErrMaintenanceBusy) {
		if tenantReport.Skipped == "" {
			tenantReport.Skipped = "maintenance_busy"
		}
		return ctx, nil, false
	}
	report.addError(tenantID, action+"_admission", err)
	return ctx, nil, false
}

func (s *Runner) storageLayoutFindings(ctx context.Context, tenantID string, config storage.TenantMaintenanceConfig, report *MaintenanceReport) []StorageLayoutFinding {
	if intValue(config.EntityPageSplitThreshold, 0) <= 0 &&
		intValue(config.EntityPageMergeThreshold, 0) <= 0 &&
		intValue(config.EdgeShardSplitThreshold, 0) <= 0 &&
		intValue(config.EdgeShardMergeThreshold, 0) <= 0 {
		return nil
	}
	catalog, err := s.Store.GetIndexCatalog(ctx, tenantID)
	if errors.Is(err, storage.ErrNotFound) {
		return nil
	}
	if err != nil {
		report.addError(tenantID, "storage_layout", err)
		s.auditError("maintenance_storage_layout_failed", tenantID, err, map[string]any{})
		return nil
	}
	findings := make([]StorageLayoutFinding, 0)
	pageSplit := intValue(config.EntityPageSplitThreshold, 0)
	pageMerge := intValue(config.EntityPageMergeThreshold, 0)
	for _, page := range catalog.EntityPages {
		target := "entity_page:" + page.Shard
		if pageSplit > 0 && page.EntityCount >= pageSplit {
			findings = append(findings, StorageLayoutFinding{Code: "entity_page_split_needed", Target: target, Current: int64(page.EntityCount), Threshold: int64(pageSplit), Action: "split_entity_page"})
		}
		if pageMerge > 0 && page.EntityCount > 0 && page.EntityCount <= pageMerge {
			findings = append(findings, StorageLayoutFinding{Code: "entity_page_merge_candidate", Target: target, Current: int64(page.EntityCount), Threshold: int64(pageMerge), Action: "merge_entity_page"})
		}
	}
	edgeSplit := intValue(config.EdgeShardSplitThreshold, 0)
	edgeMerge := intValue(config.EdgeShardMergeThreshold, 0)
	for _, shard := range catalog.EdgeShards {
		target := "edge_shard:" + shard.RelationType + "/" + shard.Shard
		if edgeSplit > 0 && shard.EdgeCount >= edgeSplit {
			findings = append(findings, StorageLayoutFinding{Code: "edge_shard_split_needed", Target: target, Current: int64(shard.EdgeCount), Threshold: int64(edgeSplit), Action: "split_edge_shard"})
		}
		if edgeMerge > 0 && shard.EdgeCount > 0 && shard.EdgeCount <= edgeMerge {
			findings = append(findings, StorageLayoutFinding{Code: "edge_shard_merge_candidate", Target: target, Current: int64(shard.EdgeCount), Threshold: int64(edgeMerge), Action: "merge_edge_shard"})
		}
	}
	return findings
}

func (s *Runner) gcDue(tenantID string, now time.Time, interval time.Duration) bool {
	state := &s.maintenance
	state.mu.Lock()
	defer state.mu.Unlock()
	if state.gcCursor[tenantID] != "" {
		return true
	}
	last, ok := state.lastGC[tenantID]
	return !ok || !now.Before(last.Add(interval))
}

func (s *Runner) gcCursor(tenantID string) string {
	state := &s.maintenance
	state.mu.Lock()
	defer state.mu.Unlock()
	return state.gcCursor[tenantID]
}

func (s *Runner) gcRetryAfter(tenantID string) time.Time {
	state := &s.maintenance
	state.mu.Lock()
	defer state.mu.Unlock()
	return state.gcRetryAt[tenantID]
}

func (s *Runner) deferGCContinuation(tenantID string, until time.Time) {
	state := &s.maintenance
	state.mu.Lock()
	defer state.mu.Unlock()
	if state.gcRetryAt == nil {
		state.gcRetryAt = map[string]time.Time{}
	}
	state.gcRetryAt[tenantID] = until
}

func (s *Runner) clearGCCursor(tenantID string) {
	state := &s.maintenance
	state.mu.Lock()
	defer state.mu.Unlock()
	delete(state.gcCursor, tenantID)
	delete(state.gcRetryAt, tenantID)
}

func (s *Runner) markGC(tenantID string, now time.Time, checkpoint storage.GCCheckpoint) {
	state := &s.maintenance
	state.mu.Lock()
	defer state.mu.Unlock()
	if state.lastGC == nil {
		state.lastGC = map[string]time.Time{}
	}
	if state.gcCursor == nil {
		state.gcCursor = map[string]string{}
	}
	delete(state.gcRetryAt, tenantID)
	if checkpoint.Paused && checkpoint.NextCursor != "" {
		state.gcCursor[tenantID] = checkpoint.NextCursor
		return
	}
	delete(state.gcCursor, tenantID)
	if checkpoint.DeferredFiles > 0 && checkpoint.Deleted > 0 {
		delete(state.lastGC, tenantID)
		return
	}
	state.lastGC[tenantID] = now
}

func (r *MaintenanceReport) addError(tenantID string, action string, err error) {
	r.Errors = append(r.Errors, MaintenanceError{TenantID: tenantID, Action: action, Message: err.Error()})
}

func shouldRebuildIndex(status string, autoRebuild bool, rebuildOnStale bool) bool {
	switch status {
	case "stale":
		return autoRebuild || rebuildOnStale
	case "missing", "error":
		return autoRebuild
	default:
		return false
	}
}

func uninitializedManifest(manifest storage.Manifest) bool {
	return manifest.Version == 0 && manifest.SnapshotKey == "" && storage.ManifestCommitTailLength(manifest) == 0 && manifest.UpdatedAt.IsZero()
}

func boolValue(value *bool) bool {
	return value != nil && *value
}

func intValue(value *int, fallback int) int {
	if value == nil {
		return fallback
	}
	return *value
}

func int64Value(value *int64, fallback int64) int64 {
	if value == nil {
		return fallback
	}
	return *value
}

func boolPtrValue(value *bool, fallback bool) bool {
	if value == nil {
		return fallback
	}
	return *value
}
