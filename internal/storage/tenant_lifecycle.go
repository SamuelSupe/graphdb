package storage

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"golang.org/x/sync/errgroup"
)

const TenantListLoadConcurrency = 24

const (
	TenantStatusActive       = "active"
	TenantStatusDisabled     = "disabled"
	TenantStatusDeleted      = "deleted"
	TenantStatusInitializing = "initializing"
)

var ErrTenantMetadataMissing = errors.New("tenant management metadata missing")

type TenantMetadata struct {
	TenantID     string            `json:"tenant_id"`
	Status       string            `json:"status"`
	Name         string            `json:"name,omitempty"`
	Description  string            `json:"description,omitempty"`
	Labels       map[string]string `json:"labels,omitempty"`
	Metadata     map[string]any    `json:"metadata,omitempty"`
	SchemaPreset string            `json:"schema_preset,omitempty"`
	ClonedFrom   string            `json:"cloned_from,omitempty"`
	CreatedAt    time.Time         `json:"created_at"`
	UpdatedAt    time.Time         `json:"updated_at"`
	DisabledAt   time.Time         `json:"disabled_at,omitempty"`
	DeletedAt    time.Time         `json:"deleted_at,omitempty"`
	// Internal completion marker. These fields are absent after publication.
	InitializationOperation string `json:"initialization_operation,omitempty"`
	InitializationHash      string `json:"initialization_hash,omitempty"`
}

type TenantInfo struct {
	TenantMetadata
	ManifestVersion  int64     `json:"manifest_version"`
	SnapshotVersion  int64     `json:"snapshot_version"`
	CommitTailLength int       `json:"commit_tail_length"`
	Exists           bool      `json:"exists"`
	LastUpdatedAt    time.Time `json:"last_updated_at,omitempty"`
}

type TenantCreateOptions struct {
	Name         string              `json:"name,omitempty"`
	Description  string              `json:"description,omitempty"`
	Labels       map[string]string   `json:"labels,omitempty"`
	Metadata     map[string]any      `json:"metadata,omitempty"`
	SchemaPreset string              `json:"schema_preset,omitempty"`
	Config       *TenantConfig       `json:"config,omitempty"`
	SourcePolicy *graph.SourcePolicy `json:"source_policy,omitempty"`
}

type TenantCloneOptions struct {
	TargetTenantID string            `json:"target_tenant_id"`
	Name           string            `json:"name,omitempty"`
	Description    string            `json:"description,omitempty"`
	Labels         map[string]string `json:"labels,omitempty"`
	Metadata       map[string]any    `json:"metadata,omitempty"`
}

type TenantPurgeReport struct {
	TenantID             string   `json:"tenant_id"`
	Deleted              int      `json:"deleted"`
	DeletedKeys          []string `json:"deleted_keys,omitempty"`
	DeletedKeysTruncated bool     `json:"deleted_keys_truncated,omitempty"`
}

func (s *TenantStore) CreateTenant(ctx context.Context, tenantID string, options TenantCreateOptions) (info TenantInfo, err error) {
	ctx = withTenantMetadataOperation(ctx, "create")
	ctx, span := startStorageSpan(ctx, "graphdb.storage.tenant.create", tenantTraceAttr(tenantID))
	defer func() { endStorageSpan(span, err) }()
	if err := ValidateTenantID(tenantID); err != nil {
		return TenantInfo{}, err
	}
	var requestedPreset graph.SchemaPreset
	if options.SchemaPreset != "" {
		parsedPreset, err := graph.ParseSchemaPreset(options.SchemaPreset)
		if err != nil {
			return TenantInfo{}, fmt.Errorf("%w: %v", ErrInvalidArgument, err)
		}
		requestedPreset = parsedPreset
	}
	if options.Config != nil {
		if err := validateTenantConfig(*options.Config); err != nil {
			return TenantInfo{}, err
		}
	}
	if options.SourcePolicy != nil {
		if _, err := graph.NormalizeSourcePolicy(*options.SourcePolicy); err != nil {
			return TenantInfo{}, err
		}
	}
	_, admissionSpan := startStorageSpan(ctx, "graphdb.storage.tenant.create.admission_wait", tenantTraceAttr(tenantID))
	releaseCreate, err := s.acquireTenantCreate(ctx, tenantID)
	endStorageSpan(admissionSpan, err)
	if err != nil {
		return TenantInfo{}, err
	}
	defer releaseCreate()
	viewCtx, releaseView, err := s.ReadViewContext(ctx, tenantID)
	if err != nil {
		return TenantInfo{}, err
	}
	info, hit, err := s.existingTenantForCreate(viewCtx, tenantID)
	releaseView()
	if err != nil {
		return TenantInfo{}, err
	}
	span.SetAttributes(attribute.Bool("graphdb.tenant.create.fast_path", hit))
	if hit {
		return info, nil
	}

	_, lockSpan := startStorageSpan(ctx, "graphdb.storage.tenant.create.lock_wait", tenantTraceAttr(tenantID))
	unlock, err := s.lockTenantForeground(ctx, tenantID)
	endStorageSpan(lockSpan, err)
	if err != nil {
		return TenantInfo{}, err
	}
	defer unlock()
	boundCtx, err := s.prepareCreateAndBindWriterFence(ctx, tenantID)
	if err != nil {
		return TenantInfo{}, err
	}
	ctx = boundCtx
	existing, configured, metadataMeta, err := s.getTenantMetadataWithMeta(ctx, tenantID)
	if err != nil {
		return TenantInfo{}, err
	}
	if configured && existing.Status != TenantStatusDeleted && existing.Status != TenantStatusInitializing {
		if err := s.addTenantToRegistry(ctx, tenantID); err != nil {
			return TenantInfo{}, err
		}
		return s.tenantInfoFromMetadata(ctx, existing, true)
	}
	requestHash, err := tenantCreateRequestHash(options)
	if err != nil {
		return TenantInfo{}, err
	}
	if configured && existing.Status == TenantStatusInitializing &&
		(existing.InitializationOperation != "create" || existing.InitializationHash != requestHash) {
		return TenantInfo{}, fmt.Errorf("%w: resume the original %s request", ErrTenantInitializing, existing.InitializationOperation)
	}
	manifest, meta, err := s.getManifest(ctx, tenantID)
	if err != nil {
		return TenantInfo{}, err
	}
	s.logTenantCreateState(ctx, tenantID, existing, configured, manifest, meta)
	now := mutationTime(ctx)
	metadata := TenantMetadata{
		TenantID:     tenantID,
		Status:       TenantStatusActive,
		Name:         options.Name,
		Description:  options.Description,
		Labels:       cloneStringMap(options.Labels),
		Metadata:     cloneAnyMap(options.Metadata),
		SchemaPreset: string(requestedPreset),
		CreatedAt:    firstTime(existing.CreatedAt, now),
		UpdatedAt:    now,
	}
	ctx = s.initializingTenant(ctx, tenantID)
	pending := initializingMetadata(metadata, "create")
	pending.InitializationHash = requestHash
	if _, err := s.putTenantMetadataWithMeta(ctx, tenantID, pending, metadataMeta); err != nil {
		return TenantInfo{}, err
	}
	if !meta.Exists {
		_, dataHash, _, err := newEmptyTenantGraphWithPreset(requestedPreset)
		if err != nil {
			return TenantInfo{}, err
		}
		manifest = Manifest{LayoutVersion: CurrentObjectLayoutVersion, TenantID: tenantID, UpdatedAt: mutationTime(ctx), DataHash: dataHash}
		if _, err := s.putManifestMeta(ctx, tenantID, manifest, meta); err != nil {
			return TenantInfo{}, err
		}
	}
	// Active metadata is the create completion marker. A failed template write
	// must leave create retryable instead of making the existing-tenant path
	// acknowledge an initialization whose quota or source policy is incomplete.
	templateCtx, templatesDone := s.startTenantLifecyclePhase(ctx, tenantID, "create.templates", map[string]any{
		"has_config": options.Config != nil, "has_source_policy": options.SourcePolicy != nil,
	})
	templateErr := s.applyTenantCreateTemplates(templateCtx, tenantID, options)
	templatesDone(templateErr)
	if templateErr != nil {
		return TenantInfo{}, templateErr
	}
	if err := s.putTenantMetadata(ctx, tenantID, metadata); err != nil {
		return TenantInfo{}, err
	}
	if err := s.addTenantToRegistry(ctx, tenantID); err != nil {
		return TenantInfo{}, err
	}
	return s.tenantInfoFromMetadata(ctx, metadata, true)
}

func (s *TenantStore) GetTenantInfo(ctx context.Context, tenantID string) (TenantInfo, error) {
	metadata, configured, err := s.tenantMetadataForInfo(ctx, tenantID)
	if err != nil {
		return TenantInfo{}, err
	}
	return s.tenantInfoFromMetadata(ctx, metadata, configured)
}

// GetTenantMetadata returns lifecycle metadata without loading the manifest.
func (s *TenantStore) GetTenantMetadata(ctx context.Context, tenantID string) (TenantMetadata, error) {
	metadata, _, err := s.tenantMetadataForInfo(ctx, tenantID)
	return metadata, err
}

func (s *TenantStore) tenantMetadataForInfo(ctx context.Context, tenantID string) (TenantMetadata, bool, error) {
	if err := ValidateTenantID(tenantID); err != nil {
		return TenantMetadata{}, false, err
	}
	metadata, configured, _, err := s.getTenantMetadataWithMeta(ctx, tenantID)
	if err != nil {
		return TenantMetadata{}, false, err
	}
	if configured {
		return metadata, true, nil
	}
	exists, err := s.tenantPrefixExists(ctx, tenantID)
	if err != nil {
		return TenantMetadata{}, false, err
	}
	if !exists {
		return TenantMetadata{}, false, ErrNotFound
	}
	return legacyTenantMetadata(tenantID), false, nil
}

func (s *TenantStore) ListManagedTenantInfos(ctx context.Context) ([]TenantInfo, error) {
	tenants, err := s.ListManagedTenants(ctx)
	if err != nil {
		return nil, err
	}
	return s.tenantInfos(ctx, tenants, false)
}

func (s *TenantStore) ListTenantInfosIncludingLegacy(ctx context.Context) ([]TenantInfo, error) {
	tenants, err := s.ListTenantsIncludingLegacy(ctx)
	if err != nil {
		return nil, err
	}
	return s.tenantInfos(ctx, tenants, false)
}

func (s *TenantStore) ListManagedTenantMetadata(ctx context.Context) ([]TenantMetadata, error) {
	tenants, err := s.ListManagedTenants(ctx)
	if err != nil {
		return nil, err
	}
	return s.tenantMetadataList(ctx, tenants)
}

func (s *TenantStore) ListTenantMetadataIncludingLegacy(ctx context.Context) ([]TenantMetadata, error) {
	tenants, err := s.ListTenantsIncludingLegacy(ctx)
	if err != nil {
		return nil, err
	}
	return s.tenantMetadataList(ctx, tenants)
}

func (s *TenantStore) tenantInfos(ctx context.Context, tenants []string, metadataOnly bool) ([]TenantInfo, error) {
	return loadTenantListItems(ctx, tenants, func(ctx context.Context, tenantID string) (TenantInfo, error) {
		metadata, configured, _, err := s.getTenantMetadataWithMeta(ctx, tenantID)
		if err != nil {
			return TenantInfo{}, err
		}
		if !configured {
			metadata = legacyTenantMetadata(tenantID)
		}
		if metadataOnly {
			return TenantInfo{TenantMetadata: metadata}, nil
		}
		return s.tenantInfoFromMetadata(ctx, metadata, configured)
	})
}

func (s *TenantStore) tenantMetadataList(ctx context.Context, tenants []string) ([]TenantMetadata, error) {
	return loadTenantListItems(ctx, tenants, func(ctx context.Context, tenantID string) (TenantMetadata, error) {
		metadata, configured, _, err := s.getTenantMetadataWithMeta(ctx, tenantID)
		if err != nil {
			return TenantMetadata{}, err
		}
		if !configured {
			metadata = legacyTenantMetadata(tenantID)
		}
		return metadata, nil
	})
}

func loadTenantListItems[T any](ctx context.Context, tenants []string, load func(context.Context, string) (T, error)) ([]T, error) {
	items := make([]T, len(tenants))
	group, groupCtx := errgroup.WithContext(ctx)
	group.SetLimit(TenantListLoadConcurrency)
	for index, tenantID := range tenants {
		if err := groupCtx.Err(); err != nil {
			break
		}
		index, tenantID := index, tenantID
		group.Go(func() error {
			item, err := load(groupCtx, tenantID)
			if err != nil {
				return fmt.Errorf("load tenant %q: %w", tenantID, err)
			}
			items[index] = item
			return nil
		})
	}
	if err := group.Wait(); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return items, nil
}

func (s *TenantStore) UpdateTenantMetadata(ctx context.Context, tenantID string, options TenantCreateOptions) (TenantInfo, error) {
	ctx = withTenantMetadataOperation(ctx, "update")
	return s.mutateTenantMetadata(ctx, tenantID, false, func(metadata *TenantMetadata) {
		metadata.Name = options.Name
		metadata.Description = options.Description
		metadata.Labels = cloneStringMap(options.Labels)
		metadata.Metadata = cloneAnyMap(options.Metadata)
		metadata.UpdatedAt = mutationTime(ctx)
	})
}

func (s *TenantStore) SetTenantStatus(ctx context.Context, tenantID string, status string) (TenantInfo, error) {
	ctx = withTenantMetadataOperation(ctx, "set_status")
	if status != TenantStatusActive && status != TenantStatusDisabled && status != TenantStatusDeleted {
		return TenantInfo{}, fmt.Errorf("%w: unsupported tenant status %q", ErrInvalidArgument, status)
	}

	if status != TenantStatusActive {
		resume, err := s.pauseLocalIngest(ctx, tenantID)
		if err != nil {
			return TenantInfo{}, err
		}
		defer resume()
	}
	info, err := s.mutateTenantMetadata(ctx, tenantID, true, func(metadata *TenantMetadata) {
		now := mutationTime(ctx)
		metadata.Status = status
		metadata.UpdatedAt = now
		if status == TenantStatusDisabled {
			metadata.DisabledAt = now
		} else if status == TenantStatusDeleted {
			metadata.DeletedAt = now
		} else {
			metadata.DisabledAt = time.Time{}
			metadata.DeletedAt = time.Time{}
		}
	})
	return info, err
}

func (s *TenantStore) PurgeTenant(ctx context.Context, tenantID string, force bool) (TenantPurgeReport, error) {
	ctx = withTenantMetadataOperation(ctx, "purge")
	resumeIngest, err := s.pauseLocalIngest(ctx, tenantID)
	if err != nil {
		return TenantPurgeReport{}, err
	}
	defer resumeIngest()
	releaseViews, viewErr := s.lockReadViews(ctx, tenantID, true)
	if viewErr != nil {
		return TenantPurgeReport{}, viewErr
	}
	defer releaseViews()
	return s.purgeTenantWithViewsLocked(ctx, tenantID, force)
}

func (s *TenantStore) purgeTenantWithViewsLocked(ctx context.Context, tenantID string, force bool) (TenantPurgeReport, error) {
	if err := ValidateTenantID(tenantID); err != nil {
		return TenantPurgeReport{}, err
	}
	if s.ingestBarrier != nil {
		if err := s.ingestBarrier(ctx, tenantID); err != nil {
			return TenantPurgeReport{}, err
		}
	}
	unlock, err := s.lockTenantMaintenance(ctx, tenantID)
	if err != nil {
		return TenantPurgeReport{}, err
	}
	defer unlock()

	reopenCompleted := false
	if metadata, exists, _, err := s.getTenantPurgeTombstone(ctx, tenantID); err != nil {
		return TenantPurgeReport{}, err
	} else if phase, _ := tenantPurgeState(metadata, exists); phase == tenantPurgePhaseComplete {
		s.indexGCCandidates.discardTenant(tenantID)
		residual, err := s.tenantResidualObjectsExist(ctx, tenantID)
		if err != nil {
			return TenantPurgeReport{}, err
		}
		if !residual {
			return TenantPurgeReport{TenantID: tenantID}, nil
		}
		reopenCompleted = true
	}
	if err := s.acquireWriterLeaseForPurge(ctx, tenantID); err != nil {
		return TenantPurgeReport{}, err
	}
	boundCtx, err := s.rebindCurrentWriterFence(ctx, tenantID)
	if err != nil {
		return TenantPurgeReport{}, err
	}
	ctx = boundCtx
	if reopenCompleted {
		if err := s.reopenCompletedTenantPurge(ctx, tenantID); err != nil {
			return TenantPurgeReport{}, err
		}
	}
	report, err := s.purgeTenantLocked(
		ctx, tenantID, force,
	)
	if err != nil {
		return report, err
	}

	return report, nil
}

func (s *TenantStore) purgeTenantLocked(
	ctx context.Context,
	tenantID string,
	force bool,

) (TenantPurgeReport, error) {
	metadata, markerExists, _, err := s.getTenantPurgeTombstone(ctx, tenantID)
	if err != nil {
		return TenantPurgeReport{}, err
	}
	phase, _ := tenantPurgeState(metadata, markerExists)
	if phase == tenantPurgePhaseComplete {
		return TenantPurgeReport{TenantID: tenantID}, nil
	}
	retainedMetadata, retainMetadata := s.retainedRestoreMetadata(ctx, tenantID)
	if phase != tenantPurgePhaseRunning && !retainMetadata {
		info, err := s.GetTenantInfo(ctx, tenantID)
		if err != nil {
			return TenantPurgeReport{}, err
		}
		if !force && info.Status != TenantStatusDeleted {
			return TenantPurgeReport{}, fmt.Errorf("%w: tenant must be soft deleted before purge", ErrInvalidArgument)
		}
	}
	if retainMetadata {
		if err := s.putTenantMetadata(withTenantMetadataOperation(ctx, "restore"), tenantID, retainedMetadata); err != nil {
			return TenantPurgeReport{}, err
		}
	}
	// Always stamp a fresh unique operationID (replaceRunning=true) so any stalled
	// prior purge cannot share our operationID or complete/remove a recreated tenant.
	operationID, alreadyComplete, err := s.beginTenantPurge(
		ctx, tenantID, true,
	)
	if err != nil {
		return TenantPurgeReport{}, err
	}
	if alreadyComplete {
		return TenantPurgeReport{TenantID: tenantID}, nil
	}
	if err := s.advanceLocalIngestGeneration(ctx, tenantID); err != nil {
		return TenantPurgeReport{}, err
	}
	report := TenantPurgeReport{TenantID: tenantID}
	leaseKey := s.writerLeaseKey(tenantID)
	// Suppress delete-tombstone archival while purging the tenant so deleting
	// control keys after control-archives/ does not recreate residual archive files.
	purgeDeleteCtx := withSkipControlArchive(ctx)
	err = scanObjectPrefix(
		ctx,
		s.Objects,
		s.tenantObjectPrefix(tenantID),
		func(objects []ObjectInfo) error {
			if err := objectContextErr(ctx); err != nil {
				return err
			}
			tenantPrefix := s.tenantObjectPrefix(tenantID)
			filtered := objects[:0]
			for _, object := range objects {
				if object.Key == leaseKey {
					continue
				}
				if retainMetadata {
					rel := strings.TrimPrefix(object.Key, tenantPrefix)
					if object.Key == s.tenantMetadataKey(tenantID) || strings.HasPrefix(rel, "tasks/") || strings.HasPrefix(rel, "backups/") {
						continue
					}
				}
				filtered = append(filtered, object)
			}
			deletedKeys, err := s.deleteTenantPurgePageFenced(
				purgeDeleteCtx, tenantID, filtered,
			)
			for _, key := range deletedKeys {
				if key == s.tenantMetadataKey(tenantID) {
					s.logTenantMetadata(ctx, "tenant_metadata_deleted", tenantID, map[string]any{"operation_id": operationID}, nil)
				}
			}
			report.Deleted += len(deletedKeys)
			report.recordDeletedKeys(deletedKeys)
			if err != nil {
				return err
			}
			return objectContextErr(ctx)
		},
	)
	if err != nil {
		return report, err
	}
	// Drain any pre-purge async control archive uploads and sweep residual archive
	// subtrees so subsequent CreateTenant/RestoreTenant never sees leftover objects.
	if cs := FindCoordinatedObjectStore(s.Objects); cs != nil {
		if err := cs.FlushArchive(ctx); err != nil {
			return report, err
		}
		for _, sub := range []string{controlArchivesDirName + "/", "manifests/", "metadata-snapshots/"} {
			if err := scanObjectPrefix(ctx, s.Objects, s.tenantObjectPrefix(tenantID)+sub, func(objects []ObjectInfo) error {
				deletedKeys, delErr := s.deleteTenantPurgePageFenced(purgeDeleteCtx, tenantID, objects)
				report.Deleted += len(deletedKeys)
				report.recordDeletedKeys(deletedKeys)
				return delErr
			}); err != nil {
				return report, err
			}
		}
	}
	if err := objectContextErr(ctx); err != nil {
		return report, err
	}
	// Remove the tenant from _registry.parquet BEFORE completing the purge
	// tombstone while holding the purge fence, so CreateTenant cannot race in
	// and get unregistered by a stalled purge (P0-R7-21).
	if err := s.verifyPurgeFence(ctx, tenantID); err != nil {
		return report, err
	}
	if err := s.removeTenantFromRegistry(ctx, tenantID); err != nil {
		return report, err
	}
	if err := objectContextErr(ctx); err != nil {
		return report, err
	}
	if err := s.completeTenantPurge(ctx, tenantID, operationID); err != nil {
		return report, err
	}
	if err := s.releaseWriterLeaseForPurge(ctx, tenantID); err != nil {
		return report, err
	}
	s.invalidateTenantState(tenantID)
	s.deleteCachedWriterLease(tenantID)
	s.queryMu.Lock()
	delete(s.queryUnavailable, tenantID)
	s.queryMu.Unlock()
	return report, nil
}

func (s *TenantStore) CloneTenant(ctx context.Context, sourceTenantID string, options TenantCloneOptions) (TenantInfo, error) {
	ctx = withTenantMetadataOperation(ctx, "clone")
	if err := ValidateTenantID(sourceTenantID); err != nil {
		return TenantInfo{}, err
	}
	targetTenantID := options.TargetTenantID
	if err := ValidateTenantID(targetTenantID); err != nil {
		return TenantInfo{}, err
	}
	if sourceTenantID == targetTenantID {
		return TenantInfo{}, fmt.Errorf("%w: target tenant must differ from source tenant", ErrInvalidArgument)
	}
	if s.ingestBarrier != nil {
		if err := s.ingestBarrier(ctx, sourceTenantID); err != nil {
			return TenantInfo{}, err
		}
	}
	sourceInfo, err := s.GetTenantInfo(ctx, sourceTenantID)
	if err != nil {
		return TenantInfo{}, err
	}
	if sourceInfo.Status == TenantStatusDeleted {
		return TenantInfo{}, ErrTenantDeleted
	}
	_, sourceRecord, dataHash, err := s.captureTenantBackup(
		ctx, sourceTenantID,
	)
	if err != nil {
		return TenantInfo{}, err
	}
	return s.cloneTenantRecord(ctx, sourceTenantID, sourceInfo, sourceRecord, dataHash, options)
}

func (s *TenantStore) cloneTenantRecord(ctx context.Context, sourceTenantID string, sourceInfo TenantInfo, sourceRecord TenantBackupRecord, dataHash string, options TenantCloneOptions) (TenantInfo, error) {
	targetTenantID := options.TargetTenantID

	targetLock, err := s.lockTenantMaintenance(ctx, targetTenantID)
	if err != nil {
		return TenantInfo{}, err
	}
	defer targetLock()

	{
		if exists, err := s.tenantPrefixExists(ctx, targetTenantID); err != nil {
			return TenantInfo{}, err
		} else if exists {
			metadata, configured, _, err := s.getTenantMetadataWithMetaFresh(ctx, targetTenantID)
			if err != nil {
				return TenantInfo{}, err
			}
			if !configured || metadata.Status != TenantStatusInitializing || metadata.InitializationOperation != "clone" || metadata.ClonedFrom != sourceTenantID {
				return TenantInfo{}, fmt.Errorf("%w: target tenant %q already exists", ErrConflict, targetTenantID)
			}
		}

		boundCtx, err := s.prepareCreateAndBindWriterFence(ctx, targetTenantID)
		if err != nil {
			return TenantInfo{}, err
		}
		ctx = boundCtx
	}
	now := mutationTime(ctx)
	metadata := TenantMetadata{
		TenantID:    targetTenantID,
		Status:      TenantStatusActive,
		Name:        options.Name,
		Description: options.Description,
		Labels:      cloneStringMap(options.Labels),
		Metadata:    cloneAnyMap(options.Metadata),
		ClonedFrom:  sourceTenantID,
		CreatedAt:   now,
		UpdatedAt:   now,
	}
	if metadata.Name == "" {
		metadata.Name = sourceInfo.Name
	}
	if metadata.Description == "" {
		metadata.Description = sourceInfo.Description
	}
	if metadata.Labels == nil {
		metadata.Labels = cloneStringMap(sourceInfo.Labels)
	}
	if metadata.Metadata == nil {
		metadata.Metadata = cloneAnyMap(sourceInfo.Metadata)
	}
	ctx = s.initializingTenant(ctx, targetTenantID)
	pending := initializingMetadata(metadata, "clone")
	if err := s.putTenantMetadata(ctx, targetTenantID, pending); err != nil {
		return TenantInfo{}, err
	}
	snapshot := sourceRecord.Snapshot
	snapshotKey := ""
	snapshotCatalogKey := ""
	if snapshot.Version > 0 {
		catalog, err := s.putShardedSnapshot(ctx, targetTenantID, snapshot)
		if err != nil {
			return TenantInfo{}, err
		}
		snapshotCatalogKey = catalog.Key
		snapshotKey = s.snapshotKey(targetTenantID, snapshot.Version)
		record := snapshotRecord{LayoutVersion: CurrentObjectLayoutVersion, TenantID: targetTenantID, Snapshot: snapshot}
		if err := s.putSnapshotRecordIfAbsentOrEquivalent(ctx, snapshotKey, record); err != nil {
			return TenantInfo{}, err
		}
	}
	manifest := Manifest{
		LayoutVersion:      CurrentObjectLayoutVersion,
		TenantID:           targetTenantID,
		Version:            snapshot.Version,
		SnapshotKey:        snapshotKey,
		SnapshotCatalogKey: snapshotCatalogKey,
		SnapshotVersion:    snapshot.Version,
		DataHash:           dataHash,
		UpdatedAt:          mutationTime(ctx),
	}

	{
		// This new target already contains the verified source snapshot.
		_, targetManifestMeta, err := s.readManifest(ctx, targetTenantID, true)
		if err != nil {
			return TenantInfo{}, err
		}
		if _, err := s.putManifestMeta(
			ctx, targetTenantID, manifest, targetManifestMeta,
		); err != nil {
			return TenantInfo{}, err
		}
		if err := s.putLocalLifecycleWriteContext(
			ctx, targetTenantID, sourceRecord, snapshot.Version,
		); err != nil {
			return TenantInfo{}, err
		}
	}

	if err := s.putTenantMetadata(ctx, targetTenantID, metadata); err != nil {
		return TenantInfo{}, err
	}
	if err := s.addTenantToRegistry(ctx, targetTenantID); err != nil {
		return TenantInfo{}, err
	}
	info, err := s.tenantInfoFromMetadata(ctx, metadata, true)
	if err != nil {
		return TenantInfo{}, err
	}

	return info, nil
}

func (s *TenantStore) EnsureTenantWritable(ctx context.Context, tenantID string) error {
	return s.ensureTenantManagementMetadata(ctx, tenantID)
}

func (s *TenantStore) TenantStatus(ctx context.Context, tenantID string) (string, error) {
	return s.tenantMetadataStatus(ctx, tenantID)
}

// RestoreTaskVisible rechecks a blocked tenant before returning a restore task.
// Overwrite retains its initializing metadata while the purge marker is set.
// Either cached lifecycle marker may also outlive the final activation on a reader.
func (s *TenantStore) RestoreTaskVisible(ctx context.Context, tenantID string) (bool, error) {
	meta, exists, _, err := s.getTenantMetadataWithMetaFresh(ctx, tenantID)
	if err != nil || !exists {
		return false, err
	}
	if meta.Status == TenantStatusInitializing {
		return meta.InitializationOperation == "restore", nil
	}
	if meta.Status != TenantStatusActive && meta.Status != TenantStatusDisabled {
		return false, nil
	}
	purged, err := s.tenantPurgeTombstoneExists(ctx, tenantID)
	return !purged && err == nil, err
}

func (s *TenantStore) mutateTenantMetadata(ctx context.Context, tenantID string, allowMissing bool, mutate func(*TenantMetadata)) (TenantInfo, error) {
	if err := ValidateTenantID(tenantID); err != nil {
		return TenantInfo{}, err
	}
	unlock, err := s.lockTenantForeground(ctx, tenantID)
	if err != nil {
		return TenantInfo{}, err
	}
	defer unlock()
	boundCtx, err := s.acquireAndBindWriterFence(ctx, tenantID)
	if err != nil {
		return TenantInfo{}, err
	}
	ctx = boundCtx
	for attempt := 0; attempt < s.retryCount(); attempt++ {
		// A cleared marker is historical. Running, complete and unknown purge
		// phases remain fenced; metadata repair must never clear that fence.
		if purged, err := s.tenantPurgeTombstoneExists(ctx, tenantID); err != nil {
			return TenantInfo{}, err
		} else if purged {
			return TenantInfo{}, ErrTenantDeleted
		}
		metadata, configured, meta, err := s.getTenantMetadataWithMeta(ctx, tenantID)
		if err != nil {
			return TenantInfo{}, err
		}
		if configured && metadata.Status == TenantStatusInitializing {
			return TenantInfo{}, ErrTenantInitializing
		}
		if !configured {
			_, manifestMeta, err := s.getManifest(ctx, tenantID)
			if err != nil {
				return TenantInfo{}, err
			} else if !manifestMeta.Exists {
				return TenantInfo{}, ErrNotFound
			}
			if !allowMissing && !s.recoverableMetadataEnabled(ctx) {
				return TenantInfo{}, ErrTenantMetadataMissing
			}
			metadata = legacyTenantMetadata(tenantID)
		}
		mutate(&metadata)
		if _, err := s.putTenantMetadataWithMeta(ctx, tenantID, metadata, meta); err != nil {
			s.deleteCachedTenantMetadata(tenantID)
			if errors.Is(err, ErrConflict) && attempt+1 < s.retryCount() {
				if err := retryDelay(ctx, attempt); err != nil {
					return TenantInfo{}, err
				}
				continue
			}
			return TenantInfo{}, err
		}
		if err := s.addTenantToRegistry(ctx, tenantID); err != nil {
			return TenantInfo{}, err
		}
		return s.tenantInfoFromMetadata(ctx, metadata, true)
	}
	return TenantInfo{}, fmt.Errorf("%w: tenant metadata for %q changed while publishing", ErrConflict, tenantID)
}

func (s *TenantStore) getTenantMetadataWithMeta(ctx context.Context, tenantID string) (metadata TenantMetadata, configured bool, meta ObjectMeta, err error) {
	if err := ValidateTenantID(tenantID); err != nil {
		return TenantMetadata{}, false, ObjectMeta{}, err
	}
	key := s.tenantMetadataKey(tenantID)
	ctx, span := startStorageSpan(ctx, "graphdb.storage.tenant.metadata.read", tenantTraceAttr(tenantID),
		attribute.String("graphdb.tenant.metadata.key", key), attribute.Bool("graphdb.tenant.staging", s.tenantMetadataStaging))
	result := "read_error"
	defer func() {
		span.SetAttributes(attribute.String("graphdb.tenant.metadata.result", result),
			attribute.Bool("graphdb.tenant.metadata.exists", configured), attribute.String("graphdb.tenant.metadata.status", metadata.Status))
		if err != nil {
			s.logTenantMetadata(ctx, "tenant_metadata_read_failed", tenantID, map[string]any{"result": result}, err)
		}
		endStorageSpan(span, err)
	}()

	if s.recoverableMetadataEnabled(ctx) {
		metadata, configured, meta, err = s.getLocalTenantMetadata(ctx, tenantID)
		if err == nil {
			result = "missing"
			if configured {
				result = "present"
			}
		}
		return metadata, configured, meta, err
	}

	data, meta, err := s.Objects.GetWithMeta(ctx, key)
	if errors.Is(err, ErrNotFound) {
		result = "missing"
		return TenantMetadata{}, false, ObjectMeta{Key: key}, nil
	}
	if err != nil {
		return TenantMetadata{}, false, ObjectMeta{}, err
	}
	if !isParquetBytes(data) {
		result = "invalid_format"
		return TenantMetadata{}, false, ObjectMeta{}, fmt.Errorf("unsupported tenant metadata: only parquet metadata is readable")
	}
	metadata, err = decodeParquetTenantMetadata(ctx, data)
	if err != nil {
		result = "decode_error"
		return TenantMetadata{}, false, ObjectMeta{}, err
	}
	if metadata.TenantID != tenantID {
		result = "tenant_mismatch"
		return TenantMetadata{}, false, ObjectMeta{}, fmt.Errorf("tenant metadata mismatch: path tenant %q contains tenant %q", tenantID, metadata.TenantID)
	}
	metadata.Status = normalizeTenantStatus(metadata.Status)
	result = "present"
	return metadata, true, meta, nil
}

func (s *TenantStore) tenantMetadataStatus(ctx context.Context, tenantID string) (string, error) {
	purged, err := s.tenantPurgeTombstoneExistsCached(ctx, tenantID)
	if err != nil {
		return "", err
	}
	if purged {
		return TenantStatusDeleted, nil
	}
	metadata, configured, _, err := s.getTenantMetadataForStatus(ctx, tenantID)
	if err != nil {
		return "", err
	}
	if !configured {
		return TenantStatusActive, nil
	}
	return metadata.Status, nil
}

func (s *TenantStore) getTenantMetadataForStatus(ctx context.Context, tenantID string) (TenantMetadata, bool, ObjectMeta, error) {
	for {
		if err := ctx.Err(); err != nil {
			return TenantMetadata{}, false, ObjectMeta{}, err
		}
		if metadata, configured, meta, ok := s.getCachedTenantMetadataFresh(tenantID, mutationTime(ctx)); ok {
			return metadata, configured, meta, nil
		}
		token := s.tenantMetadataReadToken(tenantID)
		metadata, configured, meta, err := s.getTenantMetadataWithMetaFresh(ctx, tenantID)
		if err != nil {
			return TenantMetadata{}, false, ObjectMeta{}, err
		}
		if s.cacheTenantMetadataRead(tenantID, token, metadata, configured, meta) {
			if token.configured && !configured {
				s.logTenantMetadata(ctx, "tenant_metadata_missing_after_present", tenantID, map[string]any{
					"previous_status":     token.metadata.Status,
					"previous_checked_at": token.checkedAt,
				}, nil)
			}
			return metadata, configured, meta, nil
		}
		// A mutation or another read won. Retry instead of returning or caching
		// a status captured before a completed disable/delete/recreate.
	}
}

func (s *TenantStore) getTenantMetadataWithMetaFresh(ctx context.Context, tenantID string) (TenantMetadata, bool, ObjectMeta, error) {
	s.clearWriterObjectKey(s.tenantMetadataKey(tenantID))
	return s.getTenantMetadataWithMeta(ctx, tenantID)
}

func (s *TenantStore) tenantInfoFromMetadata(ctx context.Context, metadata TenantMetadata, exists bool) (TenantInfo, error) {
	var manifest Manifest
	var err error
	if metadata.Status == TenantStatusInitializing {
		// A partial lifecycle can legitimately have objects but no published
		// head. Keep its management state inspectable while data access is blocked.
		manifest, _, err = s.readManifest(ctx, metadata.TenantID, true)
	} else {
		manifest, _, err = s.getManifest(ctx, metadata.TenantID)
	}
	if err != nil {
		return TenantInfo{}, err
	}
	return tenantInfoWithManifest(metadata, manifest, exists), nil
}

func (s *TenantStore) tenantPrefixExists(ctx context.Context, tenantID string) (bool, error) {
	return s.tenantDataExists(ctx, tenantID)
}

func (s *TenantStore) applyTenantCreateTemplates(ctx context.Context, tenantID string, options TenantCreateOptions) error {
	if options.Config != nil {
		if err := validateTenantConfig(*options.Config); err != nil {
			return err
		}
		_, _, meta, err := s.getTenantConfigWithMeta(ctx, tenantID)
		if err != nil {
			return err
		}
		nextMeta, err := s.putTenantConfigRecordWithMeta(ctx, tenantID, tenantConfigRecord{TenantID: tenantID, Config: *options.Config}, meta)
		if err != nil {
			return err
		}
		s.setCachedTenantConfig(tenantID, *options.Config, true, nextMeta)
	}
	if options.SourcePolicy != nil {
		normalized, err := graph.NormalizeSourcePolicy(*options.SourcePolicy)
		if err != nil {
			return err
		}
		_, _, meta, err := s.getSourcePolicyWithMeta(ctx, tenantID)
		if err != nil {
			return err
		}
		nextMeta, err := s.putSourcePolicyRecordWithMeta(ctx, tenantID, sourcePolicyRecord{TenantID: tenantID, SourcePolicy: normalized}, meta)
		if err != nil {
			return err
		}
		s.setCachedSourcePolicy(tenantID, normalized, true, nextMeta)
	}
	return nil
}

func (s *TenantStore) putTenantMetadata(ctx context.Context, tenantID string, metadata TenantMetadata) (err error) {
	ctx, done := s.startTenantLifecyclePhase(ctx, tenantID, "metadata.write", map[string]any{"status": metadata.Status})
	defer func() { done(err) }()
	if s.recoverableMetadataEnabled(ctx) {
		_, meta, err := s.Objects.GetWithMeta(ctx, s.tenantMetadataKey(tenantID))
		if err != nil && !errors.Is(err, ErrNotFound) {
			return err
		}
		_, err = s.putTenantMetadataWithMeta(ctx, tenantID, metadata, meta)
		return err
	}
	metadata.TenantID = tenantID
	data, err := marshalParquetTenantMetadata(ctx, metadata)
	if err != nil {
		return err
	}
	key := s.tenantMetadataKey(tenantID)
	if err := s.putTenantObject(ctx, tenantID, key, data); err != nil {
		s.deleteCachedTenantMetadata(tenantID)
		return err
	}
	s.setCachedTenantMetadata(tenantID, metadata, true, ObjectMeta{Key: key, Exists: true})
	return nil
}

func (s *TenantStore) putTenantMetadataWithMeta(ctx context.Context, tenantID string, metadata TenantMetadata, meta ObjectMeta) (next ObjectMeta, err error) {
	ctx, done := s.startTenantLifecyclePhase(ctx, tenantID, "metadata.write", map[string]any{"status": metadata.Status, "previous_exists": meta.Exists})
	defer func() { done(err) }()
	metadata.TenantID = tenantID
	data, err := marshalParquetTenantMetadata(ctx, metadata)
	if err != nil {
		return ObjectMeta{}, err
	}
	if s.recoverableMetadataEnabled(ctx) {
		next, err = s.putRecoverableTenantMetadata(ctx, tenantID, data, meta)
	} else {
		next, err = s.putTenantBytesWithMetaResult(ctx, tenantID, s.tenantMetadataKey(tenantID), data, meta)
	}
	if err != nil {
		return ObjectMeta{}, err
	}
	s.setCachedTenantMetadata(tenantID, metadata, true, next)
	return next, nil
}

func legacyTenantMetadata(tenantID string) TenantMetadata {
	return TenantMetadata{TenantID: tenantID, Status: TenantStatusActive}
}

func normalizeTenantStatus(status string) string {
	switch status {
	case TenantStatusDisabled, TenantStatusDeleted, TenantStatusInitializing:
		return status
	default:
		return TenantStatusActive
	}
}

func firstTime(value time.Time, fallback time.Time) time.Time {
	if value.IsZero() {
		return fallback
	}
	return value
}

func cloneStringMap(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]string, len(in))
	for key, value := range in {
		out[key] = value
	}
	return out
}

func cloneAnyMap(in map[string]any) map[string]any {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]any, len(in))
	for key, value := range in {
		out[key] = value
	}
	return out
}

func tenantInfoWithManifest(metadata TenantMetadata, manifest Manifest, exists bool) TenantInfo {
	return TenantInfo{
		TenantMetadata:   metadata,
		ManifestVersion:  manifest.Version,
		SnapshotVersion:  manifest.SnapshotVersion,
		CommitTailLength: manifestCommitTailLength(manifest),
		Exists:           exists,
		LastUpdatedAt:    manifest.UpdatedAt,
	}
}
