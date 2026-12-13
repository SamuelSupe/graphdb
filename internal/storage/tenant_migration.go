package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"strings"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/storage/codec"
	"github.com/SamuelSupe/graphdb/v3/internal/storage/identity"
)

const tenantMigrationSampleLimit = 100

type TenantMigrationOptions struct {
	DryRun    bool `json:"dry_run,omitempty"`
	Overwrite bool `json:"overwrite,omitempty"`
}

type TenantMigrationReport struct {
	SourceTenantID string                  `json:"source_tenant_id"`
	TargetTenantID string                  `json:"target_tenant_id"`
	SourcePrefix   string                  `json:"source_prefix"`
	TargetPrefix   string                  `json:"target_prefix"`
	DryRun         bool                    `json:"dry_run,omitempty"`
	Overwrite      bool                    `json:"overwrite,omitempty"`
	TargetExists   bool                    `json:"target_exists,omitempty"`
	Objects        int                     `json:"objects"`
	Bytes          int64                   `json:"bytes"`
	Copied         int                     `json:"copied,omitempty"`
	Skipped        int                     `json:"skipped,omitempty"`
	Samples        []TenantMigrationObject `json:"samples,omitempty"`
	StartedAt      time.Time               `json:"started_at"`
	FinishedAt     time.Time               `json:"finished_at"`
}

type TenantMigrationObject struct {
	SourceKey string `json:"source_key"`
	TargetKey string `json:"target_key"`
	Bytes     int64  `json:"bytes,omitempty"`
	ETag      string `json:"etag,omitempty"`
	SHA256    string `json:"sha256,omitempty"`
}

// CopyTenantObjects stages and validates a pinned tenant before replacement.
// An exclusively opened local target uses recoverable directory publication;
// other object stores publish individual objects and cannot guarantee atomic
// replacement on target IO failure. DryRun inventories objects without validation.
// Actual migration requires source management metadata, including for an empty
// destination. Overwrite does not bypass source validation.
func CopyTenantObjects(ctx context.Context, source *TenantStore, sourceTenantID string, target *TenantStore, targetTenantID string, options TenantMigrationOptions) (TenantMigrationReport, error) {
	if source == nil || target == nil {
		return TenantMigrationReport{}, fmt.Errorf("source and target stores are required")
	}
	if targetTenantID == "" {
		targetTenantID = sourceTenantID
	}
	if err := ValidateTenantID(sourceTenantID); err != nil {
		return TenantMigrationReport{}, err
	}
	if err := ValidateTenantID(targetTenantID); err != nil {
		return TenantMigrationReport{}, err
	}
	if sourceTenantID != targetTenantID {
		return TenantMigrationReport{}, fmt.Errorf("cross-tenant migration rewrites embedded tenant ids; use tenant backup/restore instead")
	}

	started := mutationTime(ctx)
	sourcePrefix := source.tenantObjectPrefix(sourceTenantID)
	targetPrefix := target.tenantObjectPrefix(targetTenantID)
	report := TenantMigrationReport{
		SourceTenantID: sourceTenantID,
		TargetTenantID: targetTenantID,
		SourcePrefix:   sourcePrefix,
		TargetPrefix:   targetPrefix,
		DryRun:         options.DryRun,
		Overwrite:      options.Overwrite,
		StartedAt:      started,
	}
	if !options.DryRun && sameTenantMigrationLocation(
		source.Objects, sourcePrefix, target.Objects, targetPrefix,
	) {
		return report, fmt.Errorf(
			"%w: source and target tenant locations are identical",
			ErrConflict,
		)
	}

	if options.DryRun {
		found := false
		err := scanObjectPrefix(ctx, source.Objects, sourcePrefix, func(
			objects []ObjectInfo,
		) error {
			for _, object := range objects {
				found = true
				report.Objects++
				report.Bytes += object.Size
				report.Skipped++
				if len(report.Samples) < tenantMigrationSampleLimit {
					relative := strings.TrimPrefix(object.Key, sourcePrefix)
					report.Samples = append(report.Samples, TenantMigrationObject{
						SourceKey: object.Key,
						TargetKey: targetPrefix + relative,
						Bytes:     object.Size,
						ETag:      object.ETag,
					})
				}
			}
			return nil
		})
		if err != nil {
			return report, err
		}
		if !found {
			return report, ErrNotFound
		}
		report.FinishedAt = mutationTime(ctx)
		return report, nil
	}
	release, err := source.PinReadView(ctx, sourceTenantID)
	if err != nil {
		return report, err
	}
	defer release()
	sourceManifest, meta, err := source.getManifest(ctx, sourceTenantID)
	if err != nil {
		return report, err
	}
	if !meta.Exists {
		return report, ErrNotFound
	}
	// Reject missing or unreadable lifecycle controls before acquiring a target
	// writer fence or changing any target objects. The staged copy is validated
	// again before publication, so source loss during copying cannot slip through.
	if err := source.validateTenantMigrationMetadata(ctx, sourceTenantID); err != nil {
		return report, err
	}
	return copyTenantMigrationStaged(ctx, source, sourceTenantID, target, targetTenantID, options, report, sourceManifest)
}

func copyTenantObjects(ctx context.Context, source *TenantStore, sourceTenantID string, target *TenantStore, targetTenantID string, options TenantMigrationOptions, report TenantMigrationReport, sourceManifest Manifest) (TenantMigrationReport, error) {
	sourceMetadata, sourceConfigured, _, err := source.getTenantMetadataWithMetaFresh(ctx, sourceTenantID)
	if err != nil {
		return report, err
	}
	if !sourceConfigured || sourceMetadata.Status == TenantStatusInitializing {
		return report, fmt.Errorf("%w: source tenant management metadata is missing or incomplete", ErrInvalidArgument)
	}
	metadataBytes, err := source.Objects.Get(ctx, source.tenantMetadataKey(sourceTenantID))
	if err != nil {
		return report, err
	}
	sourcePrefix := source.tenantObjectPrefix(sourceTenantID)
	targetPrefix := target.tenantObjectPrefix(targetTenantID)
	report.TargetExists, err = target.tenantDataExists(ctx, targetTenantID)
	if err != nil {
		return report, err
	}
	if report.TargetExists && !options.Overwrite {
		return report, fmt.Errorf(
			"%w: target tenant %q already exists",
			ErrConflict, targetTenantID,
		)
	}
	defer target.pinWriterLease(targetTenantID)()
	targetCtx, err := target.acquireAndBindWriterFence(ctx, targetTenantID)
	if err != nil {
		return report, err
	}
	report.TargetExists, err = target.tenantDataExists(targetCtx, targetTenantID)
	if err != nil {
		return report, err
	}
	if report.TargetExists && !options.Overwrite {
		return report, fmt.Errorf(
			"%w: target tenant %q already exists",
			ErrConflict,
			targetTenantID,
		)
	}
	lease, _, ok := target.getCachedWriterLeaseAny(targetTenantID)
	if !ok {
		return report, fmt.Errorf("%w: target tenant %q has no active writer fence", ErrLeaseHeld, targetTenantID)
	}
	targetFence := writerFenceRef{ownerID: lease.OwnerID, token: lease.FenceToken, epoch: lease.FenceEpoch}
	// Preserve a management record throughout non-atomic replacement. A failed
	// copy stays blocked as initializing and can only be resumed explicitly.
	pendingMetadata := initializingMetadata(sourceMetadata, "migration")
	if err := target.putTenantMetadata(withTenantMetadataOperation(targetCtx, "migration"), targetTenantID, pendingMetadata); err != nil {
		return report, err
	}
	if report.TargetExists && options.Overwrite {
		err := scanObjectPrefix(
			targetCtx, target.Objects, targetPrefix,
			func(objects []ObjectInfo) error {
				for _, object := range objects {
					if object.Key == target.writerLeaseKey(targetTenantID) || object.Key == target.tenantMetadataKey(targetTenantID) {
						continue
					}
					if err := target.deleteTenantObject(
						targetCtx, targetTenantID, object.Key,
					); err != nil {
						return err
					}
				}
				return nil
			},
		)
		if err != nil {
			return report, err
		}
		target.invalidateTenantState(targetTenantID)
	}
	writeObject := func(writeCtx context.Context, key string, data []byte) error {
		return target.putTenantObject(writeCtx, targetTenantID, key, data)
	}
	segmentHashes, segmentObjectHashes, err := source.copyTenantMigrationSegments(
		targetCtx,
		sourceTenantID,
		targetPrefix,
		sourceManifest,
		writeObject,
	)
	if err != nil {
		return report, err
	}
	// Pin mutable index catalogs before scanning so a concurrent source commit
	// beyond sourceManifest.Version cannot poison target's index catalogs.
	var pinnedIndexCatalogData []byte
	if raw, err := source.Objects.Get(ctx, sourcePrefix+"indexes/catalog.parquet"); err == nil {
		if catalog, decErr := decodeIndexCatalogObject(ctx, raw); decErr == nil && catalog.Version <= sourceManifest.Version {
			pinnedIndexCatalogData = raw
		}
	} else if !errors.Is(err, ErrNotFound) {
		return report, err
	}
	var pinnedRevIndexCatalogData []byte
	if len(pinnedIndexCatalogData) > 0 {
		if raw, err := source.Objects.Get(ctx, sourcePrefix+"extensions/v1.1/reverse-index/catalog.json"); err == nil {
			var rev ReverseIndexCatalog
			if json.Unmarshal(raw, &rev) == nil && rev.Version <= sourceManifest.Version {
				pinnedRevIndexCatalogData = raw
			}
		} else if !errors.Is(err, ErrNotFound) {
			return report, err
		}
	}

	found := false
	manifestFound := false
	metadataFound := false
	manifestSample := -1
	metadataSample := -1
	indexCatalogSample := -1
	revIndexCatalogSample := -1
	err = scanObjectPrefix(ctx, source.Objects, sourcePrefix, func(
		objects []ObjectInfo,
	) error {
		pending := make([]tenantMigrationPendingObject, 0, len(objects))
		for _, object := range objects {
			if err := objectContextErr(ctx); err != nil {
				return err
			}
			found = true
			relative := strings.TrimPrefix(object.Key, sourcePrefix)
			report.Objects++
			report.Bytes += object.Size
			if relative == "control/writer-lease.parquet" ||
				strings.HasPrefix(relative, "coordination/") ||
				strings.HasPrefix(relative, "manifests/") ||
				strings.HasPrefix(relative, "control-archives/") ||
				strings.HasPrefix(relative, "metadata-snapshots/") ||
				strings.HasPrefix(relative, "wal/") ||
				tenantMigrationRelativeExceedsVersion(object.Key, relative, sourceManifest.Version) {
				report.Skipped++
				continue
			}
			targetKey := targetPrefix + relative
			sampleIndex := -1
			if len(report.Samples) < tenantMigrationSampleLimit {
				report.Samples = append(report.Samples, TenantMigrationObject{
					SourceKey: object.Key,
					TargetKey: targetKey,
					Bytes:     object.Size,
					ETag:      object.ETag,
				})
				sampleIndex = len(report.Samples) - 1
			}
			if relative == "metadata.parquet" {
				metadataFound = true
				metadataSample = sampleIndex
				continue
			}
			if relative == "manifest.parquet" {
				manifestFound = true
				manifestSample = sampleIndex
				continue
			}
			if relative == "indexes/catalog.parquet" {
				indexCatalogSample = sampleIndex
				if len(pinnedIndexCatalogData) == 0 {
					report.Skipped++
				}
				continue
			}
			if relative == "extensions/v1.1/reverse-index/catalog.json" {
				revIndexCatalogSample = sampleIndex
				if len(pinnedRevIndexCatalogData) == 0 {
					report.Skipped++
				}
				continue
			}
			if strings.HasPrefix(relative, "commits/segments/") {
				hash, copied := segmentObjectHashes[object.Key]
				if !copied {
					report.Skipped++
					continue
				}
				report.Copied++
				if sampleIndex >= 0 {
					report.Samples[sampleIndex].SHA256 = hash
				}
				continue
			}
			pending = append(pending, tenantMigrationPendingObject{
				object: object, targetKey: targetKey, sampleIndex: sampleIndex,
			})
		}
		hashes, copied, err := source.copyTenantMigrationPage(
			targetCtx,
			sourceTenantID,
			targetTenantID,
			targetPrefix,
			segmentHashes,
			targetFence,
			pending,
			writeObject,
		)
		for index, ok := range copied {
			if !ok {
				continue
			}
			report.Copied++
			if sampleIndex := pending[index].sampleIndex; sampleIndex >= 0 {
				report.Samples[sampleIndex].SHA256 = hashes[index]
			}
		}
		return err
	})
	if err != nil {
		return report, err
	}
	if !found || !manifestFound {
		return report, fmt.Errorf("source tenant %q has no manifest object", sourceTenantID)
	}
	if !metadataFound {
		return report, fmt.Errorf("%w: migration source listing is missing management metadata", ErrInvalidArgument)
	}
	if len(pinnedIndexCatalogData) > 0 {
		rewritten, _, _, err := source.rewriteTenantMigrationObject(
			targetCtx, pinnedIndexCatalogData, sourcePrefix+"indexes/catalog.parquet",
			sourceTenantID, targetTenantID, sourcePrefix, targetPrefix, segmentHashes, targetFence,
		)
		if err != nil {
			return report, err
		}
		if err := writeObject(targetCtx, targetPrefix+"indexes/catalog.parquet", rewritten); err != nil {
			return report, err
		}
		report.Copied++
		if indexCatalogSample >= 0 {
			report.Samples[indexCatalogSample].SHA256 = codec.ContentHash(rewritten)
		}
	}
	if len(pinnedRevIndexCatalogData) > 0 {
		rewritten, _, _, err := source.rewriteTenantMigrationObject(
			targetCtx, pinnedRevIndexCatalogData, sourcePrefix+"extensions/v1.1/reverse-index/catalog.json",
			sourceTenantID, targetTenantID, sourcePrefix, targetPrefix, segmentHashes, targetFence,
		)
		if err != nil {
			return report, err
		}
		if err := writeObject(targetCtx, targetPrefix+"extensions/v1.1/reverse-index/catalog.json", rewritten); err != nil {
			return report, err
		}
		report.Copied++
		if revIndexCatalogSample >= 0 {
			report.Samples[revIndexCatalogSample].SHA256 = codec.ContentHash(rewritten)
		}
	}
	manifest := cloneManifest(sourceManifest)
	rewriteTenantMigrationManifest(
		&manifest,
		targetTenantID,
		sourcePrefix,
		targetPrefix,
		targetFence,
		segmentHashes,
	)
	manifestData, err := marshalParquetManifest(ctx, manifest)
	if err != nil {
		return report, err
	}
	if err := writeObject(
		targetCtx, target.manifestKey(targetTenantID), manifestData,
	); err != nil {
		return report, err
	}
	report.Copied++
	if manifestSample >= 0 {
		report.Samples[manifestSample].SHA256 = codec.ContentHash(manifestData)
	}
	if err := writeObject(targetCtx, target.tenantMetadataKey(targetTenantID), metadataBytes); err != nil {
		return report, err
	}
	target.invalidateTenantState(targetTenantID)
	if metadataSample >= 0 {
		report.Samples[metadataSample].SHA256 = codec.ContentHash(metadataBytes)
	}
	report.Copied++
	if err := target.addTenantToRegistry(targetCtx, targetTenantID); err != nil {
		return report, err
	}
	report.FinishedAt = mutationTime(ctx)
	return report, nil
}

func tenantMigrationRelativeExceedsVersion(key, relative string, maxVersion int64) bool {
	if strings.HasPrefix(relative, "snapshots/") {
		if version, ok := snapshotIdentityFromKey(key); ok {
			return version > maxVersion
		}
		if strings.HasPrefix(relative, "snapshots/sharded/v") {
			rest := strings.TrimPrefix(relative, "snapshots/sharded/v")
			if slash := strings.IndexByte(rest, '/'); slash > 0 {
				if version, err := parseStrictPositiveVersion(rest[:slash]); err == nil {
					return version > maxVersion
				}
			}
		}
	}
	if strings.HasPrefix(relative, "indexes/parquet/versions/v") {
		rest := strings.TrimPrefix(relative, "indexes/parquet/versions/v")
		if slash := strings.IndexByte(rest, '/'); slash > 0 {
			if version, err := parseStrictPositiveVersion(rest[:slash]); err == nil {
				return version > maxVersion
			}
		}
	}
	return false
}

func parseStrictPositiveVersion(raw string) (int64, error) {
	if raw == "" {
		return 0, fmt.Errorf("empty version")
	}
	var v int64
	for i := 0; i < len(raw); i++ {
		if raw[i] < '0' || raw[i] > '9' {
			return 0, fmt.Errorf("invalid version %q", raw)
		}
		v = v*10 + int64(raw[i]-'0')
	}
	return v, nil
}

func logicalRelativeParquetKey(relative string) string {
	if !strings.HasPrefix(relative, "indexes/parquet/versions/v") {
		return relative
	}
	dir, name := path.Split(relative)
	if !strings.HasPrefix(name, flatIndexObjectPrefix) {
		return relative
	}
	if decoded, ok := decodeFlatIndexObjectName(name); ok {
		return dir + decoded
	}
	return relative
}

func isVersionedIndexCatalogRelative(relative string) bool {
	relative = logicalRelativeParquetKey(relative)
	if !strings.HasPrefix(relative, "indexes/parquet/versions/v") || !strings.HasSuffix(relative, ".parquet") {
		return false
	}
	rest := strings.TrimPrefix(relative, "indexes/parquet/versions/v")
	slash := strings.IndexByte(rest, '/')
	if slash <= 0 {
		return false
	}
	tail := rest[slash+1:]
	if tail == "catalog.parquet" {
		return true
	}
	if strings.HasPrefix(tail, "catalogs/") && !strings.Contains(strings.TrimPrefix(tail, "catalogs/"), "/") {
		return true
	}
	return false
}

func isHashedVersionedIndexCatalogRelative(relative string) bool {
	logical := logicalRelativeParquetKey(relative)
	return isVersionedIndexCatalogRelative(logical) && strings.Contains(logical, "/catalogs/")
}

func tenantMigrationObjectNeedsRewrite(relative string) bool {
	return relative == "manifest.parquet" ||
		relative == "indexes/catalog.parquet" ||
		isVersionedIndexCatalogRelative(relative) ||
		relative == "extensions/v1.1/reverse-index/catalog.json" ||
		strings.HasPrefix(relative, "indexes/entities/by-id/") ||
		strings.HasPrefix(relative, "snapshots/sharded/") &&
			strings.HasSuffix(relative, "/catalog.parquet") ||
		strings.HasPrefix(relative, "backups/") &&
			strings.HasSuffix(relative, "/manifest.parquet")
}

func (s *TenantStore) rewriteTenantMigrationObject(ctx context.Context, data []byte, key string, tenantID string, targetTenantID string, sourcePrefix string, targetPrefix string, segmentHashes map[string]string, targetFence writerFenceRef) ([]byte, string, bool, error) {
	relative := strings.TrimPrefix(key, sourcePrefix)
	switch {
	case relative == "manifest.parquet":
		manifest, err := decodeParquetManifest(ctx, data)
		if err != nil {
			return nil, "", false, err
		}
		rewriteTenantMigrationManifest(
			&manifest,
			targetTenantID,
			sourcePrefix,
			targetPrefix,
			targetFence,
			segmentHashes,
		)
		rewritten, err := marshalParquetManifest(ctx, manifest)
		return rewritten, "", true, err
	case strings.HasPrefix(relative, "snapshots/sharded/") && strings.HasSuffix(relative, "/catalog.parquet"):
		catalog, err := decodeParquetShardedSnapshotCatalog(ctx, data)
		if err != nil {
			return nil, "", false, err
		}
		catalog.TenantID = targetTenantID
		catalog.Key = rewriteTenantObjectKey(catalog.Key, sourcePrefix, targetPrefix)
		catalog.Schema.Key = rewriteTenantObjectKey(catalog.Schema.Key, sourcePrefix, targetPrefix)
		for i := range catalog.EntityPages {
			catalog.EntityPages[i].Key = rewriteTenantObjectKey(catalog.EntityPages[i].Key, sourcePrefix, targetPrefix)
		}
		for i := range catalog.EdgeShards {
			catalog.EdgeShards[i].Key = rewriteTenantObjectKey(catalog.EdgeShards[i].Key, sourcePrefix, targetPrefix)
		}
		rewritten, err := marshalParquetShardedSnapshotCatalog(ctx, catalog)
		return rewritten, "", true, err
	case relative == "indexes/catalog.parquet" || isVersionedIndexCatalogRelative(relative):
		catalog, err := decodeIndexCatalogObject(ctx, data)
		if err != nil {
			return nil, "", false, err
		}
		catalog.TenantID = targetTenantID
		for i := range catalog.Indexes {
			wasObjectSetHash := catalog.Indexes[i].ContentHash != "" &&
				catalog.Indexes[i].ContentHash == secondaryIndexObjectSetContentHash(catalog.Indexes[i].Objects)
			for j := range catalog.Indexes[i].Objects {
				catalog.Indexes[i].Objects[j].Key = rewriteTenantObjectKey(catalog.Indexes[i].Objects[j].Key, sourcePrefix, targetPrefix)
			}
			if wasObjectSetHash {
				catalog.Indexes[i].ContentHash = secondaryIndexObjectSetContentHash(catalog.Indexes[i].Objects)
			}
		}
		for i := range catalog.EdgeShards {
			for j := range catalog.EdgeShards[i].Objects {
				catalog.EdgeShards[i].Objects[j].Key = rewriteTenantObjectKey(catalog.EdgeShards[i].Objects[j].Key, sourcePrefix, targetPrefix)
			}
		}
		for i := range catalog.EntityPages {
			for j := range catalog.EntityPages[i].Objects {
				catalog.EntityPages[i].Objects[j].Key = rewriteTenantObjectKey(catalog.EntityPages[i].Objects[j].Key, sourcePrefix, targetPrefix)
			}
		}
		for i := range catalog.EntityPages {
			if hasIndexRanges(catalog.EntityPages[i].Objects) {
				catalog.EntityPages[i].ContentHash = rangeObjectsHash(catalog.EntityPages[i].Objects)
			}
		}
		for i := range catalog.EdgeShards {
			if hasIndexRanges(catalog.EdgeShards[i].Objects) {
				catalog.EdgeShards[i].ContentHash = rangeObjectsHash(catalog.EdgeShards[i].Objects)
			}
		}
		catalog.contentHash = ""
		rewritten, err := marshalParquetIndexCatalog(ctx, catalog)
		if err != nil {
			return nil, "", false, err
		}
		rewrittenTargetKey := ""
		if isHashedVersionedIndexCatalogRelative(relative) {
			newHash, hashErr := indexCatalogContentHash(catalog)
			if hashErr != nil {
				return nil, "", false, hashErr
			}
			logicalRel := logicalRelativeParquetKey(relative)
			versionDir := path.Dir(path.Dir(logicalRel))
			catalogRel := path.Join("catalogs", identity.ObjectSegment(newHash)+".parquet")
			if strings.HasPrefix(path.Base(relative), flatIndexObjectPrefix) {
				if flatName, ok := flatIndexObjectName(catalogRel); ok {
					rewrittenTargetKey = targetPrefix + path.Join(versionDir, flatName)
				}
			}
			if rewrittenTargetKey == "" {
				rewrittenTargetKey = targetPrefix + path.Join(versionDir, catalogRel)
			}
		}
		return rewritten, rewrittenTargetKey, true, nil
	case relative == "extensions/v1.1/reverse-index/catalog.json":
		var catalog ReverseIndexCatalog
		if err := json.Unmarshal(data, &catalog); err != nil {
			return nil, "", false, err
		}
		catalog.TenantID = targetTenantID
		for i := range catalog.EdgeShards {
			for j := range catalog.EdgeShards[i].Objects {
				catalog.EdgeShards[i].Objects[j].Key = rewriteTenantObjectKey(catalog.EdgeShards[i].Objects[j].Key, sourcePrefix, targetPrefix)
			}
		}
		for i := range catalog.EdgeShards {
			if hasIndexRanges(catalog.EdgeShards[i].Objects) {
				catalog.EdgeShards[i].ContentHash = rangeObjectsHash(catalog.EdgeShards[i].Objects)
			}
		}
		rewritten, err := json.Marshal(catalog)
		return rewritten, "", true, err
	case strings.HasPrefix(relative, "indexes/entities/by-id/"):
		id, _, err := s.entityIDFromRecordKey(tenantID, key)
		if err != nil {
			return nil, "", false, err
		}
		record, err := decodeParquetEntityRecord(ctx, data, tenantID, id)
		if err != nil {
			return nil, "", false, err
		}
		record.TenantID = targetTenantID
		record.Page = rewriteTenantObjectKey(record.Page, sourcePrefix, targetPrefix)
		record.ContentHash = entityRecordContentHash(record)
		rewritten, err := marshalParquetEntityRecord(ctx, record)
		return rewritten, "", true, err
	case strings.HasPrefix(relative, "backups/") && strings.HasSuffix(relative, "/manifest.parquet"):
		_, backupID, ok := s.backupManifestIdentityFromKey(key)
		if !ok {
			return nil, "", false, fmt.Errorf("invalid backup manifest key")
		}
		manifest, err := s.loadBackupManifestFromBytes(ctx, data, tenantID, backupID)
		if err != nil {
			return nil, "", false, err
		}
		manifest.TenantID = targetTenantID
		manifest.BackupRecordKey = rewriteTenantObjectKey(manifest.BackupRecordKey, sourcePrefix, targetPrefix)
		for i := range manifest.Objects {
			manifest.Objects[i].Key = rewriteTenantObjectKey(manifest.Objects[i].Key, sourcePrefix, targetPrefix)
		}
		rewritten, err := marshalParquetTaskResult(ctx, targetTenantID, backupID+"-manifest", taskResult(manifest))
		return rewritten, "", true, err
	default:
		return nil, "", false, nil
	}
}

func cloneManifest(manifest Manifest) Manifest {
	manifest.CommitKeys = append([]string(nil), manifest.CommitKeys...)
	manifest.CommitSegments = append([]CommitSegmentRef(nil), manifest.CommitSegments...)
	return manifest
}

func rewriteTenantMigrationManifest(
	manifest *Manifest,
	targetTenantID string,
	sourcePrefix string,
	targetPrefix string,
	targetFence writerFenceRef,
	segmentHashes map[string]string,
) {
	manifest.TenantID = targetTenantID
	manifest.WriterFence = targetFence.token
	manifest.WriterFenceEpoch = targetFence.epoch
	manifest.SnapshotKey = rewriteTenantObjectKey(manifest.SnapshotKey, sourcePrefix, targetPrefix)
	manifest.SnapshotCatalogKey = rewriteTenantObjectKey(
		manifest.SnapshotCatalogKey, sourcePrefix, targetPrefix,
	)
	for i := range manifest.CommitKeys {
		manifest.CommitKeys[i] = rewriteTenantObjectKey(
			manifest.CommitKeys[i], sourcePrefix, targetPrefix,
		)
	}
	for i := range manifest.CommitSegments {
		oldKey := manifest.CommitSegments[i].Key
		manifest.CommitSegments[i].Key = rewriteTenantObjectKey(
			oldKey, sourcePrefix, targetPrefix,
		)
		if hash := segmentHashes[oldKey]; hash != "" {
			manifest.CommitSegments[i].ContentHash = hash
		}
	}
}

func rewriteCommitSegmentObject(ctx context.Context, data []byte, tenantID string, sourcePrefix string, targetPrefix string) ([]byte, string, error) {
	_, items, err := decodeParquetCommitSegmentObject(ctx, data, tenantID, CommitSegmentRef{})
	if err != nil {
		return nil, "", err
	}
	for i := range items {
		items[i].Key = rewriteTenantObjectKey(items[i].Key, sourcePrefix, targetPrefix)
	}
	hash, err := commitSegmentPayloadHash(items)
	if err != nil {
		return nil, "", err
	}
	rewritten, err := marshalParquetCommitSegment(ctx, tenantID, items)
	if err != nil {
		return nil, "", err
	}
	return rewritten, hash, nil
}

func rewriteTenantObjectKey(key string, sourcePrefix string, targetPrefix string) string {
	if key == "" || !strings.HasPrefix(key, sourcePrefix) {
		return key
	}
	return targetPrefix + strings.TrimPrefix(key, sourcePrefix)
}
