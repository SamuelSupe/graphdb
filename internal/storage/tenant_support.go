package storage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/coord"
	"github.com/SamuelSupe/graphdb/v3/internal/storage/identity"
)

var errMissingGraphManifest = errors.New("manifest missing while graph objects exist; explicit repair is required")

func (s *TenantStore) getManifest(ctx context.Context, tenantID string) (Manifest, ObjectMeta, error) {
	return s.readManifest(ctx, tenantID, false)
}

// allowMissing is only for acquiring a fence or explicitly rebuilding a head.
// Ordinary reads must not reinterpret persisted graph objects as a new tenant.
func (s *TenantStore) readManifest(ctx context.Context, tenantID string, allowMissing bool) (Manifest, ObjectMeta, error) {
	return s.readManifestWithHint(ctx, tenantID, allowMissing, nil)
}

// Only version probes supply a hint. A 304 proves the version and commit
// identity for its exact ETag but cannot supply the manifest's read set.
func (s *TenantStore) readManifestWithHint(ctx context.Context, tenantID string, allowMissing bool, hint *manifestVersionHint) (manifest Manifest, meta ObjectMeta, err error) {
	ctx, span := startStorageSpan(ctx, "graphdb.storage.read_manifest", tenantTraceAttr(tenantID))
	defer func() { endStorageSpan(span, err) }()
	key := s.manifestKey(tenantID)
	objects := s.Objects
	// Missing is a valid new-tenant probe. The semantic span still fails if
	// existing graph objects below prove that a required head was lost.
	readCtx := withExpectedObjectNotFound(ctx)
	if hint != nil && ctx.Value(snapshotReadKey{}) == nil {
		readCtx = context.WithValue(readCtx, manifestConditionKey{}, hint)
	}
	data, meta, err := objects.GetWithMeta(readCtx, key)
	if hint != nil && err == errManifestNotModified && meta.Key == key && meta.ETag == hint.etag {
		return Manifest{TenantID: tenantID, Version: hint.version, HeadCommitID: hint.commitID, DataHash: hint.dataHash}, meta, nil
	}
	if errors.Is(err, ErrNotFound) && !allowMissing {
		exists, scanErr := s.tenantGraphObjectsExist(ctx, tenantID)
		if scanErr != nil {
			return Manifest{}, ObjectMeta{}, scanErr
		}
		if exists {
			// The first writer can publish the head between our GET and LIST.
			s.clearWriterObjectKey(key)
			data, meta, err = objects.GetWithMeta(ctx, key)
			if errors.Is(err, ErrNotFound) {
				return Manifest{}, ObjectMeta{}, fmt.Errorf("%w: tenant %q", errMissingGraphManifest, tenantID)
			}
		}
	}
	if errors.Is(err, ErrNotFound) {
		return Manifest{TenantID: tenantID}, ObjectMeta{Key: key}, nil
	}
	if err != nil {
		return Manifest{}, ObjectMeta{}, err
	}
	if !isParquetBytes(data) {
		return Manifest{}, ObjectMeta{}, fmt.Errorf("unsupported manifest: only parquet manifests are readable")
	}
	manifest, err = decodeParquetManifest(ctx, data)
	if err != nil {
		return Manifest{}, ObjectMeta{}, err
	}
	if manifest.TenantID != tenantID {
		return Manifest{}, ObjectMeta{}, fmt.Errorf("manifest tenant mismatch: key tenant %q contains tenant %q", tenantID, manifest.TenantID)
	}
	if cache, ok := objects.(*WriterObjectCache); ok {
		cache.rememberManifestVersion(key, data, manifest)
	}
	return manifest, meta, nil
}

func (s *TenantStore) putManifest(ctx context.Context, tenantID string, manifest Manifest, meta ObjectMeta) error {
	_, err := s.putManifestMeta(ctx, tenantID, manifest, meta)
	return err
}

func (s *TenantStore) putManifestMeta(ctx context.Context, tenantID string, manifest Manifest, meta ObjectMeta) (ObjectMeta, error) {
	var fence writerFenceRef
	if bound, ok := s.writerFenceFromContext(ctx, tenantID); ok {
		// bindCurrentWriterFence below verifies and, if necessary, renews this
		// exact fence immediately before publication.
		fence = bound.fence
	} else {
		l, _, ok := s.getCachedWriterLeaseAny(tenantID)
		if !ok {
			if err := s.acquireWriterLease(ctx, tenantID); err != nil {
				return ObjectMeta{}, err
			}
			l, _, ok = s.getCachedWriterLeaseAny(tenantID)
			if !ok {
				return ObjectMeta{}, fmt.Errorf("%w: tenant %q has no cached writer fence", ErrLeaseHeld, tenantID)
			}
		}
		fence = writerFenceRef{ownerID: l.OwnerID, token: l.FenceToken, epoch: l.FenceEpoch}
	}
	if fence.token == "" || fence.epoch <= 0 {
		return ObjectMeta{}, fmt.Errorf("%w: tenant %q has an invalid writer fence", ErrLeaseHeld, tenantID)
	}
	if manifest.WriterFence != "" && manifest.WriterFence != fence.token {
		return ObjectMeta{}, fmt.Errorf("%w: tenant %q manifest belongs to another writer fence", ErrLeaseHeld, tenantID)
	}
	if manifest.WriterFenceEpoch > fence.epoch {
		return ObjectMeta{}, fmt.Errorf("%w: tenant %q manifest belongs to a newer writer fence", ErrLeaseHeld, tenantID)
	}
	manifest.TenantID = tenantID
	manifest.WriterFence = fence.token
	manifest.WriterFenceEpoch = fence.epoch
	if meta.Exists && s.s3IngestOptimizations && s.writerFenceBound(ctx, tenantID) {
		// The manifest is immutable here. Encode during the remote fence
		// check, and join it before either publishing or returning an error.
		checked := make(chan error, 1)
		go func() { checked <- s.ensureBoundWriterLease(ctx, tenantID, fence) }()
		data, err := s.encodeManifest(ctx, manifest)
		if leaseErr := <-checked; leaseErr != nil {
			return ObjectMeta{}, leaseErr
		}
		if err != nil {
			return ObjectMeta{}, err
		}
		if err := s.EnsureTenantWritable(ctx, tenantID); err != nil {
			return ObjectMeta{}, err
		}
		return s.publishManifestBytes(ctx, tenantID, manifest, meta, data)
	}
	boundCtx, err := s.bindCurrentWriterFence(ctx, tenantID)
	if err != nil {
		return ObjectMeta{}, err
	}
	ctx = boundCtx
	if err := s.EnsureTenantWritable(ctx, tenantID); err != nil {
		return ObjectMeta{}, err
	}
	if !meta.Exists {
		if s.s3IngestOptimizations && s.coordStore() == nil {
			if err := s.initializeLocalIngestGeneration(ctx, tenantID); err != nil {
				return ObjectMeta{}, err
			}
		}
		if err := s.ensureInitialTenantMetadata(ctx, tenantID); err != nil {
			return ObjectMeta{}, err
		}
	}
	return s.putManifestMetaUnchecked(ctx, tenantID, manifest, meta)
}

func (s *TenantStore) putManifestMetaUnchecked(ctx context.Context, tenantID string, manifest Manifest, meta ObjectMeta) (ObjectMeta, error) {
	manifest.TenantID = tenantID
	data, err := s.encodeManifest(ctx, manifest)
	if err != nil {
		return ObjectMeta{}, err
	}
	return s.publishManifestBytes(ctx, tenantID, manifest, meta, data)
}

func (s *TenantStore) encodeManifest(ctx context.Context, manifest Manifest) ([]byte, error) {
	compact := s.s3IngestOptimizations && len(manifest.CommitSegments)+len(manifest.CommitKeys) >= 32
	return encodeParquetManifest(ctx, manifest, compact)
}

func (s *TenantStore) publishManifestBytes(ctx context.Context, tenantID string, manifest Manifest, meta ObjectMeta, data []byte) (ObjectMeta, error) {
	condition := PutCondition{}
	if meta.Exists {
		condition.IfMatch = meta.ETag
	} else {
		condition.IfNoneMatch = true
	}
	next, err := s.Objects.PutConditional(ctx, s.manifestKey(tenantID), data, condition)
	if errors.Is(err, ErrLeaseHeld) {
		if bound, ok := s.writerFenceFromContext(ctx, tenantID); ok {
			s.evictCachedWriterLeaseIfMatches(tenantID, bound.fence)
		} else if manifest.WriterFence != "" && manifest.WriterFenceEpoch > 0 {
			s.evictCachedWriterLeaseIfMatches(tenantID, writerFenceRef{
				ownerID: s.InstanceID,
				token:   manifest.WriterFence,
				epoch:   manifest.WriterFenceEpoch,
			})
		}
	}
	if errors.Is(err, ErrConflict) {
		s.recordManifestCASConflict(ctx, tenantID)
		return ObjectMeta{}, fmt.Errorf("%w: manifest for tenant %q changed while publishing", ErrConflict, tenantID)
	}
	// In pure-S3 mode, initial manifest creation (!meta.Exists, IfNoneMatch) is not
	// fenced by a prior manifest ETag (publishWriterFence skips missing manifests).
	// Verify post-PUT that our writer fence is still current and no purge tombstone
	// appeared, rolling back the newly created manifest if fenced.
	if err == nil && s.coordStore() == nil && !meta.Exists {
		if bound, ok := s.writerFenceFromContext(ctx, tenantID); ok {
			checkCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			fenceErr := s.writerFenceStillCurrent(checkCtx, tenantID, bound.fence)
			if fenceErr == nil {
				if purged, pErr := s.tenantPurgeTombstoneExists(checkCtx, tenantID); pErr != nil {
					fenceErr = pErr
				} else if purged {
					fenceErr = ErrTenantDeleted
				}
			}
			if fenceErr != nil {
				rollbackErr := s.rollbackTenantWrite(checkCtx, s.manifestKey(tenantID), next, nil, ObjectMeta{})
				if rollbackErr != nil && !errors.Is(rollbackErr, ErrConflict) && !errors.Is(rollbackErr, ErrNotFound) && !errors.Is(rollbackErr, ErrConditionalDeleteUnsupported) {
					return ObjectMeta{}, errors.Join(fenceErr, fmt.Errorf("rollback stale initial manifest %q: %w", s.manifestKey(tenantID), rollbackErr))
				}
				return ObjectMeta{}, fenceErr
			}
		}
	}
	return next, err
}

func (s *TenantStore) publishWriterFence(ctx context.Context, tenantID string, lease WriterLease) error {
	if lease.FenceToken == "" || lease.FenceEpoch <= 0 {
		return fmt.Errorf("writer fence token is required")
	}
	if s.coordStore() != nil {
		ctx = coord.WithFenceCheck(ctx, coord.FenceCheck{
			Namespace:  coord.TenantLeaseNamespace(s.Prefix, tenantID),
			OwnerID:    lease.OwnerID,
			FenceToken: lease.FenceToken,
			FenceEpoch: lease.FenceEpoch,
		})
	}
	key := s.manifestKey(tenantID)
	for attempt := 0; attempt < s.retryCount(); attempt++ {
		s.clearWriterObjectKey(key)
		manifest, meta, err := s.readManifest(ctx, tenantID, true)
		if err != nil {
			return err
		}
		if !meta.Exists || (manifest.WriterFence == lease.FenceToken && manifest.WriterFenceEpoch == lease.FenceEpoch) {
			return nil
		}
		if manifest.WriterFenceEpoch > lease.FenceEpoch ||
			(manifest.WriterFenceEpoch == lease.FenceEpoch && manifest.WriterFenceEpoch > 0 && manifest.WriterFence != lease.FenceToken) {
			return fmt.Errorf("%w: tenant %q has a newer writer fence", ErrLeaseHeld, tenantID)
		}
		manifest.WriterFence = lease.FenceToken
		manifest.WriterFenceEpoch = lease.FenceEpoch
		if _, err := s.putManifestMetaUnchecked(ctx, tenantID, manifest, meta); err == nil {
			return nil
		} else if !errors.Is(err, ErrConflict) {
			return err
		}
		if err := retryDelay(ctx, attempt); err != nil {
			return err
		}
	}
	return fmt.Errorf("%w: manifest for tenant %q changed while fencing writer", ErrConflict, tenantID)
}

func (s *TenantStore) manifestKey(tenantID string) string {
	return path.Join(s.Prefix, "tenants", tenantID, "manifest.parquet")
}

func (s *TenantStore) tenantObjectPrefix(tenantID string) string {
	return path.Join(s.Prefix, "tenants", tenantID) + "/"
}

func (s *TenantStore) tenantRegistryKey() string {
	return path.Join(s.Prefix, "tenants", "_registry.parquet")
}

func (s *TenantStore) validateTenantObjectKey(tenantID string, key string) error {
	if key == "" {
		return nil
	}
	prefix := s.tenantObjectPrefix(tenantID)
	if !strings.HasPrefix(key, prefix) {
		return fmt.Errorf("object key %q is outside tenant prefix %q", key, prefix)
	}
	return nil
}

func errTenantCommitMismatch(tenantID string, key string, commitTenantID string) error {
	return fmt.Errorf("commit tenant mismatch: key tenant %q object %q contains tenant %q", tenantID, key, commitTenantID)
}

func (s *TenantStore) commitKey(tenantID string, version int64, commitID string) string {
	name := fmt.Sprintf("%020d-%s.parquet", version, commitID)
	return path.Join(s.Prefix, "tenants", tenantID, "commits", name)
}

func (s *TenantStore) commitPrefix(tenantID string) string {
	return path.Join(s.Prefix, "tenants", tenantID, "commits") + "/"
}

func (s *TenantStore) commitSegmentKey(tenantID string, firstVersion int64, lastVersion int64, contentHash string) string {
	hash := contentHash
	if len(hash) > 16 {
		hash = hash[:16]
	}
	name := fmt.Sprintf("%020d-%020d-%s.parquet", firstVersion, lastVersion, hash)
	return path.Join(s.commitSegmentPrefix(tenantID), name)
}

func (s *TenantStore) commitSegmentPrefix(tenantID string) string {
	return path.Join(s.Prefix, "tenants", tenantID, "commits", "segments") + "/"
}

func (s *TenantStore) commitIdempotencyKey(tenantID string, idempotencyKey string) string {
	return path.Join(s.Prefix, "tenants", tenantID, "idempotency", "commits", identity.ObjectSegment(idempotencyKey)+".parquet")
}

func (s *TenantStore) snapshotKey(tenantID string, version int64) string {
	name := fmt.Sprintf("%020d.parquet", version)
	return path.Join(s.Prefix, "tenants", tenantID, "snapshots", name)
}

func (s *TenantStore) snapshotPrefix(tenantID string) string {
	return path.Join(s.Prefix, "tenants", tenantID, "snapshots") + "/"
}

func (s *TenantStore) snapshotCatalogKey(tenantID string, version int64) string {
	return path.Join(s.snapshotVersionPrefix(tenantID, version), "catalog.parquet")
}

func (s *TenantStore) snapshotSchemaKey(tenantID string, version int64) string {
	return path.Join(s.snapshotVersionPrefix(tenantID, version), "schema.parquet")
}

func (s *TenantStore) snapshotEntityPageKey(tenantID string, version int64, shard string) string {
	return path.Join(s.snapshotVersionPrefix(tenantID, version), "entities", "pages", identity.ObjectSegment(shard)+".parquet")
}

func (s *TenantStore) snapshotEdgeShardKey(tenantID string, version int64, relationType string, shard string) string {
	return path.Join(s.snapshotVersionPrefix(tenantID, version), "edges", identity.ObjectSegment(relationType), identity.ObjectSegment(shard)+".parquet")
}

func (s *TenantStore) snapshotVersionPrefix(tenantID string, version int64) string {
	return path.Join(s.Prefix, "tenants", tenantID, "snapshots", "sharded", "v"+strconv.FormatInt(version, 10))
}

func (s *TenantStore) writerLeaseKey(tenantID string) string {
	return path.Join(s.Prefix, "tenants", tenantID, "control", "writer-lease.parquet")
}

func (s *TenantStore) tenantMetadataKey(tenantID string) string {
	return path.Join(s.Prefix, "tenants", tenantID, "metadata.parquet")
}

func (s *TenantStore) sourcePolicyKey(tenantID string) string {
	return path.Join(s.Prefix, "tenants", tenantID, "config", "source-policy.parquet")
}

func (s *TenantStore) tenantConfigKey(tenantID string) string {
	return path.Join(s.Prefix, "tenants", tenantID, "config", "tenant-config.parquet")
}

func (s *TenantStore) relationSchemaCatalogKey(tenantID string) string {
	return path.Join(s.Prefix, "tenants", tenantID, "extensions", "v1.1", "relation-schemas.json")
}

func (s *TenantStore) reverseIndexCatalogKey(tenantID string) string {
	return path.Join(s.Prefix, "tenants", tenantID, "extensions", "v1.1", "reverse-index", "catalog.json")
}

func (s *TenantStore) reverseIndexPrefix(tenantID string) string {
	return path.Join(s.Prefix, "tenants", tenantID, "extensions", "v1.1", "reverse-index") + "/"
}

func (s *TenantStore) reverseEdgeShardVersionKey(tenantID string, version int64, relationType string, shard string) string {
	return path.Join(s.Prefix, "tenants", tenantID, "extensions", "v1.1", "reverse-index", "v"+strconv.FormatInt(version, 10), identity.ObjectSegment(relationType), identity.ObjectSegment(shard)+".parquet")
}

func (s *TenantStore) receiptSourcePrefix(tenantID, source string) string {
	return path.Join(s.Prefix, "tenants", tenantID, "ingest", identity.ObjectSegment(source)) + "/"
}

func (s *TenantStore) ingestBatchKey(tenantID string, source string, collectorID string, batchID string) string {
	return path.Join(s.receiptSourcePrefix(tenantID, source), "batches", identity.ObjectSegment(collectorID), identity.ObjectSegment(batchID)+".parquet")
}

func (s *TenantStore) ingestBatchPrefix(tenantID string, source string, collectorID string) string {
	return path.Join(s.receiptSourcePrefix(tenantID, source), "batches", identity.ObjectSegment(collectorID)) + "/"
}

func (s *TenantStore) legacyIngestBatchKey(tenantID string, source string, batchID string) string {
	return path.Join(s.receiptSourcePrefix(tenantID, source), "batches", identity.ObjectSegment(batchID)+".parquet")
}

func (s *TenantStore) ingestIdempotencyKey(tenantID string, source string, collectorID string, idempotencyKey string) string {
	return path.Join(s.receiptSourcePrefix(tenantID, source), "idempotency", identity.ObjectSegment(collectorID), identity.ObjectSegment(idempotencyKey)+".parquet")
}

func (s *TenantStore) ingestAttemptFailureKey(tenantID string, ownerID string, source string, collectorID string, batchID string) string {
	return s.ingestAttemptKey(tenantID, ownerID, source, collectorID, batchID, "attempt-failures")
}

func (s *TenantStore) ingestAttemptResolutionKey(tenantID string, ownerID string, source string, collectorID string, batchID string) string {
	return s.ingestAttemptKey(tenantID, ownerID, source, collectorID, batchID, "attempt-resolutions")
}

func (s *TenantStore) ingestAttemptKey(tenantID, ownerID, source, collectorID, batchID, kind string) string {
	if strings.TrimSpace(ownerID) == "" {
		ownerID = "local"
	}
	if ValidateIngestStorageIdentifiers(IngestRequest{Source: source, CollectorID: collectorID, BatchID: batchID}) != nil {
		// An invalid legacy identity still needs a durable, queryable outcome.
		data, _ := json.Marshal([]string{ownerID, source, collectorID, batchID})
		sum := sha256.Sum256(data)
		return path.Join(s.tenantObjectPrefix(tenantID), "ingest", "invalid-"+kind, hex.EncodeToString(sum[:])+".parquet")
	}
	return path.Join(
		s.Prefix,
		"tenants",
		tenantID,
		"ingest",
		identity.ObjectSegment(source),
		kind,
		identity.ObjectSegment(ownerID),
		identity.ObjectSegment(collectorID),
		identity.ObjectSegment(batchID)+".parquet",
	)
}

func (s *TenantStore) legacyIngestIdempotencyKey(tenantID string, source string, idempotencyKey string) string {
	return path.Join(s.receiptSourcePrefix(tenantID, source), "idempotency", identity.ObjectSegment(idempotencyKey)+".parquet")
}

func (s *TenantStore) collectorStatusKey(tenantID string, source string, collectorID string) string {
	return path.Join(s.Prefix, "tenants", tenantID, "ingest", identity.ObjectSegment(source), "collectors", identity.ObjectSegment(collectorID)+".parquet")
}

func (s *TenantStore) deadLetterPrefix(tenantID string, source string) string {
	return path.Join(s.Prefix, "tenants", tenantID, "ingest", identity.ObjectSegment(source), "deadletters") + "/"
}

func (s *TenantStore) deadLetterKey(tenantID string, source string, id string) string {
	return path.Join(s.deadLetterPrefix(tenantID, source), identity.ObjectSegment(id)+".parquet")
}

func (s *TenantStore) savedQueryPrefix(tenantID string) string {
	return path.Join(s.Prefix, "tenants", tenantID, "queries") + "/"
}

func (s *TenantStore) savedQueryKey(tenantID string, name string) string {
	return path.Join(s.savedQueryPrefix(tenantID), identity.ObjectSegment(name)+".parquet")
}

func (s *TenantStore) indexCatalogKey(tenantID string) string {
	return path.Join(s.Prefix, "tenants", tenantID, "indexes", "catalog.parquet")
}

func (s *TenantStore) indexDefinitionsKey(tenantID string) string {
	return path.Join(s.Prefix, "tenants", tenantID, "indexes", "definitions.parquet")
}

func (s *TenantStore) indexTaskKey(tenantID string, taskID string) string {
	return path.Join(s.Prefix, "tenants", tenantID, "indexes", "tasks", identity.ObjectSegment(taskID)+".parquet")
}

func (s *TenantStore) indexRebuildRunningTaskKey(tenantID string) string {
	return path.Join(s.Prefix, "tenants", tenantID, "indexes", "running", "rebuild.parquet")
}

func (s *TenantStore) indexTaskPrefix(tenantID string) string {
	return path.Join(s.Prefix, "tenants", tenantID, "indexes", "tasks") + "/"
}

func (s *TenantStore) taskKey(tenantID string, taskID string) string {
	return path.Join(s.Prefix, "tenants", tenantID, "tasks", identity.ObjectSegment(taskID)+".parquet")
}

func (s *TenantStore) taskPrefix(tenantID string) string {
	return path.Join(s.Prefix, "tenants", tenantID, "tasks") + "/"
}

func (s *TenantStore) taskResultKey(tenantID string, taskID string) string {
	return path.Join(s.Prefix, "tenants", tenantID, "tasks", "results", identity.ObjectSegment(taskID)+".parquet")
}

func (s *TenantStore) backupManifestKey(tenantID string, backupID string) string {
	return path.Join(s.Prefix, "tenants", tenantID, "backups", identity.ObjectSegment(backupID), "manifest.parquet")
}

func (s *TenantStore) secondaryIndexPrefix(tenantID string) string {
	return path.Join(s.Prefix, "tenants", tenantID, "indexes", "fields") + "/"
}

func (s *TenantStore) edgeShardPrefix(tenantID string) string {
	return path.Join(s.Prefix, "tenants", tenantID, "indexes", "edges") + "/"
}

func (s *TenantStore) entityPagePrefix(tenantID string) string {
	return path.Join(s.Prefix, "tenants", tenantID, "indexes", "entities", "pages") + "/"
}

func (s *TenantStore) entityRecordKey(tenantID string, entityID string) string {
	return path.Join(s.Prefix, "tenants", tenantID, "indexes", "entities", "by-id", identity.ObjectSegment(entityID)+".parquet")
}

func (s *TenantStore) entityRecordPrefix(tenantID string) string {
	return path.Join(s.Prefix, "tenants", tenantID, "indexes", "entities", "by-id") + "/"
}

func cleanPrefix(prefix string) string {
	return strings.Trim(strings.TrimSpace(prefix), "/")
}

func (s parquetIndexLayout) indexCatalogVersionKey(tenantID string, version int64) string {
	return path.Join(s.parquetVersionPrefix(tenantID, version), "catalog.parquet")
}

func (s parquetIndexLayout) indexCatalogVersionHashKey(tenantID string, version int64, hash string) string {
	if hash == "" {
		return s.indexCatalogVersionKey(tenantID, version)
	}
	return s.parquetVersionObjectKey(tenantID, version, path.Join("catalogs", identity.ObjectSegment(hash)+".parquet"))
}

func (s parquetIndexLayout) parquetEntityPageVersionKey(tenantID string, version int64, shard string) string {
	return s.parquetVersionObjectKey(tenantID, version, path.Join("entities", "pages", identity.ObjectSegment(shard)+".parquet"))
}

func (s parquetIndexLayout) parquetEntityPagePackVersionKey(tenantID string, version int64, packID string) string {
	return s.parquetVersionObjectKey(tenantID, version, path.Join("entities", "pages", "packs", identity.ObjectSegment(packID)+".parquet"))
}

func (s parquetIndexLayout) parquetSecondaryIndexVersionKey(tenantID string, version int64, kind string, field string) string {
	return s.parquetVersionObjectKey(tenantID, version, path.Join("fields", identity.ObjectSegment(kind), identity.ObjectSegment(field)+".parquet"))
}

func (s parquetIndexLayout) parquetSecondaryIndexShardVersionKey(tenantID string, version int64, kind string, field string, shard string) string {
	return s.parquetVersionObjectKey(tenantID, version, path.Join("fields", identity.ObjectSegment(kind), identity.ObjectSegment(field), "shards", identity.ObjectSegment(shard)+".parquet"))
}

func (s parquetIndexLayout) parquetEdgeShardVersionKey(tenantID string, version int64, relationType string, shard string) string {
	return s.parquetVersionObjectKey(tenantID, version, path.Join("edges", identity.ObjectSegment(relationType), identity.ObjectSegment(shard)+".parquet"))
}

func (s parquetIndexLayout) parquetEdgeShardPackVersionKey(tenantID string, version int64, relationType string, packID string) string {
	return s.parquetVersionObjectKey(tenantID, version, path.Join("edges", identity.ObjectSegment(relationType), "packs", identity.ObjectSegment(packID)+".parquet"))
}

func (s parquetIndexLayout) parquetVersionPrefix(tenantID string, version int64) string {
	return path.Join(s.Prefix, "tenants", tenantID, "indexes", "parquet", "versions", "v"+strconv.FormatInt(version, 10))
}

func (s parquetIndexLayout) parquetVersionRootPrefix(tenantID string) string {
	return path.Join(s.Prefix, "tenants", tenantID, "indexes", "parquet", "versions") + "/"
}
