package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/SamuelSupe/graphdb/v2/internal/graph"
)

type IndexSpec struct {
	Name           string           `json:"name"`
	Kind           string           `json:"kind,omitempty"`
	Field          string           `json:"field,omitempty"`
	Type           string           `json:"type"`
	Status         string           `json:"status"`
	Format         string           `json:"format,omitempty"`
	Codec          string           `json:"codec,omitempty"`
	Objects        []IndexObject    `json:"objects,omitempty"`
	RowCount       int              `json:"row_count,omitempty"`
	EntryCount     int              `json:"entry_count,omitempty"`
	DistinctValues int              `json:"distinct_values,omitempty"`
	TopValues      []IndexValueStat `json:"top_values,omitempty"`
	ContentHash    string           `json:"content_hash,omitempty"`
	SchemaHash     string           `json:"schema_hash,omitempty"`
	UpdatedAt      time.Time        `json:"updated_at"`
}

type IndexObject struct {
	Role        string `json:"role"`
	Key         string `json:"key"`
	Format      string `json:"format,omitempty"`
	Codec       string `json:"codec,omitempty"`
	RowCount    int    `json:"row_count,omitempty"`
	ContentHash string `json:"content_hash,omitempty"`
	SchemaHash  string `json:"schema_hash,omitempty"`

	rangeBounds         *cachedIndexRange
	inspectKind         string
	inspectField        string
	inspectUnique       bool
	inspectRelationType string
	inspectShard        string
}

type IndexValueStat struct {
	Value string `json:"value"`
	Count int    `json:"count"`
}

type EdgeShard struct {
	AdjacencyRoot   *AdjacencyRef `json:"adjacency_root,omitempty"`
	RelationType    string        `json:"relation_type"`
	ImpactDirection string        `json:"impact_direction,omitempty"`
	Shard           string        `json:"shard"`
	Format          string        `json:"format,omitempty"`
	Codec           string        `json:"codec,omitempty"`
	Objects         []IndexObject `json:"objects,omitempty"`
	RowCount        int           `json:"row_count,omitempty"`
	EdgeCount       int           `json:"edge_count"`
	ContentHash     string        `json:"content_hash,omitempty"`
	SchemaHash      string        `json:"schema_hash,omitempty"`
	UpdatedAt       time.Time     `json:"updated_at"`
}

type EntityPageSpec struct {
	Shard          string        `json:"shard"`
	Format         string        `json:"format,omitempty"`
	Codec          string        `json:"codec,omitempty"`
	Objects        []IndexObject `json:"objects,omitempty"`
	RowCount       int           `json:"row_count,omitempty"`
	EntityCount    int           `json:"entity_count"`
	ContentHash    string        `json:"content_hash,omitempty"`
	SchemaHash     string        `json:"schema_hash,omitempty"`
	UpdatedAt      time.Time     `json:"updated_at"`
	estimatedBytes int64
}

type SecondaryIndex struct {
	LayoutVersion      int                 `json:"layout_version,omitempty"`
	TenantID           string              `json:"tenant_id,omitempty"`
	Kind               string              `json:"kind"`
	Field              string              `json:"field"`
	Unique             bool                `json:"unique"`
	Values             map[string][]string `json:"values"`
	Version            int64               `json:"version"`
	UpdatedAt          time.Time           `json:"updated_at"`
	cacheVerified      bool
	hashCanonical      bool
	logicalContentHash string
	cachedObjectGroups []secondaryIndexObjectGroup
}

type EdgeShardData struct {
	pageRole           string
	LayoutVersion      int          `json:"layout_version,omitempty"`
	TenantID           string       `json:"tenant_id,omitempty"`
	RelationType       string       `json:"relation_type"`
	Shard              string       `json:"shard"`
	Edges              []graph.Edge `json:"edges"`
	Version            int64        `json:"version"`
	UpdatedAt          time.Time    `json:"updated_at"`
	cacheVerified      bool
	hashCanonical      bool
	logicalContentHash string
	reverse            bool
	encodedParquet     []byte
}

type EntityPageData struct {
	pageRole           string
	LayoutVersion      int            `json:"layout_version,omitempty"`
	TenantID           string         `json:"tenant_id,omitempty"`
	Shard              string         `json:"shard"`
	Entities           []graph.Entity `json:"entities"`
	Version            int64          `json:"version"`
	UpdatedAt          time.Time      `json:"updated_at"`
	cacheVerified      bool
	hashCanonical      bool
	logicalContentHash string
	encodedParquet     []byte
}

type EntityRecord struct {
	LayoutVersion int          `json:"layout_version,omitempty"`
	TenantID      string       `json:"tenant_id,omitempty"`
	ID            string       `json:"id"`
	Page          string       `json:"page"`
	Ordinal       int          `json:"ordinal,omitempty"`
	PageHash      string       `json:"page_hash,omitempty"`
	PageETag      string       `json:"page_etag,omitempty"`
	ContentHash   string       `json:"content_hash,omitempty"`
	Entity        graph.Entity `json:"entity"`
	Deleted       bool         `json:"deleted,omitempty"`
	Version       int64        `json:"version"`
	UpdatedAt     time.Time    `json:"updated_at"`
}

type IndexCatalog struct {
	LayoutVersion int              `json:"layout_version,omitempty"`
	TenantID      string           `json:"tenant_id,omitempty"`
	Version       int64            `json:"version"`
	Indexes       []IndexSpec      `json:"indexes"`
	EdgeShards    []EdgeShard      `json:"edge_shards"`
	EntityPages   []EntityPageSpec `json:"entity_pages,omitempty"`
	UpdatedAt     time.Time        `json:"updated_at"`
	contentHash   string
}

func (s *TenantStore) RebuildIndexes(ctx context.Context, tenantID string) (IndexCatalog, error) {
	ctx = s.withBuildOpts(ctx, func(opts *IndexBuildOpts) {
		opts.AdjacencyEnabled = true
		// Only an explicit rebuild must rewrite an up-to-date catalog.
		// Retries share its publication queue, but can be overtaken by a repair.
		opts.ExplicitOnlineRebuild = true
	})
	return s.rebuildIndexes(ctx, tenantID, indexRebuildRequest{createCatalog: true})
}

type indexRebuildRequest struct {
	createCatalog    bool
	estimatedVersion int64
	graphBytes       int64
}

// Only explicit maintenance may create the first catalog or opt existing
// buckets into the adjacency format.
func (s *TenantStore) rebuildIndexes(ctx context.Context, tenantID string, request indexRebuildRequest) (IndexCatalog, error) {
	if err := ValidateTenantID(tenantID); err != nil {
		return IndexCatalog{}, err
	}
	if err := s.CheckTaskDiskSpace(ctx, Task{TenantID: tenantID, Type: TaskTypeIndexRebuild}); err != nil {
		return IndexCatalog{}, err
	}
	ctx, releaseView, err := s.ReadViewContext(ctx, tenantID)
	if err != nil {
		return IndexCatalog{}, err
	}
	defer releaseView()
	if !request.createCatalog {
		// A retry captures a fresh view after releasing the failed update.
		// Its tenant may never have had a catalog, or restore may have removed it.
		if _, err := s.getIndexCatalogVersionForWrite(ctx, tenantID); err != nil {
			return IndexCatalog{}, err
		}
	}
	if s.localFileStore() != nil && !s.ReplicationMode && !IsReplicatedContext(ctx) {
		return s.rebuildLocalIndexes(ctx, tenantID, request)
	}
	return s.rebuildIndexesWithView(ctx, tenantID)
}

func (s *TenantStore) rebuildLocalIndexes(ctx context.Context, tenantID string, request indexRebuildRequest) (IndexCatalog, error) {
	unlock, err := s.lockTenantForeground(ctx, tenantID)
	if err != nil {
		return IndexCatalog{}, err
	}
	work, runCtx, err := func() (*commitIndexUpdate, context.Context, error) {
		defer unlock()
		boundCtx, err := s.acquireAndBindWriterFence(ctx, tenantID)
		if err != nil {
			return nil, ctx, err
		}
		if err := s.EnsureTenantWritable(boundCtx, tenantID); err != nil {
			return nil, ctx, err
		}
		work := &commitIndexUpdate{rebuild: true, onlineRebuild: true}
		if request.createCatalog {
			loaded, err := s.loadForWriteLocked(boundCtx, tenantID)
			if err != nil {
				return nil, ctx, err
			}
			work.after, work.version = loaded.Graph, loaded.Manifest.Version
		} else {
			// A foreground commit may have repaired the catalog during backoff.
			head, meta, err := s.getManifest(boundCtx, tenantID)
			if err != nil {
				return nil, ctx, err
			}
			published, err := s.getIndexCatalogVersionForWrite(boundCtx, tenantID)
			if err != nil || published >= head.Version {
				return nil, boundCtx, err
			}
			// The read view pins this exact head. On a cache miss, defer replay
			// until the preceding publication has had a chance to cover it.
			work.manifest, work.version = head, head.Version
			if cached, ok := s.getWriteCache(tenantID); ok && sameManifestReadSet(cached.Manifest, head) {
				work.after = cached.Graph
			} else if cached, ok := s.readerGraphForWrite(tenantID, head, meta); ok {
				work.after = cached.Graph
			} else if request.estimatedVersion == head.Version {
				work.graphEstimateBytes = request.graphBytes
			}
		}
		// Serialize catalog publication with incremental updates, while later
		// graph commits remain free to publish and queue behind this rebuild.
		work.baseVersion = work.version
		s.enqueueCommitIndexUpdate(boundCtx, tenantID, work)
		return work, boundCtx, nil
	}()
	if err != nil {
		return IndexCatalog{}, err
	}
	if err := s.runCommitIndexUpdate(runCtx, tenantID, work); err != nil {
		return IndexCatalog{}, err
	}
	return s.GetIndexCatalog(runCtx, tenantID)
}

// The caller retains a shared or exclusive view until catalog publication.
func (s *TenantStore) rebuildIndexesWithView(ctx context.Context, tenantID string) (IndexCatalog, error) {
	if err := s.acquireWriterLease(ctx, tenantID); err != nil {
		return IndexCatalog{}, err
	}
	ctx, err := s.bindCurrentWriterFence(ctx, tenantID)
	if err != nil {
		return IndexCatalog{}, err
	}
	if err := s.EnsureTenantWritable(ctx, tenantID); err != nil {
		return IndexCatalog{}, err
	}
	loaded, err := s.loadForWriteLocked(ctx, tenantID)
	if err != nil {
		return IndexCatalog{}, err
	}
	return s.rebuildIndexesFromGraph(ctx, tenantID, loaded.Graph, loaded.Manifest)
}

func (s *TenantStore) rebuildIndexesFromGraph(ctx context.Context, tenantID string, g *graph.Graph, manifest Manifest) (IndexCatalog, error) {
	previous, previousMeta, found := s.previousIndexCatalog(ctx, tenantID)
	if found && previous.Version > manifest.Version {
		if err := s.acquireWriterLease(ctx, tenantID); err != nil {
			return IndexCatalog{}, err
		}
		return previous, nil
	}
	mutator := s.catalogMutator()
	ctx = mutator.WithAdjacencyInheritance(ctx, previous, found)
	definitions, err := s.getIndexDefinitions(ctx, tenantID)
	if err != nil {
		return IndexCatalog{}, err
	}
	ctx, releaseMemory, err := s.admitMaintenance(ctx, maintenanceGraphBytes(g))
	if err != nil {
		return IndexCatalog{}, err
	}
	defer releaseMemory()
	// Admission can wait behind another publication. Revalidate its CAS token
	// before encoding any files, and do not rebuild an already superseded graph.
	current, currentMeta, err := s.getIndexCatalogWithMeta(ctx, tenantID)
	if err != nil && !errors.Is(err, ErrNotFound) {
		return IndexCatalog{}, err
	}
	if err == nil && current.Version > manifest.Version {
		if err := s.acquireWriterLease(ctx, tenantID); err != nil {
			return IndexCatalog{}, err
		}
		return current, nil
	}
	previousMeta = currentMeta
	if errors.Is(err, ErrNotFound) {
		previousMeta = ObjectMeta{Key: s.indexCatalogKey(tenantID)}
	}
	artifacts, err := s.buildAndWriteIndexArtifacts(ctx, tenantID, g, manifest.Version, definitions)
	if err != nil {
		return IndexCatalog{}, err
	}
	catalog := artifacts.Catalog
	catalog.TenantID = tenantID
	s.indexLayoutFor(ctx).decorateIndexCatalog(&catalog, tenantID)
	// Versioned index artifacts are immutable. Build and upload them without the
	// tenant lock, then validate and publish the mutable catalog under the lock.
	if err := s.ensureIndexRebuildCurrent(ctx, tenantID, manifest); err != nil {
		return IndexCatalog{}, err
	}
	if err := s.writeParquetSecondaryIndexes(ctx, tenantID, artifacts.Indexes); err != nil {
		return IndexCatalog{}, err
	}
	if err := s.writeParquetEdgeShards(ctx, tenantID, artifacts.EdgeShards); err != nil {
		return IndexCatalog{}, err
	}
	entityRecordJobs, entityRecordCurrentIDs, err := s.writeParquetEntityPagesDeferredRecords(ctx, tenantID, artifacts.EntityPages, manifest.Version, true)
	if err != nil {
		return IndexCatalog{}, err
	}
	reverseCatalog, reverseMeta, err := s.prepareReverseIndex(ctx, tenantID, g, manifest.Version)
	if err != nil {
		return IndexCatalog{}, fmt.Errorf("prepare reverse index: %w", err)
	}
	unlock, err := s.lockTenantMaintenance(ctx, tenantID)
	if err != nil {
		return IndexCatalog{}, err
	}
	defer unlock()
	if err := s.acquireWriterLease(ctx, tenantID); err != nil {
		return IndexCatalog{}, err
	}
	if err := s.EnsureTenantWritable(ctx, tenantID); err != nil {
		return IndexCatalog{}, err
	}
	if err := s.ensureIndexRebuildCurrent(ctx, tenantID, manifest); err != nil {
		return IndexCatalog{}, err
	}
	currentDefinitions, err := s.getIndexDefinitions(ctx, tenantID)
	if err != nil {
		return IndexCatalog{}, err
	}
	if !slices.Equal(definitions, currentDefinitions) {
		return IndexCatalog{}, fmt.Errorf("%w: index definitions changed while rebuilding indexes", ErrConflict)
	}
	currentCatalog, currentMeta, currentFound := s.previousIndexCatalog(ctx, tenantID)
	if currentFound && currentCatalog.Version > manifest.Version {
		return currentCatalog, nil
	}
	if currentFound != found || (currentFound && currentMeta.ETag != previousMeta.ETag) {
		return IndexCatalog{}, fmt.Errorf("%w: index catalog changed while rebuilding indexes", ErrConflict)
	}
	if s.WriteEntityRecords {
		if err := mutator.PublishEntityRecords(ctx, entityRecordJobs); err != nil {
			return IndexCatalog{}, err
		}
		if err := s.tombstoneStaleEntityRecords(ctx, tenantID, entityRecordCurrentIDs, manifest.Version); err != nil {
			return IndexCatalog{}, err
		}
	}
	s.enqueueObsoleteIndexObjects(ctx, tenantID, current, catalog)
	if err := s.ensureIndexRebuildCurrent(ctx, tenantID, manifest); err != nil {
		return IndexCatalog{}, err
	}
	if err := mutator.PublishReverseCatalog(ctx, tenantID, reverseCatalog, manifest.Version, reverseMeta); err != nil {
		return IndexCatalog{}, fmt.Errorf("rebuild reverse index: %w", err)
	}
	if _, err := mutator.PublishForwardCatalog(ctx, tenantID, catalog, previousMeta, false); err != nil {
		return IndexCatalog{}, err
	}
	s.scheduleRangeCompaction(tenantID)

	return catalog, nil
}

func (s *TenantStore) ensureIndexRebuildCurrent(ctx context.Context, tenantID string, loaded Manifest) error {
	if s.executionEnv(ctx).BuildOpts.OrderedCatchup {
		return s.ensureIncrementalIndexCurrent(ctx, tenantID, loaded.Version)
	}
	if err := s.acquireWriterLease(ctx, tenantID); err != nil {
		return err
	}
	current, _, err := s.getManifest(ctx, tenantID)
	if err != nil {
		return err
	}
	if current.Version != loaded.Version ||
		current.HeadCommitID != loaded.HeadCommitID ||
		current.SnapshotKey != loaded.SnapshotKey ||
		current.SnapshotCatalogKey != loaded.SnapshotCatalogKey ||
		current.SnapshotVersion != loaded.SnapshotVersion ||
		!commitSegmentsEqual(current.CommitSegments, loaded.CommitSegments) ||
		!slices.Equal(current.CommitKeys, loaded.CommitKeys) {
		return fmt.Errorf("%w: manifest for tenant %q changed while rebuilding indexes", ErrConflict, tenantID)
	}
	return nil
}

func (s *TenantStore) previousIndexCatalog(ctx context.Context, tenantID string) (IndexCatalog, ObjectMeta, bool) {
	catalog, meta, err := s.getIndexCatalogWithMeta(ctx, tenantID)
	if err != nil {
		return IndexCatalog{}, ObjectMeta{Key: s.indexCatalogKey(tenantID)}, false
	}
	return catalog, meta, true
}

func (s *TenantStore) GetIndexCatalog(ctx context.Context, tenantID string) (IndexCatalog, error) {
	if err := ValidateTenantID(tenantID); err != nil {
		return IndexCatalog{}, err
	}
	catalog, _, err := s.loadIndexCatalog(ctx, tenantID, true)
	return catalog, err
}

// GetIndexCatalogAtVersion uses a short-lived decoded catalog cache. Catalog
// rebuilds can publish new indexes at the same graph version, so readers must
// periodically revalidate even when the requested version already matches.
func (s *TenantStore) GetIndexCatalogAtVersion(ctx context.Context, tenantID string, version int64) (IndexCatalog, error) {
	if err := ValidateTenantID(tenantID); err != nil {
		return IndexCatalog{}, err
	}
	catalog, _, err := s.loadIndexCatalog(ctx, tenantID, false)
	return catalog, err
}

func (s *TenantStore) GetIndexCatalogSnapshot(ctx context.Context, tenantID string, version int64, contentHash string) (IndexCatalog, error) {
	if err := ValidateTenantID(tenantID); err != nil {
		return IndexCatalog{}, err
	}
	if version <= 0 {
		return IndexCatalog{}, ErrNotFound
	}
	if contentHash != "" {
		if cached, ok := s.getCachedIndexCatalogSnapshot(tenantID, version, contentHash); ok {
			return cached, nil
		}
	}
	current, err := s.GetIndexCatalogAtVersion(ctx, tenantID, version)
	if err == nil && current.Version == version {
		if contentHash == "" {
			return current, nil
		}
		if cached, ok := s.getCachedIndexCatalogSnapshot(tenantID, version, contentHash); ok {
			return cached, nil
		}
	}
	if err != nil && !errors.Is(err, ErrNotFound) {
		return IndexCatalog{}, err
	}
	var data []byte
	keys := s.indexCatalogVersionHashKeys(tenantID, version, contentHash)
	for i, key := range keys {
		readCtx := ctx
		if i < len(keys)-1 {
			readCtx = withExpectedObjectNotFound(ctx)
		}
		data, _, err = s.Objects.GetWithMeta(readCtx, key)
		if !errors.Is(err, ErrNotFound) {
			break
		}
	}
	if err != nil {
		return IndexCatalog{}, err
	}
	catalog, err := decodeIndexCatalogObject(ctx, data)
	if err != nil {
		return IndexCatalog{}, err
	}
	if catalog.TenantID != "" && catalog.TenantID != tenantID {
		return IndexCatalog{}, fmt.Errorf("index catalog tenant mismatch: path tenant %q contains tenant %q", tenantID, catalog.TenantID)
	}
	if catalog.Version != version {
		return IndexCatalog{}, fmt.Errorf("index catalog version mismatch: key version %d object version %d", version, catalog.Version)
	}
	if contentHash != "" {
		hash, err := indexCatalogContentHash(catalog)
		if err != nil {
			return IndexCatalog{}, err
		}
		if hash != contentHash {
			return IndexCatalog{}, fmt.Errorf("index catalog content hash mismatch")
		}
	}
	if catalog.TenantID == "" {
		catalog.TenantID = tenantID
	}
	return catalog, nil
}

func (s *TenantStore) getIndexCatalogWithMeta(ctx context.Context, tenantID string) (IndexCatalog, ObjectMeta, error) {
	key := s.indexCatalogKey(tenantID)

	data, meta, err := s.Objects.GetWithMeta(ctx, key)
	if err != nil {
		return IndexCatalog{}, meta, err
	}
	catalog, err := decodeIndexCatalogObject(ctx, data)
	if err != nil {
		return IndexCatalog{}, meta, err
	}
	if catalog.TenantID != "" && catalog.TenantID != tenantID {
		return IndexCatalog{}, meta, fmt.Errorf("index catalog tenant mismatch: path tenant %q contains tenant %q", tenantID, catalog.TenantID)
	}
	if catalog.TenantID == "" {
		catalog.TenantID = tenantID
	}
	return catalog, meta, nil
}

func (s *TenantStore) getIndexCatalogForWriteWithMeta(ctx context.Context, tenantID string) (IndexCatalog, ObjectMeta, error) {
	if err := ValidateTenantID(tenantID); err != nil {
		return IndexCatalog{}, ObjectMeta{}, err
	}
	if catalog, meta, ok := s.getCachedIndexCatalog(tenantID); ok {
		return catalog, meta, nil
	}
	return s.loadIndexCatalog(ctx, tenantID, true)
}

func (s *TenantStore) putIndexCatalogWithMeta(ctx context.Context, tenantID string, catalog IndexCatalog, meta ObjectMeta) (ObjectMeta, error) {
	return s.putIndexCatalogWithMetaMode(ctx, tenantID, catalog, meta, false)
}

func (s *TenantStore) putIndexCatalogWithMetaFast(ctx context.Context, tenantID string, catalog IndexCatalog, meta ObjectMeta) (ObjectMeta, error) {
	return s.putIndexCatalogWithMetaMode(ctx, tenantID, catalog, meta, true)
}

func (s *TenantStore) putIndexCatalogWithMetaMode(ctx context.Context, tenantID string, catalog IndexCatalog, meta ObjectMeta, fast bool) (ObjectMeta, error) {
	s.protectCatalogObjects(tenantID, catalog)
	catalog.TenantID = tenantID
	key := s.indexCatalogKey(tenantID)
	data, err := marshalParquetIndexCatalog(ctx, catalog)
	if err != nil {
		return ObjectMeta{}, err
	}
	contentHash, err := s.putIndexCatalogVersion(ctx, tenantID, catalog, data, fast)
	if err != nil {
		return ObjectMeta{}, err
	}
	writeMeta := meta
	if writeMeta.Key != key {
		writeMeta = ObjectMeta{Key: key}
	}
	var nextMeta ObjectMeta

	nextMeta, err = s.putBytesWithMetaResult(ctx, key, data, writeMeta)

	if err != nil {
		return ObjectMeta{}, err
	}
	s.setCachedIndexCatalogWithHash(tenantID, catalog, nextMeta, contentHash)
	return nextMeta, nil
}

func (s *TenantStore) putIndexCatalogVersion(ctx context.Context, tenantID string, catalog IndexCatalog, data []byte, fast bool) (string, error) {
	hash, err := indexCatalogContentHash(catalog)
	if err != nil {
		return "", err
	}
	hashKey := s.indexLayoutFor(ctx).indexCatalogVersionHashKey(tenantID, catalog.Version, hash)
	if err := s.putImmutableIndexCatalogVersion(ctx, hashKey, catalog.Version, data, fast); err != nil {
		return "", err
	}
	if files := s.localFileStore(); files != nil && !s.ReplicationMode && !IsReplicatedContext(ctx) {
		// Keep both historical lookup paths (including old readers/cursors),
		// but allocate only one inode for identical immutable catalog contents.
		// The ordinary object-store call still performs CAS and wrapper hooks.
		ctx = context.WithValue(ctx, immutableFileLinkKey{}, immutableFileLink{
			files: files, source: hashKey, target: s.indexCatalogVersionKey(tenantID, catalog.Version),
		})
	}
	if err := s.putLegacyIndexCatalogVersion(ctx, tenantID, catalog.Version, data, fast); err != nil {
		return "", err
	}
	return hash, nil
}

func (s *TenantStore) putImmutableIndexCatalogVersion(ctx context.Context, key string, version int64, data []byte, fast bool) error {
	if !fast {
		existing, err := s.Objects.Get(ctx, key)
		if err == nil {
			if sameIndexCatalogObjectContent(ctx, existing, data) {
				return nil
			}
			return fmt.Errorf("%w: index catalog version %d already exists with different content", ErrConflict, version)
		}
		if !errors.Is(err, ErrNotFound) {
			return err
		}
	}
	if _, err := s.Objects.PutConditional(ctx, key, data, PutCondition{IfNoneMatch: true}); err == nil {
		return nil
	} else if !errors.Is(err, ErrConflict) {
		return err
	}
	existing, getErr := s.Objects.Get(ctx, key)
	if getErr != nil {
		return getErr
	}
	if sameIndexCatalogObjectContent(ctx, existing, data) {
		return nil
	}
	return fmt.Errorf("%w: index catalog version %d already exists with different content", ErrConflict, version)
}

func (s *TenantStore) putLegacyIndexCatalogVersion(ctx context.Context, tenantID string, version int64, data []byte, _ bool) error {
	key := s.indexCatalogVersionKey(tenantID, version)
	_, err := s.Objects.PutConditional(ctx, key, data, PutCondition{IfNoneMatch: true})
	if errors.Is(err, ErrConflict) {
		return nil
	}
	return err
}

func sameIndexCatalogObjectContent(ctx context.Context, left []byte, right []byte) bool {
	if bytes.Equal(left, right) {
		return true
	}
	leftCatalog, leftErr := decodeIndexCatalogObject(ctx, left)
	rightCatalog, rightErr := decodeIndexCatalogObject(ctx, right)
	if leftErr != nil || rightErr != nil {
		return false
	}
	leftHash, leftErr := indexCatalogContentHash(leftCatalog)
	rightHash, rightErr := indexCatalogContentHash(rightCatalog)
	return leftErr == nil && rightErr == nil && leftHash == rightHash
}

func decodeIndexCatalogObject(ctx context.Context, data []byte) (IndexCatalog, error) {
	if !isParquetBytes(data) {
		return IndexCatalog{}, fmt.Errorf("unsupported index catalog: only parquet catalogs are readable")
	}
	return decodeParquetIndexCatalog(ctx, data)
}

// Admission only needs the published version. Copying every index object on a
// cache hit would hold the shared metadata lock for the size of the catalog.
// Treat cached misses like a cold cache so the first index build is visible.
func (s *TenantStore) getIndexCatalogVersionForWrite(ctx context.Context, tenantID string) (int64, error) {
	s.lockMu.Lock()
	entry := s.indexCatalogCache[tenantID]
	version, exists := entry.catalog.Version, entry.meta.Exists
	s.lockMu.Unlock()
	if exists {
		return version, nil
	}
	catalog, err := s.GetIndexCatalog(withExpectedObjectNotFound(ctx), tenantID)
	return catalog.Version, err
}
