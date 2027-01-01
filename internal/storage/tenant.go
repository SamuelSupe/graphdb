package storage

import (
	"container/list"
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/backupstore"
	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"github.com/SamuelSupe/graphdb/v3/internal/storage/catalog"
	"github.com/SamuelSupe/graphdb/v3/internal/storage/identity"
	"golang.org/x/sync/errgroup"
)

type (
	Manifest         = catalog.Manifest
	CommitSegmentRef = catalog.CommitSegmentRef
)

type CommitResult struct {
	Manifest
	ReadableVersion   int64                          `json:"readable_version,omitempty"`
	ReadAfterCommitID string                         `json:"read_after_commit_id,omitempty"`
	Skipped           bool                           `json:"skipped,omitempty"`
	IdempotentReplay  bool                           `json:"idempotent_replay,omitempty"`
	DataHash          string                         `json:"data_hash,omitempty"`
	Suppressed        []graph.FieldConflict          `json:"suppressed,omitempty"`
	CanonicalEntities []graph.EntityCanonicalization `json:"canonical_entities,omitempty"`
	CanonicalEdges    []graph.EdgeCanonicalization   `json:"canonical_edges,omitempty"`
	IndexWarnings     []string                       `json:"index_warnings,omitempty"`
	indexUpdate       *commitIndexUpdate
}

type snapshotRecord struct {
	LayoutVersion int    `json:"layout_version,omitempty"`
	TenantID      string `json:"tenant_id,omitempty"`
	graph.Snapshot
	normalized bool
}

type CommitOptions struct {
	ExpectedVersion *int64
	IdempotencyKey  string
	// WriteBackpressureChecked avoids repeating the full admission scan when
	// the HTTP layer already completed it for this request.
	WriteBackpressureChecked bool
	// AfterPublication releases external tenant admission after a local commit
	// is published and its index work is ordered. The caller must keep its
	// global resource bound until CommitWithReport returns. It is not an ACK:
	// indexes and idempotency completion still finish before returning.
	AfterPublication    func() `json:"-"`
	directCommit        *directCommitReservation
	collectorState      *CollectorStateUpdate
	ingestPreconditions []IngestPrecondition
	ingestAcceptedAt    time.Time
	rejectSuppressed    bool
}

// TenantStore coordinates versioned graph storage, derived indexes, backups,
// maintenance, and async tasks for all tenants over an ObjectStore backend.
type TenantStore struct {
	snapshotLoads           snapshotLoadGroup
	writeCacheEvictions     uint64
	writeCacheOversized     uint64
	maintenanceHints        maintenanceHintQueue
	indexGCCandidates       indexGCCandidateQueue
	ingestReceiptHints      ingestReceiptHintCache
	tenantCreates           map[string]chan struct{}
	entityPageDecodes       entityPageDecodeGroup
	TaskLogger              TaskLogger
	SnapshotLoadConcurrency int
	SegmentLoadConcurrency  int
	MaxCITypeCatalogTenants int
	CITypeCatalogTTL        time.Duration
	ciTypeCatalogCache      map[string]cachedCITypeCatalog
	ciTypeCatalogOrder      *list.List
	ciTypeCatalogLRU        map[string]*list.Element
	ciTypeCatalogLoading    map[string]chan struct{}
	queryMu                 sync.Mutex
	queryUnavailable        map[string]queryIndexFailure
	Objects                 ObjectStore
	viewGateRuntime         *viewRuntime
	viewsMu                 sync.RWMutex
	readViews               []*ReaderCache
	viewGenerations         sync.Map
	unsubscribe             func()
	Backups                 *backupstore.Repository

	parquetIndexLayout

	objectProbeMu                 sync.Mutex
	objectProbeActive             *objectStoreProbeCall
	lockMu                        sync.Mutex
	tenantLocks                   map[string]*tenantLock
	tenantRegistryMu              sync.Mutex
	writeCacheMu                  sync.Mutex
	writeCache                    map[string]loadedGraph
	writeCacheOrder               []string
	writeCacheBytes               int64
	writerLeaseCache              map[string]cachedWriterLease
	writerFencePins               map[string]int
	gcRetiredAt                   map[string]time.Time
	registeredTenantCache         map[string]struct{}
	collectorStatusCache          map[string]cachedCollectorStatus
	readerHeartbeatCache          map[string]cachedReaderHeartbeat
	objectKeyMu                   sync.Mutex
	objectKeyCache                map[string]struct{}
	objectKeySizes                map[string]int64
	objectKeyPrefixes             map[string]map[string]struct{}
	objectKeyIndexed              int
	tenantMetadataCache           map[string]*cachedTenantMetadata
	tenantMetadataStaging         bool
	metadataRepairMu              sync.Mutex
	metadataLocks                 map[string]chan struct{}
	metadataRepairs               map[string]bool
	metadataRepairQueue           chan string
	MetadataRecoveryLogger        IngestLogger
	purgeTombstoneCache           map[string]cachedTenantPurgeTombstone
	sourcePolicyCache             map[string]cachedSourcePolicy
	tenantConfigCache             map[string]*cachedTenantConfig
	indexCatalogCache             map[string]cachedIndexCatalog
	indexCatalogLoads             map[string]*indexCatalogLoad
	indexCatalogGeneration        map[string]uint64
	indexUpdateMu                 sync.Mutex
	indexUpdateTails              map[string]chan struct{}
	localIndexMaintenance         map[string]int
	localMaintenanceWait          map[string]*localMaintenanceCompletion
	indexUnreservedTails          map[string]chan struct{}
	indexDeferredTails            map[string]chan struct{}
	pendingIngestIndexes          map[string]*commitIndexUpdate
	maintenance                   *maintenanceResources
	activeIngestIndexUpdates      int
	reverseIndexCatalogCache      map[string]cachedReverseIndexCatalog
	reverseIndexCatalogLoads      map[string]*reverseIndexCatalogLoad
	reverseIndexCatalogGeneration map[string]uint64
	compiledScanCatalogCache      map[string]*compiledScanCatalog
	indexCache                    *indexObjectCache
	indexFills                    cacheEpoch
	entityPageCache               *entityPageCache
	edgeLookupCache               *edgeLookupCache
	adjacencyCache                *decodedLookupCache[adjacencyNode]
	fieldLookupCache              *decodedLookupCache[map[string][]string]
	taskMu                        sync.Mutex
	queuedTaskCatalogs            map[string]*queuedTaskCatalog
	terminalTaskHeaders           map[taskListKey]Task
	taskHeaderEpoch               uint64
	taskCancels                   map[string]context.CancelFunc
	taskDone                      map[string]chan struct{}
	taskActive                    map[string]Task
	taskWorkers                   sync.WaitGroup
	backgroundCtx                 context.Context
	stopBackground                context.CancelFunc
	gcResumeSessions              gcResumeSessionCache
	taskClosing                   bool
	taskShutdownOnce              sync.Once
	taskShutdownDone              chan struct{}
	taskQueueSlots                chan struct{}
	taskExecutionSlots            chan struct{}
	taskBackupSlots               chan struct{}
	taskResidentSlots             chan struct{}
	taskTenantSlots               []chan struct{}
	InstanceID                    string
	AdvertiseEndpoint             string
	ReaderID                      string
	ReadOnly                      bool
	LeaseTTL                      time.Duration
	WriterLeaseIdleTTL            time.Duration
	GCGracePeriod                 time.Duration
	LifecycleCacheTTL             time.Duration
	TaskPersistenceTimeout        time.Duration
	MaxRetries                    int

	MaxWriteCacheTenants            int
	MaxMaintenanceBytes             int64
	MaxWriteCacheBytes              int64
	IndexDeltaOverlayMaxLag         int
	deltaOverlayMu                  sync.Mutex
	deltaOverlayCache               map[deltaOverlayCacheKey]*CommitTailDelta
	readerSchemas                   map[string]*readerSchemaPrefix
	OutOfCoreWriteThresholdEntities int
	outOfCoreCommits                atomic.Uint64
	outOfCoreDeferredIndexUpdates   atomic.Uint64
	costTracker                     *TenantCostTracker
	lastDRProbe                     atomic.Pointer[ShadowDRProbeReport]
	IndexPrefetchTimeout            time.Duration
	// WriteIndexRangePages requires all readers upgraded; false writes the downgrade-compatible layout.
	WriteIndexRangePages       bool
	WriteIndexAdjacencyPages   bool
	UseEntityRecordsForRead    bool
	MaterializeCollectorStatus bool
	GovernanceMode             string
	StrictContentHash          bool
	PipelinedIndexRebuild      bool
	s3IngestOptimizations      bool
	s3IndexOptimizations       bool
	manifestVersions           *manifestVersionHints
	s3ReceiptDirectories       bool
	Backpressure               *WritePressure
	backpressureObserver       BackpressureObserver
	cacheObserver              ReaderCacheObserver

	ingestBarrier      func(context.Context, string) error
	ingestReceiptMu    sync.RWMutex
	ingestReceiptGuard func(string, IngestRequest) bool
}

type loadedGraph struct {
	Graph      *graph.Graph
	Manifest   Manifest
	Meta       ObjectMeta
	DataHash   string
	CommitTail commitTailCache
	CacheBytes int64
	// Used only by history reads immediately after replay, never for cache identity.
	replayedHead replayedHead
	// A digest-verified boundary discovered on load, before a writer persists it.
	verifiedLegacyMergeThrough int64
}

func NewTenantStore(objects ObjectStore, prefix string) *TenantStore {
	instanceID, err := identity.NewCommitID()
	if err != nil {
		instanceID = fmt.Sprintf("%d", time.Now().UnixNano())
	}
	backgroundCtx, stopBackground := context.WithCancel(context.Background())
	var tracker *TenantCostTracker
	if metered := FindMeteredObjectStore(objects); metered != nil {
		if metered.CostTracker == nil {
			metered.CostTracker = NewTenantCostTracker()
		}
		tracker = metered.CostTracker
	} else {
		tracker = NewTenantCostTracker()
	}
	caps := ResolveStoreCapabilities(objects)
	standalone := caps.OptimizeIngest && caps.ConditionalWrites && FindCoordinatedObjectStore(objects) == nil
	store := &TenantStore{
		costTracker:             tracker,
		ciTypeCatalogCache:      map[string]cachedCITypeCatalog{},
		ciTypeCatalogOrder:      list.New(),
		ciTypeCatalogLRU:        map[string]*list.Element{},
		ciTypeCatalogLoading:    map[string]chan struct{}{},
		MaxCITypeCatalogTenants: 4096,
		CITypeCatalogTTL:        defaultCITypeCatalogTTL,
		SnapshotLoadConcurrency: 8,
		SegmentLoadConcurrency:  8,
		backgroundCtx:           backgroundCtx, stopBackground: stopBackground,
		PipelinedIndexRebuild: caps.PipelinedIndexBuild,
		s3IngestOptimizations: standalone,
		s3IndexOptimizations:  caps.OptimizeIndex,
		s3ReceiptDirectories:  standalone && caps.ReceiptDirectories,
		Objects:               objects,
		viewGateRuntime:       newViewRuntime(),
		parquetIndexLayout: parquetIndexLayout{
			Prefix:                 cleanPrefix(prefix),
			WriteEntityRecords:     true,
			EntityPagePackMaxBytes: defaultEntityPagePackMaxBytes,
		},
		tenantLocks:                   map[string]*tenantLock{},
		writeCache:                    map[string]loadedGraph{},
		writerLeaseCache:              map[string]cachedWriterLease{},
		writerFencePins:               map[string]int{},
		gcRetiredAt:                   map[string]time.Time{},
		registeredTenantCache:         map[string]struct{}{},
		collectorStatusCache:          map[string]cachedCollectorStatus{},
		readerHeartbeatCache:          map[string]cachedReaderHeartbeat{},
		objectKeyCache:                map[string]struct{}{},
		objectKeyPrefixes:             map[string]map[string]struct{}{},
		tenantMetadataCache:           map[string]*cachedTenantMetadata{},
		purgeTombstoneCache:           map[string]cachedTenantPurgeTombstone{},
		sourcePolicyCache:             map[string]cachedSourcePolicy{},
		tenantConfigCache:             map[string]*cachedTenantConfig{},
		indexCatalogCache:             map[string]cachedIndexCatalog{},
		indexCatalogLoads:             map[string]*indexCatalogLoad{},
		indexCatalogGeneration:        map[string]uint64{},
		indexUpdateTails:              map[string]chan struct{}{},
		indexUnreservedTails:          map[string]chan struct{}{},
		indexDeferredTails:            map[string]chan struct{}{},
		reverseIndexCatalogCache:      map[string]cachedReverseIndexCatalog{},
		reverseIndexCatalogLoads:      map[string]*reverseIndexCatalogLoad{},
		reverseIndexCatalogGeneration: map[string]uint64{},
		compiledScanCatalogCache:      map[string]*compiledScanCatalog{},
		indexCache:                    newIndexObjectCache(4096),
		entityPageCache:               newEntityPageCache(2048),
		edgeLookupCache:               newEdgeLookupCache(2048, defaultEdgeLookupCacheMaxBytes),
		adjacencyCache:                newDecodedLookupCache(256, 16<<20, adjacencyNodeBytes),
		fieldLookupCache:              newDecodedLookupCache(2048, 64<<20, estimateFieldLookupBytes),
		taskCancels:                   map[string]context.CancelFunc{},
		taskActive:                    map[string]Task{},
		taskQueueSlots:                make(chan struct{}, defaultTaskQueueLimit),
		taskExecutionSlots:            make(chan struct{}, defaultTaskExecutionLimit),
		taskBackupSlots:               make(chan struct{}, 2),
		taskResidentSlots:             make(chan struct{}, defaultTaskResidentLimit),
		taskTenantSlots:               newTaskTenantSlots(defaultTaskTenantStripes),
		InstanceID:                    instanceID,
		ReaderID:                      instanceID,
		LeaseTTL:                      defaultTenantLeaseTTL(objects),
		LifecycleCacheTTL:             time.Second,
		TaskPersistenceTimeout:        10 * time.Second,
		MaxRetries:                    3,

		MaxWriteCacheTenants:       128,
		MaxWriteCacheBytes:         512 * 1024 * 1024,
		MaxMaintenanceBytes:        defaultMaintenanceBytes,
		maintenance:                &maintenanceResources{builds: make(chan struct{}, defaultMaintenanceBuildConcurrent), encodes: make(chan struct{}, indexWriteConcurrency)},
		IndexPrefetchTimeout:       defaultIndexObjectPrefetchTimeout,
		MaterializeCollectorStatus: true,
	}
	if standalone {
		// Avoid evicting an entire hot tenant on each sequential sweep.
		// The shared 32 MiB and 65,536 entry caps are unchanged.
		store.ingestReceiptHints.maxPerTenant = ingestReceiptHintMaxEntries / 2
	}
	if source, ok := unwrapTenantMigrationStore(objects).(interface {
		OnChangeWithRemoval(func(string, bool)) func()
	}); ok {
		store.unsubscribe = source.OnChangeWithRemoval(func(key string, removed bool) {
			store.localFileChangedWithRemoval(key, removed)
		})
	} else if source, ok := unwrapTenantMigrationStore(objects).(interface{ OnChange(func(string)) func() }); ok {
		store.unsubscribe = source.OnChange(func(key string) {
			store.localFileChanged(key)
		})
	}
	return store
}

func defaultTenantLeaseTTL(objects ObjectStore) time.Duration {
	if isS3BackedStore(objects) {
		return DefaultWriterLeaseTTL
	}
	return 0
}

// InitTenant publishes lifecycle metadata through the fenced manifest guard.
func (s *TenantStore) InitTenant(ctx context.Context, tenantID string) (Manifest, error) {
	if err := ValidateTenantID(tenantID); err != nil {
		return Manifest{}, err
	}
	unlock, err := s.lockTenantForeground(ctx, tenantID)
	if err != nil {
		return Manifest{}, err
	}
	defer unlock()
	boundCtx, err := s.acquireAndBindWriterFence(ctx, tenantID)
	if err != nil {
		return Manifest{}, err
	}
	ctx = boundCtx
	g, dataHash, cacheBytes, err := newEmptyTenantGraph()
	if err != nil {
		return Manifest{}, err
	}
	manifest := Manifest{LayoutVersion: CurrentObjectLayoutVersion, TenantID: tenantID, UpdatedAt: mutationTime(ctx), DataHash: dataHash}
	meta, err := s.putManifestMeta(ctx, tenantID, manifest, ObjectMeta{Key: s.manifestKey(tenantID)})
	if err != nil {
		return manifest, err
	}
	if err := s.addTenantToRegistry(ctx, tenantID); err != nil {
		return manifest, fmt.Errorf("register tenant %q: %w", tenantID, err)
	}
	s.setWriteCacheContext(ctx, tenantID, loadedGraph{
		Graph: g, Manifest: manifest, Meta: meta,
		DataHash:   dataHash,
		CommitTail: emptyCommitTailCache(),
		CacheBytes: cacheBytes,
	})
	return manifest, nil
}

func newEmptyTenantGraph() (*graph.Graph, string, int64, error) {
	return newEmptyTenantGraphWithPreset("")
}

func newEmptyTenantGraphWithPreset(preset graph.SchemaPreset) (*graph.Graph, string, int64, error) {
	g := graph.NewWithOptions(graph.GraphOptions{RelationPreset: preset})
	if _, err := g.ContentFingerprint(); err != nil {
		return nil, "", 0, err
	}
	dataHash, logicalBytes, err := g.ContentHashWithLogicalSize()
	return g, dataHash, writeCacheBytesForGraph(g, logicalBytes), err
}

func (s *TenantStore) cachedTenantSchemaPreset(tenantID string) (graph.SchemaPreset, bool) {
	s.lockMu.Lock()
	cached, ok := s.tenantMetadataCache[tenantID]
	s.lockMu.Unlock()
	if !ok || cached == nil || !cached.configured || cached.metadata.SchemaPreset == "" {
		return "", false
	}
	preset, err := graph.ParseSchemaPreset(cached.metadata.SchemaPreset)
	if err != nil {
		return "", false
	}
	return preset, true
}

func (s *TenantStore) Commit(ctx context.Context, tenantID string, mutations graph.Mutations, opts CommitOptions) (Manifest, error) {
	result, err := s.CommitWithReport(ctx, tenantID, mutations, opts)
	return result.Manifest, err
}

func (s *TenantStore) Compact(ctx context.Context, tenantID string) (Manifest, error) {
	if err := ValidateTenantID(tenantID); err != nil {
		return Manifest{}, err
	}
	defer s.pinWriterLease(tenantID)()

	boundCtx, err := s.acquireAndBindWriterFence(ctx, tenantID)
	if err != nil {
		return Manifest{}, err
	}
	ctx = boundCtx
	if err := s.EnsureTenantWritable(ctx, tenantID); err != nil {
		return Manifest{}, err
	}
	readCtx, releaseView, err := s.ReadViewContext(ctx, tenantID)
	if err != nil {
		return Manifest{}, err
	}
	loaded, err := s.loadForWriteLocked(readCtx, tenantID)
	releaseView()
	if err != nil {
		return Manifest{}, err
	}
	if loaded.Manifest.Version == 0 {
		return s.compactEmptyTenant(ctx, tenantID, loaded.Meta.Exists)
	}
	g := loaded.Graph
	manifest := loaded.Manifest
	alreadyCompacted := manifestCommitTailLength(manifest) == 0 && manifest.Version == manifest.SnapshotVersion && manifest.SnapshotKey != "" && manifest.SnapshotCatalogKey != ""
	dataHash := loaded.DataHash
	if !alreadyCompacted && dataHash == "" {
		dataHash, err = g.ContentHash()
		if err != nil {
			return Manifest{}, err
		}
	}
	finishIndexMaintenance := s.beginLocalIndexMaintenance(ctx, tenantID)
	defer finishIndexMaintenance()
	ctx, releaseMemory, err := s.admitMaintenance(ctx, maintenanceGraphBytes(g))
	if err != nil {
		return Manifest{}, err
	}
	defer releaseMemory()
	var snapshotCatalog ShardedSnapshotCatalog
	var snapshotKey string
	if !alreadyCompacted {
		// Snapshot objects are versioned and immutable, so their expensive build
		// can run concurrently with foreground commits.
		snapshot := g.SnapshotForStorage()
		snapshotKey = s.snapshotKey(tenantID, snapshot.Version)
		record := snapshotRecord{LayoutVersion: CurrentObjectLayoutVersion, TenantID: tenantID, Snapshot: snapshot, normalized: true}
		group, buildCtx := errgroup.WithContext(ctx)
		group.Go(func() error {
			catalog, buildErr := s.putShardedSnapshot(buildCtx, tenantID, snapshot)
			snapshotCatalog = catalog
			return buildErr
		})
		group.Go(func() error {
			return s.runFileWriteJobs(buildCtx, 1, func(workCtx context.Context, _ int) error {
				return s.putSnapshotRecordIfAbsentOrEquivalent(workCtx, snapshotKey, record)
			})
		})
		err = group.Wait()
		if err != nil {
			return Manifest{}, err
		}
		if err := s.settleDirectCommitsBeforeCompaction(ctx, tenantID, manifest.Version); err != nil {
			return Manifest{}, err
		}
	}

	unlock, err := s.lockTenantMaintenance(ctx, tenantID)
	if err != nil {
		return Manifest{}, err
	}
	defer unlock()
	boundCtx, err = s.acquireAndBindWriterFence(ctx, tenantID)
	if err != nil {
		return Manifest{}, err
	}
	ctx = boundCtx
	if err := s.EnsureTenantWritable(ctx, tenantID); err != nil {
		return Manifest{}, err
	}

	if alreadyCompacted {
		current, currentMeta, currentErr := s.getManifest(ctx, tenantID)
		if currentErr != nil {
			return Manifest{}, currentErr
		}
		if !cachedManifestMatches(loaded, current, currentMeta) {
			return Manifest{}, fmt.Errorf(
				"%w: manifest changed while compacting tenant %q",
				ErrConflict, tenantID,
			)
		}
		return current, nil
	}
	manifest, _, err = s.publishLocalCompaction(
		ctx, tenantID, loaded, snapshotKey, snapshotCatalog, dataHash,
	)
	return cloneManifest(manifest), err
}

// Version zero has no commit tail. A first no-op can register a tenant without
// publishing its head, so initialize it before creating any graph objects.
func (s *TenantStore) compactEmptyTenant(ctx context.Context, tenantID string, hasHead bool) (Manifest, error) {
	if !hasHead {
		if _, err := s.InitTenant(ctx, tenantID); err != nil {
			return Manifest{}, err
		}
	}
	// Read back the persisted fence and detect a concurrent first commit.
	current, meta, err := s.getManifest(ctx, tenantID)
	if err != nil {
		return Manifest{}, err
	}
	if !meta.Exists || current.Version != 0 {
		return Manifest{}, fmt.Errorf("%w: manifest changed while compacting tenant %q", ErrConflict, tenantID)
	}
	return current, nil
}
