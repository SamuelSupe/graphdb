package bootstrap

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/backupstore"
	"github.com/SamuelSupe/graphdb/v3/internal/config"
	"github.com/SamuelSupe/graphdb/v3/internal/coord"
	coordengine "github.com/SamuelSupe/graphdb/v3/internal/coord/engine"
	coordrpc "github.com/SamuelSupe/graphdb/v3/internal/coord/rpc"
	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"github.com/SamuelSupe/graphdb/v3/internal/query"
	"github.com/SamuelSupe/graphdb/v3/internal/storage"
	"github.com/SamuelSupe/graphdb/v3/internal/storage/parquetio"
)

type StorageRuntime struct {
	Store         *storage.TenantStore
	Ingest        *storage.IngestService
	IngestCloser  interface{ Close(context.Context) error }
	Coord         coord.Store
	ownerGuard    *storage.CoordOwnerGuard
	ownerStopOnly bool
}

func NewStorageRuntime(ctx context.Context, cfg config.Config) (*StorageRuntime, error) {
	return newStorageRuntime(ctx, cfg, true, false)
}

func NewOfflineStorageRuntime(ctx context.Context, cfg config.Config, mutate bool) (*StorageRuntime, error) {
	return newStorageRuntime(ctx, cfg, false, mutate)
}

func newStorageRuntime(ctx context.Context, cfg config.Config, serve, mutate bool) (*StorageRuntime, error) {
	mode := strings.ToLower(strings.TrimSpace(cfg.Mode))
	if mode == "" {
		mode = "all"
	}
	switch mode {
	case "all", "writer", "reader":
	default:
		return nil, fmt.Errorf("unsupported GRAPHDB_MODE %q (expected all, writer, or reader)", cfg.Mode)
	}
	if !serve && mutate && mode == "reader" {
		return nil, fmt.Errorf("mutating CLI commands are disabled when GRAPHDB_MODE=reader")
	}
	if err := cfg.ValidateObjectStore(); err != nil {
		return nil, err
	}
	if err := cfg.ValidateCoordination(); err != nil {
		return nil, err
	}
	if cfg.DefaultSchemaPreset != "" {
		if err := graph.ConfigureDefaultSchemaPreset(graph.SchemaPreset(cfg.DefaultSchemaPreset)); err != nil {
			return nil, err
		}
	}
	if cfg.AllowBangOverrideSet || cfg.AllowBangOverride {
		graph.ConfigureAllowBangOverride(cfg.AllowBangOverride)
	}
	if cfg.GraphReadCacheMaxBytes > 0 {
		graph.ConfigureReadOrderCacheMaxBytes(cfg.GraphReadCacheMaxBytes)
	}
	if err := query.ConfigureLimits(cfg.QueryLimits); err != nil {
		return nil, err
	}
	if cfg.ParquetCompression != "" || cfg.ParquetDictionary {
		if err := parquetio.ConfigureWriter(cfg.ParquetCompression, cfg.ParquetDictionary); err != nil {
			return nil, err
		}
	}
	if cfg.ParquetCompactCompression != "" || cfg.ParquetCompactLevel > 0 {
		if err := parquetio.ConfigureCompactWriter(cfg.ParquetCompactCompression, cfg.ParquetCompactLevel); err != nil {
			return nil, err
		}
	}
	if cfg.IngestWALMaxPayloadBytes > 0 {
		storage.ConfigureIngestWALMaxPayloadBytes(int(cfg.IngestWALMaxPayloadBytes))
	}
	storage.ConfigureTempDir(cfg.TempDir)
	storeKind := strings.ToLower(strings.TrimSpace(cfg.StoreKind))
	if storeKind == "" {
		storeKind = "s3"
	}
	var (
		objects storage.ObjectStore
		err     error
	)
	coordMode := strings.ToLower(strings.TrimSpace(cfg.CoordMode))
	if coordMode == "" {
		coordMode = "s3cas"
	}
	indexCacheDir := strings.TrimSpace(cfg.ReaderIndexCacheDir)
	blockCacheDir := strings.TrimSpace(cfg.BlockCacheDir)
	if storeKind == "s3" && (indexCacheDir != "" || blockCacheDir != "") {
		// Object keys only identify data within a backend. A reused cache
		// volume must not serve or evict files from another bucket.
		endpoint := strings.TrimRight(strings.TrimSpace(cfg.S3.Endpoint), "/")
		region := strings.TrimSpace(cfg.S3.Region)
		if region == "" {
			region = "us-east-1"
		}
		identity := strings.Join([]string{endpoint, region, strings.TrimSpace(cfg.S3.Bucket)}, "\x00")
		namespace := fmt.Sprintf("s3-%x", sha256.Sum256([]byte(identity)))
		if indexCacheDir != "" {
			indexCacheDir = filepath.Join(indexCacheDir, namespace)
		}
		if blockCacheDir != "" {
			blockCacheDir = filepath.Join(blockCacheDir, namespace, "blocks")
		}
	}
	if blockCacheDir == "" && indexCacheDir != "" {
		blockCacheDir = filepath.Join(indexCacheDir, "blocks")
	}
	var blockCache *storage.ImmutableBlockCache
	if cfg.BlockCacheMaxMemoryBytes > 0 || blockCacheDir != "" {
		blockCache, err = storage.NewImmutableBlockCache(storage.ImmutableBlockCacheConfig{
			Dir:          blockCacheDir,
			MaxMemBytes:  cfg.BlockCacheMaxMemoryBytes,
			MaxDiskBytes: cfg.BlockCacheMaxDiskBytes,
		})
		if err != nil {
			return nil, fmt.Errorf("init immutable block cache: %w", err)
		}
	}
	switch storeKind {
	case "s3":
		s3Cfg := cfg.S3
		if coordMode != "s3cas" && !s3Cfg.DisableConditionalWritesSet {
			s3Cfg.DisableConditionalWrites = true
		}
		if s3Cfg.BlockCache == nil {
			s3Cfg.BlockCache = blockCache
		}
		objects, err = storage.NewS3Store(ctx, s3Cfg)
		if err != nil {
			return nil, err
		}
	case "memory":
		objects = storage.NewMemoryStore()
		if blockCache != nil {
			objects = storage.NewImmutableCacheObjectStore(objects, blockCache)
		}
	default:
		return nil, fmt.Errorf("unsupported GRAPHDB_STORAGE %q", cfg.StoreKind)
	}

	var coordStore coord.Store
	var coordObjStore *storage.CoordinatedObjectStore
	var ownerGuard *storage.CoordOwnerGuard
	var ownerStopOnly bool
	isWriter := mode == "all" || mode == "writer"
	switch coordMode {
	case "s3cas":
		if storeKind == "s3" && isWriter && serve {
			ownerGuard, err = storage.ClaimCoordOwner(ctx, storage.CoordOwnerConfig{
				Blobs:          objects,
				Prefix:         cfg.Prefix,
				ClusterID:      storage.S3CASCoordClusterID,
				InstanceID:     readerID(cfg),
				Mode:           "s3cas",
				TTL:            cfg.CoordOwnerTTL,
				StartHeartbeat: true,
			})
			if err != nil {
				return nil, err
			}
			// Shared multi-writer marker: stopping one s3cas writer must never write
			// Retired: true and kill surviving s3cas writers' owner guards.
			ownerStopOnly = true
		}
	case "embedded":
		coordStorage := strings.ToLower(strings.TrimSpace(cfg.CoordStorage))
		if coordStorage == "" {
			coordStorage = coordengine.StorageLocal
		}
		coordDataDir := strings.TrimSpace(cfg.CoordDataDir)
		if coordStorage == coordengine.StorageLocal && coordDataDir == "" {
			coordDataDir = "./coord-data"
		}
		rawBlobs := objects
		claimOwner := isWriter || (!serve && mutate)
		var ownerClaimed atomic.Bool
		var ownerConflicted atomic.Bool
		var backupAdapter coordengine.BlobBackupStore
		// Guard S3 snapshot backups behind active ownership so a rejected or
		// conflicted embedded coordinator NEVER uploads stale snapshots on Close()
		// or continues writing split-brain snapshots after losing owner.json.
		if storeKind == "s3" && claimOwner {
			backupAdapter = storage.NewGuardedCoordBackupStore(
				storage.NewCoordBlobBackupAdapter(rawBlobs),
				func() bool { return ownerClaimed.Load() && !ownerConflicted.Load() },
			)
		}
		// Open local coordinator BEFORE ClaimCoordOwner so local flock prevents a
		// duplicate process from touching S3 owner.json on startup failure.
		coordStore, err = coordengine.Open(coordengine.Config{
			Storage:                coordStorage,
			DataDir:                coordDataDir,
			FsyncInterval:          cfg.CoordFsyncInterval,
			DisableFsyncInterval:   cfg.CoordFsyncIntervalSet && cfg.CoordFsyncInterval == 0,
			DisableS3AutoLifecycle: !claimOwner,
			BackupStore:            backupAdapter,
			BackupPrefix:           cfg.Prefix,
			SnapshotInterval:       cfg.CoordSnapshotInterval,
			SnapshotRetentionCount: cfg.CoordSnapshotRetention,
		})
		if err != nil {
			return nil, fmt.Errorf("open embedded coordinator: %w", err)
		}
		if claimOwner {
			clusterDir := ""
			if coordStorage == coordengine.StorageLocal {
				clusterDir = coordDataDir
			}
			clusterID, idErr := storage.LoadOrCreateCoordClusterID(clusterDir)
			if idErr != nil {
				_ = coordStore.Close()
				return nil, fmt.Errorf("load embedded coordinator cluster id: %w", idErr)
			}
			ownerGuard, err = storage.ClaimCoordOwner(ctx, storage.CoordOwnerConfig{
				Blobs:          rawBlobs,
				Prefix:         cfg.Prefix,
				ClusterID:      clusterID,
				InstanceID:     readerID(cfg),
				Mode:           "embedded",
				TTL:            cfg.CoordOwnerTTL,
				StartHeartbeat: serve,
				OnConflict: func(existing storage.CoordOwnerMarker) {
					ownerConflicted.Store(true)
					_, _ = fmt.Fprintf(os.Stderr, "embedded coordinator ERROR: S3 owner conflict with %s cluster=%q instance=%q (halting S3 backups and closing embedded coordinator)\n",
						existing.Mode, existing.ClusterID, existing.InstanceID)
					_ = coordStore.Close()
				},
			})
			if err != nil {
				_ = coordStore.Close()
				return nil, err
			}
			ownerClaimed.Store(true)
		}
		coordObjStore, err = storage.NewCoordinatedObjectStore(storage.CoordinatedStoreConfig{
			Blobs:              rawBlobs,
			Coord:              coordStore,
			Prefix:             cfg.Prefix,
			BlobThresholdBytes: cfg.CoordBlobThresholdBytes,
			ArchiveWorkers:     cfg.CoordArchiverWorkers,
			ArchiveMaxQueue:    cfg.CoordArchiverMaxQueue,
			ArchiveMaxAttempts: cfg.CoordArchiverMaxAttempts,
		})
		if err != nil {
			_ = coordStore.Close()
			if ownerGuard != nil {
				relCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				_ = ownerGuard.Release(relCtx)
				cancel()
			}
			return nil, err
		}
		objects = coordObjStore
	case "remote":
		rawBlobs := objects
		coordStore, err = coordrpc.NewClient(coordrpc.ClientConfig{
			Endpoints:     cfg.CoordEndpoints,
			AuthToken:     cfg.CoordAuthToken,
			TLSCAFile:     cfg.CoordTLSCAFile,
			TLSCertFile:   cfg.CoordTLSCertFile,
			TLSKeyFile:    cfg.CoordTLSKeyFile,
			TLSServerName: cfg.CoordTLSServerName,
		})
		if err != nil {
			return nil, fmt.Errorf("open remote coordinator client: %w", err)
		}
		if storeKind == "s3" && (isWriter || (!serve && mutate)) {
			remoteClusterID, idErr := remoteCoordClusterID(ctx, coordStore, cfg.Prefix, cfg.CoordEndpoints)
			if idErr != nil {
				_ = coordStore.Close()
				return nil, fmt.Errorf("probe remote coordinator cluster identity: %w", idErr)
			}
			if existing, active, chkErr := storage.ActiveCoordOwner(ctx, rawBlobs, cfg.Prefix); chkErr != nil {
				_ = coordStore.Close()
				return nil, fmt.Errorf("check S3 coordinator owner marker: %w", chkErr)
			} else if active {
				if existing.ClusterID != remoteClusterID {
					_ = coordStore.Close()
					return nil, fmt.Errorf("%w: prefix %q is actively owned by %s cluster %q (remote coordinator cluster=%q)",
						storage.ErrCoordOwnerConflict, cfg.Prefix, existing.Mode, existing.ClusterID, remoteClusterID)
				}
			} else {
				// Remote coordinator has no S3 owner marker (e.g. coord serve without --s3-bucket):
				// claim/heartbeat under remoteClusterID so s3cas/embedded/other clusters cannot split-brain.
				ownerGuard, err = storage.ClaimCoordOwner(ctx, storage.CoordOwnerConfig{
					Blobs:          rawBlobs,
					Prefix:         cfg.Prefix,
					ClusterID:      remoteClusterID,
					InstanceID:     readerID(cfg),
					Mode:           "remote",
					TTL:            cfg.CoordOwnerTTL,
					StartHeartbeat: serve,
					OnConflict: func(storage.CoordOwnerMarker) {
						_ = coordStore.Close()
					},
				})
				if err != nil {
					_ = coordStore.Close()
					return nil, err
				}
				ownerStopOnly = true
			}
		}
		coordObjStore, err = storage.NewCoordinatedObjectStore(storage.CoordinatedStoreConfig{
			Blobs:              rawBlobs,
			Coord:              coordStore,
			Prefix:             cfg.Prefix,
			BlobThresholdBytes: cfg.CoordBlobThresholdBytes,
			ArchiveWorkers:     cfg.CoordArchiverWorkers,
			ArchiveMaxQueue:    cfg.CoordArchiverMaxQueue,
			ArchiveMaxAttempts: cfg.CoordArchiverMaxAttempts,
		})
		if err != nil {
			_ = coordStore.Close()
			if ownerGuard != nil {
				ownerGuard.Stop()
			}
			return nil, err
		}
		objects = coordObjStore
	default:
		return nil, fmt.Errorf("unsupported GRAPHDB_COORD_MODE %q", cfg.CoordMode)
	}
	closeCoordOnErr := true
	defer func() {
		if closeCoordOnErr {
			cleanCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			if coordObjStore != nil {
				_ = coordObjStore.CloseArchive(cleanCtx)
			}
			if coordStore != nil {
				_ = coordStore.Close()
			}
			if ownerGuard != nil {
				if ownerStopOnly {
					ownerGuard.Stop()
				} else {
					_ = ownerGuard.Release(cleanCtx)
				}
			}
			cancel()
		}
	}()

	pressure := storage.NewWritePressure(cfg.BackpressureConfig())
	objects = storage.NewDelayedReadObjectStore(objects, cfg.FaultObjectReadDelay)
	objects = storage.NewReadProtectedObjectStore(objects, storage.ReadProtectionConfig{
		MaxConcurrent: cfg.ReadObjectMaxConcurrent,
		Singleflight:  cfg.ReadObjectSingleflight,
	})
	storage.ConfigureParquetDecodeMaxConcurrent(cfg.ParquetDecodeMaxConcurrent)
	objects = storage.NewMeteredObjectStore(objects, pressure, nil)
	if cfg.WriterObjectCache && (isWriter || (!serve && mutate)) {
		objects = storage.NewWriterObjectCache(objects, cfg.WriterObjectCacheConfig())
	}

	store := storage.NewTenantStoreWithOptions(objects, cfg.Prefix, storage.TenantStoreOptions{
		InstanceID:                    cfg.InstanceID,
		AdvertiseEndpoint:             cfg.AdvertiseURL,
		ReaderID:                      readerID(cfg),
		ReadOnly:                      !isWriter && !mutate,
		LeaseTTL:                      cfg.WriterLeaseTTL,
		GCGracePeriod:                 cfg.GCGracePeriod,
		MaxWriteCacheTenants:          cfg.WriteCacheMaxTenants,
		SnapshotLoadConcurrency:       cfg.SnapshotLoadConcurrency,
		SegmentLoadConcurrency:        cfg.CommitSegmentLoadConcurrency,
		MaxMaintenanceBytes:           cfg.MaintenanceMaxBytes,
		MaxMaintenanceConcurrent:      cfg.MaintenanceMaxConcurrent,
		MaxMaintenanceBuildConcurrent: cfg.MaintenanceBuildMaxConcurrent,
		MaxWriteCacheBytes:            cfg.WriteCacheMaxBytes,
		WriteIndexRangePages:          cfg.IndexRangePages,
		WriteIndexFlatLayout:          cfg.IndexFlatLayout,
		WriteIndexIncrementalPacking:  cfg.IndexIncrementalPacking,
		WriteIndexAdjacencyPages:      cfg.IndexAdjacencyPages,
		WriteEntityRecords:            cfg.IndexEntityRecords,
		UseEntityRecordsForRead:       cfg.IndexEntityRecords,
		EntityPagePackMaxBytes:        cfg.EntityPagePackMaxBytes,
		MaterializeCollectorStatus:    cfg.IngestCollectorStatusMaterialized,
		GovernanceMode:                cfg.GovernanceMode,
		StrictContentHash:             cfg.StrictContentHash,
		Backpressure:                  pressure,

		IndexObjectCache: storage.IndexObjectCacheConfig{
			MaxEntries:              cfg.ReaderIndexCacheEntries,
			MaxBytes:                cfg.ReaderIndexCacheMaxBytes,
			DiskDir:                 indexCacheDir,
			EntityPageCacheEntries:  cfg.ReaderEntityPageCacheEntries,
			EntityPageCacheMaxBytes: cfg.ReaderEntityPageCacheMaxBytes,
		},
	})
	if isWriter || (!serve && mutate) {
		if err := store.EnsureLocalWriterAllowed(ctx); err != nil {
			return nil, err
		}
		if serve {
			store.StartLeaseRenewal(context.Background())
		}
	}
	store.Backups, err = backupstore.New(ctx, cfg.Backup)
	if err != nil {
		taskCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = store.ShutdownTasks(taskCtx)
		cancel()
		return nil, err
	}
	closeCoordOnErr = false
	return &StorageRuntime{Store: store, Coord: coordStore, ownerGuard: ownerGuard, ownerStopOnly: ownerStopOnly}, nil
}

func remoteCoordClusterID(ctx context.Context, cs coord.Store, prefix string, endpoints []string) (string, error) {
	if insp, ok := cs.(coord.Inspector); ok {
		probeCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		st, err := insp.Stats(probeCtx)
		cancel()
		if err != nil {
			return "", err
		}
		if strings.TrimSpace(st.ClusterID) != "" {
			return strings.TrimSpace(st.ClusterID), nil
		}
	}
	norm := make([]string, 0, len(endpoints))
	for _, ep := range endpoints {
		if trimmed := strings.TrimRight(strings.TrimSpace(ep), "/"); trimmed != "" {
			norm = append(norm, trimmed)
		}
	}
	slices.Sort(norm)
	sum := sha256.Sum256([]byte(strings.TrimSpace(prefix) + "|" + strings.Join(norm, ",")))
	return "remote-" + hex.EncodeToString(sum[:8]), nil
}

func (r *StorageRuntime) Close() error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return r.Shutdown(ctx)
}

func (r *StorageRuntime) Shutdown(ctx context.Context) error {
	if r == nil {
		return nil
	}
	var ingestErr error
	// Drain and flush pending WAL segments BEFORE stopping background writer
	// lease renewal so final batch publications hold a valid writer fence.
	if r.IngestCloser != nil {
		ingestErr = r.IngestCloser.Close(ctx)
	} else if r.Ingest != nil {
		ingestErr = r.Ingest.Close(ctx)
	}
	if r.Store != nil {
		r.Store.StopBackground()
		taskErr := r.Store.ShutdownTasks(ctx)
		// Give each phase its own independent bounded budget: release fast coord
		// writer leases first so slow S3 archive/snapshot flushes cannot starve lease release.
		leaseCtx, leaseCancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		r.Store.ReleaseHeldWriterLeases(leaseCtx)
		leaseCancel()
		archCtx, archCancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		archiveErr := r.Store.CloseCoordArchive(archCtx)
		archCancel()
		var coordErr, ownerErr error
		if r.Coord != nil {
			coordErr = r.Coord.Close()
		}
		if r.ownerGuard != nil {
			if r.ownerStopOnly {
				r.ownerGuard.Stop()
			} else {
				ownerCtx, ownerCancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
				ownerErr = r.ownerGuard.Release(ownerCtx)
				ownerCancel()
			}
		}
		return errors.Join(ingestErr, taskErr, archiveErr, coordErr, ownerErr)
	}
	var coordErr, ownerErr error
	if r.Coord != nil {
		coordErr = r.Coord.Close()
	}
	if r.ownerGuard != nil {
		if r.ownerStopOnly {
			r.ownerGuard.Stop()
		} else {
			releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			ownerErr = r.ownerGuard.Release(releaseCtx)
			cancel()
		}
	}
	return errors.Join(ingestErr, coordErr, ownerErr)
}

func readerID(cfg config.Config) string {
	if cfg.InstanceID != "" {
		return cfg.InstanceID
	}
	hostname, err := os.Hostname()
	if err != nil || hostname == "" {
		return ""
	}
	return fmt.Sprintf("%s|%s|%s|%s", hostname, cfg.Mode, cfg.Addr, cfg.Prefix)
}
