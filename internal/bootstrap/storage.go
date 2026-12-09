package bootstrap

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/backupstore"
	"github.com/SamuelSupe/graphdb/v3/internal/config"
	"github.com/SamuelSupe/graphdb/v3/internal/coord"
	coordengine "github.com/SamuelSupe/graphdb/v3/internal/coord/engine"
	coordrpc "github.com/SamuelSupe/graphdb/v3/internal/coord/rpc"
	"github.com/SamuelSupe/graphdb/v3/internal/storage"
)

type StorageRuntime struct {
	Store      *storage.TenantStore
	Ingest     *storage.IngestService
	Coord      coord.Store
	ownerGuard *storage.CoordOwnerGuard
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
	switch storeKind {
	case "s3":
		s3Cfg := cfg.S3
		if coordMode != "s3cas" {
			s3Cfg.DisableConditionalWrites = true
		}
		objects, err = storage.NewS3Store(ctx, s3Cfg)
		if err != nil {
			return nil, err
		}
	case "memory":
		objects = storage.NewMemoryStore()
	default:
		return nil, fmt.Errorf("unsupported GRAPHDB_STORAGE %q", cfg.StoreKind)
	}

	var coordStore coord.Store
	var coordObjStore *storage.CoordinatedObjectStore
	var ownerGuard *storage.CoordOwnerGuard
	isWriter := mode == "all" || mode == "writer"
	switch coordMode {
	case "s3cas":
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
		var backupAdapter coordengine.BlobBackupStore
		// Never attach S3 snapshot backup to read-only embedded opens that do not hold S3 ownership.
		if storeKind == "s3" && claimOwner {
			backupAdapter = storage.NewCoordBlobBackupAdapter(rawBlobs)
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
				StartHeartbeat: serve,
			})
			if err != nil {
				_ = coordStore.Close()
				return nil, err
			}
		}
		coordObjStore, err = storage.NewCoordinatedObjectStore(storage.CoordinatedStoreConfig{
			Blobs:  rawBlobs,
			Coord:  coordStore,
			Prefix: cfg.Prefix,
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
		coordObjStore, err = storage.NewCoordinatedObjectStore(storage.CoordinatedStoreConfig{
			Blobs:  objects,
			Coord:  coordStore,
			Prefix: cfg.Prefix,
		})
		if err != nil {
			_ = coordStore.Close()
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
				_ = ownerGuard.Release(cleanCtx)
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
		ReaderID:                      readerID(cfg),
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
		Backpressure:                  pressure,

		IndexObjectCache: storage.IndexObjectCacheConfig{
			MaxEntries:              cfg.ReaderIndexCacheEntries,
			MaxBytes:                cfg.ReaderIndexCacheMaxBytes,
			DiskDir:                 cfg.ReaderIndexCacheDir,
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
	return &StorageRuntime{Store: store, Coord: coordStore, ownerGuard: ownerGuard}, nil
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
	if r.Ingest != nil {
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
			ownerCtx, ownerCancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			ownerErr = r.ownerGuard.Release(ownerCtx)
			ownerCancel()
		}
		return errors.Join(ingestErr, taskErr, archiveErr, coordErr, ownerErr)
	}
	var coordErr, ownerErr error
	if r.Coord != nil {
		coordErr = r.Coord.Close()
	}
	if r.ownerGuard != nil {
		releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		ownerErr = r.ownerGuard.Release(releaseCtx)
		cancel()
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
