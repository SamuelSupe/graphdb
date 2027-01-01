package storage

import (
	"context"
	"hash/maphash"
	"time"
)

type TenantStoreOptions struct {
	InstanceID              string
	AdvertiseEndpoint       string
	ReaderID                string
	ReadOnly                bool
	LeaseTTL                time.Duration
	WriterLeaseIdleTTL      time.Duration
	GCGracePeriod           time.Duration
	MaxWriteCacheTenants    int
	SnapshotLoadConcurrency int
	SegmentLoadConcurrency  int
	MaxMaintenanceBytes     int64
	// MaxMaintenanceConcurrent sets shared task/maintenance execution capacity
	// at construction. Values <= 0 use the default; resident-data limits are separate.
	MaxMaintenanceConcurrent int
	// MaxMaintenanceBuildConcurrent bounds index/snapshot builds independently
	// of task execution and the shared memory budget. Set only at construction.
	MaxMaintenanceBuildConcurrent int
	MaxWriteCacheBytes            int64
	WriteIndexFlatLayout          bool
	WriteIndexIncrementalPacking  bool
	WriteIndexRangePages          bool
	WriteIndexAdjacencyPages      bool
	WriteEntityRecords            bool
	UseEntityRecordsForRead       bool
	EntityPagePackMaxBytes        int64
	MaterializeCollectorStatus    bool
	GovernanceMode                string
	StrictContentHash             bool
	Backpressure                  *WritePressure

	IndexObjectCache IndexObjectCacheConfig
}

func NewTenantStoreWithOptions(objects ObjectStore, prefix string, options TenantStoreOptions) *TenantStore {
	store := NewTenantStore(objects, prefix)
	if options.InstanceID != "" {
		store.InstanceID = options.InstanceID
	}
	if options.AdvertiseEndpoint != "" {
		store.AdvertiseEndpoint = options.AdvertiseEndpoint
	}
	if options.ReaderID != "" {
		store.ReaderID = options.ReaderID
	}
	store.ReadOnly = options.ReadOnly
	if store.ReadOnly && store.s3IndexOptimizations {
		caps := ResolveStoreCapabilities(objects)
		if caps.ConditionalWrites && caps.ConditionalGet {
			store.manifestVersions = &manifestVersionHints{seed: maphash.MakeSeed()}
		}
	}
	if options.LeaseTTL > 0 {
		store.LeaseTTL = options.LeaseTTL
	}
	if options.WriterLeaseIdleTTL > 0 {
		store.WriterLeaseIdleTTL = options.WriterLeaseIdleTTL
	}
	if options.GCGracePeriod > 0 {
		store.GCGracePeriod = options.GCGracePeriod
	}
	store.MaxMaintenanceBytes = options.MaxMaintenanceBytes
	if options.MaxMaintenanceConcurrent > 0 {
		store.taskExecutionSlots = make(chan struct{}, options.MaxMaintenanceConcurrent)
	}
	if options.MaxMaintenanceBuildConcurrent > 0 {
		store.maintenance.builds = make(chan struct{}, options.MaxMaintenanceBuildConcurrent)
	}
	store.MaxWriteCacheBytes = options.MaxWriteCacheBytes
	store.MaxWriteCacheTenants = options.MaxWriteCacheTenants
	store.SnapshotLoadConcurrency = options.SnapshotLoadConcurrency
	store.SegmentLoadConcurrency = options.SegmentLoadConcurrency
	store.WriteIndexRangePages = options.WriteIndexRangePages
	store.WriteIndexFlatLayout = options.WriteIndexFlatLayout
	store.WriteIndexIncrementalPacking = options.WriteIndexIncrementalPacking
	store.WriteIndexAdjacencyPages = options.WriteIndexAdjacencyPages
	store.WriteEntityRecords = options.WriteEntityRecords
	store.UseEntityRecordsForRead = options.UseEntityRecordsForRead
	store.EntityPagePackMaxBytes = options.EntityPagePackMaxBytes
	store.MaterializeCollectorStatus = options.MaterializeCollectorStatus
	if options.GovernanceMode != "" {
		store.GovernanceMode = options.GovernanceMode
		if options.GovernanceMode == GovernanceModeMinimal {
			store.MaterializeCollectorStatus = false
		}
	}
	store.StrictContentHash = options.StrictContentHash
	store.Backpressure = options.Backpressure

	store.ConfigureIndexObjectCache(options.IndexObjectCache)
	return store
}

func (s *TenantStore) SetObservers(
	backpressure BackpressureObserver,
	cache ReaderCacheObserver,
) {
	s.backpressureObserver = backpressure
	s.cacheObserver = cache
}

func (s *TenantStore) SetIngestBarrier(barrier func(context.Context, string) error) {
	s.ingestBarrier = barrier
}
