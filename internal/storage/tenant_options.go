package storage

import (
	"context"
)

type TenantStoreOptions struct {
	InstanceID                 string
	ReaderID                   string
	MaxWriteCacheTenants       int
	SnapshotLoadConcurrency    int
	SegmentLoadConcurrency     int
	MaxMaintenanceBytes        int64
	MaxWriteCacheBytes         int64
	WriteIndexRangePages       bool
	WriteIndexAdjacencyPages   bool
	WriteEntityRecords         bool
	UseEntityRecordsForRead    bool
	EntityPagePackMaxBytes     int64
	MaterializeCollectorStatus bool
	Backpressure               *WritePressure

	IndexObjectCache IndexObjectCacheConfig
}

func NewTenantStoreWithOptions(objects ObjectStore, prefix string, options TenantStoreOptions) *TenantStore {
	store := NewTenantStore(objects, prefix)
	if options.InstanceID != "" {
		store.InstanceID = options.InstanceID
	}
	if options.ReaderID != "" {
		store.ReaderID = options.ReaderID
	}
	store.MaxMaintenanceBytes = options.MaxMaintenanceBytes
	store.MaxWriteCacheBytes = options.MaxWriteCacheBytes
	store.MaxWriteCacheTenants = options.MaxWriteCacheTenants
	store.SnapshotLoadConcurrency = options.SnapshotLoadConcurrency
	store.SegmentLoadConcurrency = options.SegmentLoadConcurrency
	store.WriteIndexRangePages = options.WriteIndexRangePages
	store.WriteIndexAdjacencyPages = options.WriteIndexAdjacencyPages
	store.WriteEntityRecords = options.WriteEntityRecords
	store.UseEntityRecordsForRead = options.UseEntityRecordsForRead
	store.EntityPagePackMaxBytes = options.EntityPagePackMaxBytes
	store.MaterializeCollectorStatus = options.MaterializeCollectorStatus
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
