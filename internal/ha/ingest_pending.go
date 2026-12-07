package ha

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"path"

	"gitlab.jiagouyun.com/guance/graphdb/internal/storage"
)

const ingestQueueCheckpointProtocol = 13

type pendingAcceptance struct {
	alias        string
	partitioned  bool
	indexedTxn   bool
	tenant       string
	generation   int64
	index        uint64
	requestBytes int64
	objectBytes  int64
	source       string
	collector    string
	batch        string
	idempotency  string
}

func (a *Application) pendingInfo(record acceptedRequest, objectBytes int64) (pendingAcceptance, error) {
	var requestBytes int64
	if !record.Partitioned {
		request, err := json.Marshal(record.Request)
		if err != nil {
			return pendingAcceptance{}, err
		}
		requestBytes = int64(len(request))
	}
	var alias string
	if !record.Partitioned && record.Request.IdempotencyKey != "" {
		alias = a.ingestAliasKey(record.Tenant, record.Generation, record.Request)
	}
	return pendingAcceptance{alias: alias, partitioned: record.Partitioned, indexedTxn: record.ReceiptRetention > 0, tenant: record.Tenant, generation: record.Generation,
		index: record.Index, requestBytes: requestBytes, objectBytes: objectBytes,
		source: record.Request.Source, collector: record.Request.CollectorID, batch: record.Request.BatchID, idempotency: record.Request.IdempotencyKey}, nil
}

type tenantPendingStats struct {
	count                int
	ordinaryCount        int
	ordinaryRequestBytes int64
}

func (a *Application) adjustPendingStats(p pendingAcceptance, delta int) {
	if a.pendingByTenant == nil {
		if delta < 0 {
			return
		}
		a.pendingByTenant = make(map[string]tenantPendingStats)
	}
	stats := a.pendingByTenant[p.tenant]
	stats.count += delta
	if !p.partitioned {
		stats.ordinaryCount += delta
		stats.ordinaryRequestBytes += int64(delta) * p.requestBytes
	}
	if stats.count <= 0 {
		delete(a.pendingByTenant, p.tenant)
		return
	}
	a.pendingByTenant[p.tenant] = stats
}

func (a *Application) resetPending() {
	a.pending = nil
	a.pendingByTenant = nil
	a.pendingPartitionedByTenant = nil
	a.pendingIngestAliases = nil
	a.pendingBytes = 0
	a.pendingIndex = pendingReceiptIndex{}
	a.resetTenantReceipts()
}

// The application lock protects this index. Keep only active queue metadata;
// payloads and completed idempotency records remain in the durable store.
func (a *Application) ensurePending(ctx context.Context) error {
	if a.pending != nil {
		return nil
	}
	var hint *storage.ReplicationIngestQueue
	if a.Files != nil {
		checkpoint, err := a.Files.ReplicationCheckpoint()
		if err != nil {
			return err
		}
		hint = checkpoint.IngestQueue
	}
	var keys []string
	var err error
	if hint != nil {
		keys, err = a.pendingCheckpointKeys(ctx, hint)
		if err != nil && !errors.Is(err, errPendingIndex) {
			return err
		}
	}
	indexed := hint != nil && err == nil
	if !indexed {
		objects, err := a.Store.Objects.List(ctx, a.ingestPrefix())
		if err != nil {
			return err
		}
		keys = make([]string, 0, len(objects))
		for _, object := range objects {
			keys = append(keys, object.Key)
		}
	}
	pending := make(map[string]pendingAcceptance)
	byTenant := make(map[string]tenantPendingStats)
	partitionedByTenant := make(map[string]map[string]struct{})
	aliases := make(map[string][]string)
	var size int64
	for _, key := range keys {
		record, bytes, err := loadAcceptanceWithSize(ctx, a.Store.Objects, key)
		if err != nil {
			return err
		}
		if record.State != "accepted" {
			if indexed {
				return fmt.Errorf("pending checkpoint references a terminal receipt %q", key)
			}
			continue
		}
		if !indexed && a.Files != nil {
			name := path.Base(key)
			if !validPendingName(name) || key != a.ingestPrefix()+name {
				return fmt.Errorf("invalid pending receipt key %q", key)
			}
		}
		info, err := a.pendingInfo(record, bytes)
		if err != nil {
			return err
		}
		pending[key] = info
		stats := byTenant[info.tenant]
		stats.count++
		if !info.partitioned {
			stats.ordinaryCount++
			stats.ordinaryRequestBytes += info.requestBytes
		} else {
			set := partitionedByTenant[info.tenant]
			if set == nil {
				set = make(map[string]struct{})
				partitionedByTenant[info.tenant] = set
			}
			set[key] = struct{}{}
		}
		byTenant[info.tenant] = stats
		if info.alias != "" {
			aliases[info.alias] = append(aliases[info.alias], key)
		}
		size += info.objectBytes
	}
	if indexed && len(pending) != hint.Count {
		return fmt.Errorf("pending queue differs from replication checkpoint")
	}
	a.pendingIndex = pendingReceiptIndex{}
	if indexed && hint.Spilled {
		a.pendingIndex.group(pending)
		clear(a.pendingIndex.dirty)
	}
	a.pendingIndex.current = indexed
	a.pending, a.pendingByTenant, a.pendingPartitionedByTenant, a.pendingBytes, a.pendingIngestAliases = pending, byTenant, partitionedByTenant, size, aliases
	a.observePending()
	return nil
}

func (a *Application) pendingIngestAlias(ctx context.Context, tenant string, generation int64, request storage.IngestRequest) (ingestAlias, bool, error) {
	var key string
	var index uint64
	for _, candidate := range a.pendingIngestAliases[a.ingestAliasKey(tenant, generation, request)] {
		if current := a.pending[candidate].index; current != 0 && (key == "" || current < index) {
			key, index = candidate, current
		}
	}
	if key == "" {
		return ingestAlias{}, false, nil
	}
	record, err := loadAcceptance(ctx, a.Store.Objects, key)
	return ingestAlias{Key: key, Digest: ingestAliasDigest(record.Request), Index: index, Epoch: record.AcceptedEpoch}, err == nil, err
}

// Return with the read lock held, including after rebuilding the durable queue.
func (a *Application) lockPending(ctx context.Context) error {
	for {
		a.mu.RLock()
		if a.pending != nil {
			return nil
		}
		a.mu.RUnlock()
		a.mu.Lock()
		err := a.ensurePending(ctx)
		a.mu.Unlock()
		if err != nil {
			return err
		}
	}
}

func (a *Application) pendingSnapshot(ctx context.Context) (map[string]pendingAcceptance, error) {
	if err := a.lockPending(ctx); err != nil {
		return nil, err
	}
	defer a.mu.RUnlock()
	return maps.Clone(a.pending), nil
}

func (a *Application) hasOrdinaryPending(ctx context.Context, tenant string) (bool, error) {
	if err := a.lockPending(ctx); err != nil {
		return false, err
	}
	defer a.mu.RUnlock()
	if a.pendingByTenant != nil {
		return a.pendingByTenant[tenant].ordinaryCount > 0, nil
	}
	for _, record := range a.pending {
		if !record.partitioned && record.tenant == tenant {
			return true, nil
		}
	}
	return false, nil
}

func (a *Application) hasReadyFlushBatch(maxRequests int, maxBytes int64) bool {
	a.mu.RLock()
	defer a.mu.RUnlock()
	if a.pending == nil {
		return true
	}
	reqLimit := max(maxRequests, 1)
	byteLimit := max(maxBytes, 1)
	if a.pendingByTenant != nil {
		for _, stats := range a.pendingByTenant {
			if stats.ordinaryCount >= reqLimit || stats.ordinaryRequestBytes >= byteLimit {
				return true
			}
		}
		return false
	}
	return len(a.pending) > 0
}

func (a *Application) pendingFlushGroups(ctx context.Context, tenant string) (map[string][]pendingFlushRequest, error) {
	if err := a.lockPending(ctx); err != nil {
		return nil, err
	}
	defer a.mu.RUnlock()
	var groups map[string][]pendingFlushRequest
	for key, record := range a.pending {
		if record.partitioned || (tenant != "" && record.tenant != tenant) {
			continue
		}
		if groups == nil {
			groups = make(map[string][]pendingFlushRequest)
		}
		groups[record.tenant] = append(groups[record.tenant], pendingFlushRequest{key, record})
	}
	return groups, nil
}

// During apply the application lock already excludes queue mutations. A cold
// replica rebuilds the same set from its durable accepted records before GC.
func (a *Application) pendingReceiptsLocked(ctx context.Context, tenant string) (*storage.PendingIngestReceipts, error) {
	if err := a.ensurePending(ctx); err != nil || len(a.pending) == 0 {
		return nil, err
	}
	generation, err := a.Store.ReplicationTenantGeneration(ctx, tenant)
	if err != nil {
		return nil, err
	}
	var receipts storage.PendingIngestReceipts
	for _, p := range a.pending {
		// Older acceptances with no generation are unfenced on Raft replay.
		if p.tenant == tenant && (p.generation == generation || p.generation == 0) {
			receipts.Protect(tenant, storage.IngestRequest{Source: p.source, CollectorID: p.collector, BatchID: p.batch, IdempotencyKey: p.idempotency})
		}
	}
	return &receipts, nil
}

// Preparation runs outside the apply lock. Snapshot once at the start of its
// receipt sweep; publication independently checks any later acceptances.
func (a *Application) snapshotPendingReceipts(ctx context.Context, tenant string) (*storage.PendingIngestReceipts, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.pendingReceiptsLocked(ctx, tenant)
}
