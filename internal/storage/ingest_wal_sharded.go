package storage

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/storage/identity"
)

// Shared by sibling streams. Recovery and already durable work cannot be
// rejected. Account for them even above the limit and block new admissions.
type ingestQueueBudget struct {
	limit int64
	used  atomic.Int64
}

func (s *IngestService) reserveQueueLocked(n int64) bool {
	if n > s.config.QueueMemoryBytes-s.pendingBytes {
		return false
	}
	if b := s.config.queueBudget; b != nil {
		for {
			used := b.used.Load()
			if n > b.limit-used {
				return false
			}
			if b.used.CompareAndSwap(used, used+n) {
				break
			}
		}
	}
	s.pendingBytes += n
	return true
}

func (s *IngestService) adjustQueueLocked(delta int64) {
	s.pendingBytes += delta
	if b := s.config.queueBudget; b != nil {
		b.used.Add(delta)
	}
}

func (s *IngestService) queueWritableLocked() bool {
	b := s.config.queueBudget
	return s.pendingBytes < s.config.QueueMemoryBytes && (b == nil || b.used.Load() < b.limit)
}

// ShardedIngestService partitions Object WAL streams deterministically across N
// independent IngestService shards (hashed by tenantID). Each shard maintains
// its own WAL lease, S3 segment sequence, flush queue, and pruning cursor so
// slow tenants or large batches on one shard never head-of-line block other
// tenants while preserving strict per-tenant LSN ordering.
type ShardedIngestService struct {
	ownerID  string
	observer IngestObserver
	shards   []*IngestService
}

// OpenShardedIngestService opens cfg.WALShards (minimum 1) independent WAL
// shards sharing store, installing a unified per-tenant ingest barrier and
// skipping escaped sibling shard stream IDs during orphan WAL recovery.
func OpenShardedIngestService(store IngestStore, cfg IngestServiceConfig) (*ShardedIngestService, error) {
	n := cfg.WALShards
	if n <= 0 {
		n = 1
	}
	if n == 1 {
		svc, err := OpenIngestService(store, cfg)
		if err != nil {
			return nil, err
		}
		return &ShardedIngestService{ownerID: svc.WriterID(), observer: cfg.Observer, shards: []*IngestService{svc}}, nil
	}
	baseOwner := cfg.OwnerID
	if baseOwner == "" {
		if ts, ok := store.(*TenantStore); ok && ts.InstanceID != "" {
			baseOwner = ts.InstanceID
		} else {
			baseOwner = fmt.Sprintf("writer-%d", time.Now().UnixNano())
		}
	}
	// Preserve any caller-provided SkipStreamIDs and store BOTH raw and escaped
	// ObjectSegment stream IDs so sibling shards with special characters (e.g. '/')
	// can never steal each other's active WAL streams.
	skipStreams := make(map[string]struct{}, len(cfg.SkipStreamIDs)+n*2)
	for existing := range cfg.SkipStreamIDs {
		skipStreams[existing] = struct{}{}
		skipStreams[identity.ObjectSegment(existing)] = struct{}{}
	}
	streamIDs := make([]string, n)
	for i := 0; i < n; i++ {
		sid := fmt.Sprintf("%s-s%d", baseOwner, i)
		streamIDs[i] = sid
		skipStreams[sid] = struct{}{}
		skipStreams[identity.ObjectSegment(sid)] = struct{}{}
	}

	cfg.queueBudget = &ingestQueueBudget{limit: cfg.QueueMemoryBytes}
	shards := make([]*IngestService, 0, n)
	for i := 0; i < n; i++ {
		shardCfg := cfg
		shardCfg.WALShards = 1
		shardCfg.OwnerID = streamIDs[i]
		shardCfg.WAL.OwnerID = streamIDs[i]
		shardCfg.WAL.Dir = ""
		shardCfg.SkipStreamIDs = skipStreams
		shardCfg.SkipInstallBarrier = true
		if shardCfg.QueueMemoryBytes > 0 {
			split := min(cfg.QueueMemoryBytes, max(int64(4<<20), cfg.QueueMemoryBytes/int64(n)))
			if shardCfg.WAL.MaxBytes > 0 {
				reserve := shardCfg.WAL.ControlReserveBytes
				if reserve == 0 {
					reserve = defaultIngestWALControlReserve(shardCfg.WAL)
				}
				if capBytes := shardCfg.WAL.MaxBytes - reserve - 1; capBytes > 0 && split > capBytes {
					split = capBytes
				}
			}
			shardCfg.QueueMemoryBytes = split
		}
		svc, err := OpenIngestService(store, shardCfg)
		if err != nil {
			closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			for _, opened := range shards {
				_ = opened.Close(closeCtx)
			}
			cancel()
			return nil, fmt.Errorf("open ingest WAL shard %d/%d: %w", i, n, err)
		}
		shards = append(shards, svc)
	}
	sharded := &ShardedIngestService{
		ownerID:  baseOwner,
		observer: cfg.Observer,
		shards:   shards,
	}
	// Shard zero scans all streams, but status queries and retries use
	// the service selected by the tenant hash.
	shards[0].orphanStatusShard = sharded.shardFor
	if store != nil {
		store.SetIngestBarrier(func(ctx context.Context, tenantID string) error {
			return sharded.FlushTenant(ctx, tenantID)
		})
		if receipts, ok := store.(interface {
			setIngestReceiptGCGuard(func(string, IngestRequest) bool)
		}); ok {
			receipts.setIngestReceiptGCGuard(func(tenantID string, req IngestRequest) bool {
				return sharded.shardFor(tenantID).ingestReceiptInUse(tenantID, req)
			})
		}
	}
	return sharded, nil
}

func ingestWALShardIndex(tenantID string, shardCount int) int {
	if shardCount <= 1 {
		return 0
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(tenantID))
	return int(h.Sum32() % uint32(shardCount))
}

func (s *ShardedIngestService) shardFor(tenantID string) *IngestService {
	return s.shards[ingestWALShardIndex(tenantID, len(s.shards))]
}

func (s *ShardedIngestService) ShardCount() int  { return len(s.shards) }
func (s *ShardedIngestService) WriterID() string { return s.ownerID }
func (s *ShardedIngestService) Shards() []*IngestService {
	return append([]*IngestService(nil), s.shards...)
}

func (s *ShardedIngestService) Accept(ctx context.Context, tenantID string, req IngestRequest) (IngestAcceptance, error) {
	return s.shardFor(tenantID).Accept(ctx, tenantID, req)
}

func (s *ShardedIngestService) WaitCommitted(ctx context.Context, acceptance IngestAcceptance) (IngestResult, error) {
	for _, sh := range s.shards {
		if sh.WriterID() == acceptance.WriterID {
			return sh.WaitCommitted(ctx, acceptance)
		}
	}
	if acceptance.pending != nil && acceptance.pending.envelope.TenantID != "" {
		return s.shardFor(acceptance.pending.envelope.TenantID).WaitCommitted(ctx, acceptance)
	}
	return IngestResult{}, fmt.Errorf("%w: unknown ingest shard writer %q", ErrInvalidArgument, acceptance.WriterID)
}

func (s *ShardedIngestService) Status(ctx context.Context, tenantID, source, collectorID, batchID string) (IngestBatchStatus, error) {
	primary := s.shardFor(tenantID)
	st, err := primary.Status(ctx, tenantID, source, collectorID, batchID)
	if errors.Is(err, ErrNotFound) && len(s.shards) > 0 && primary != s.shards[0] {
		// Orphan recovery runs on shards[0]; fall back so failed orphan attempt records remain visible.
		if fallback, fErr := s.shards[0].Status(ctx, tenantID, source, collectorID, batchID); fErr == nil {
			return fallback, nil
		}
	}
	return st, err
}

func (s *ShardedIngestService) FlushTenant(ctx context.Context, tenantID string) error {
	return s.shardFor(tenantID).FlushTenant(ctx, tenantID)
}

func (s *ShardedIngestService) CommitTailRecoveryReason(tenantID string) (BackpressureReason, bool) {
	return s.shardFor(tenantID).CommitTailRecoveryReason(tenantID)
}

func (s *ShardedIngestService) WakeTenantAfterRecovery(ctx context.Context, tenantID string) error {
	return s.shardFor(tenantID).WakeTenantAfterRecovery(ctx, tenantID)
}

func (s *ShardedIngestService) Readiness() IngestServiceReadiness {
	agg := IngestServiceReadiness{
		WriterID:  s.ownerID,
		Ready:     true,
		Writable:  true,
		Recovered: true,
	}
	for _, sh := range s.shards {
		r := sh.Readiness()
		agg.Ready = agg.Ready && r.Ready
		agg.Writable = agg.Writable && r.Writable
		agg.Recovered = agg.Recovered && r.Recovered
		agg.Pending += r.Pending
		agg.PendingBytes += r.PendingBytes
		if !r.Oldest.IsZero() && (agg.Oldest.IsZero() || r.Oldest.Before(agg.Oldest)) {
			agg.Oldest = r.Oldest
		}
		if agg.LastError == "" && r.LastError != "" {
			agg.LastError = r.LastError
		}
	}
	return agg
}

func (s *ShardedIngestService) ObserveMetrics() {
	if len(s.shards) == 1 {
		s.shards[0].ObserveMetrics()
		return
	}
	if s.observer == nil {
		return
	}
	agg := s.Readiness()
	var oldest time.Duration
	if !agg.Oldest.IsZero() {
		oldest = time.Since(agg.Oldest)
	}
	s.observer.RecordIngestQueue(agg.Pending, agg.PendingBytes, oldest)
}

func (s *ShardedIngestService) RecoverOrphanWriterWALs(ctx context.Context) (int, error) {
	if len(s.shards) == 0 {
		return 0, nil
	}
	return s.shards[0].RecoverOrphanWriterWALs(ctx)
}

func (s *ShardedIngestService) StartOrphanWALWatcher(ctx context.Context, fallbackInterval time.Duration) func() {
	if len(s.shards) == 0 {
		return func() {}
	}
	return s.shards[0].StartOrphanWALWatcher(ctx, fallbackInterval)
}

func (s *ShardedIngestService) Close(ctx context.Context) error {
	var (
		mu   sync.Mutex
		errs []error
		wg   sync.WaitGroup
	)
	for _, sh := range s.shards {
		wg.Add(1)
		go func(svc *IngestService) {
			defer wg.Done()
			if err := svc.Close(ctx); err != nil {
				mu.Lock()
				errs = append(errs, err)
				mu.Unlock()
			}
		}(sh)
	}
	wg.Wait()
	return errors.Join(errs...)
}
