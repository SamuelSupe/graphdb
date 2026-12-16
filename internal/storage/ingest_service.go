package storage

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"go.opentelemetry.io/otel/trace"

	"github.com/SamuelSupe/graphdb/v3/internal/storage/ingest"
	"go.opentelemetry.io/otel/attribute"
)

var (
	ErrIngestQueueFull        = errors.New("ingest WAL memory queue limit reached")
	ErrIngestIdentityConflict = ingest.ErrIngestIdentityConflict
)

const (
	IngestStateAccepted  = "accepted"
	IngestStatePrepared  = "prepared"
	IngestStatePublished = "published"
	IngestStateCommitted = "committed"
	IngestStateRetrying  = "retrying"
	IngestStateFailed    = "failed"
)

type IngestServiceConfig struct {
	OwnerID            string
	WAL                IngestWALConfig
	WALShards          int
	SkipStreamIDs      map[string]struct{}
	SkipInstallBarrier bool
	QueueMemoryBytes   int64
	queueBudget        *ingestQueueBudget
	AdaptiveFlush      bool
	FlushInterval      time.Duration
	FlushMaxRequests   int
	FlushMaxBytes      int64
	FlushWorkers       int
	FlushTimeout       time.Duration
	RetryInterval      time.Duration
	Observer           IngestObserver
	Logger             IngestLogger
	OnGraphPublished   func(string)
}

func DefaultIngestServiceConfig(walDir string) IngestServiceConfig {
	return IngestServiceConfig{
		WAL:              DefaultIngestWALConfig(walDir),
		QueueMemoryBytes: 256 * 1024 * 1024,
		FlushInterval:    10 * time.Second,
		FlushMaxRequests: 256,
		FlushMaxBytes:    8 * 1024 * 1024,
		FlushWorkers:     1,
		FlushTimeout:     90 * time.Second,
		RetryInterval:    time.Second,
	}
}

func (c IngestServiceConfig) validate() error {
	if err := c.WAL.validate(); err != nil {
		return err
	}
	if c.OwnerID != "" {
		if err := ingest.ValidateStatusPathIdentifier("ingest WAL owner ID", c.OwnerID); err != nil {
			return err
		}
	}
	if c.QueueMemoryBytes <= 0 || c.FlushInterval <= 0 || c.FlushMaxRequests <= 0 ||
		c.FlushMaxBytes <= 0 || c.FlushWorkers <= 0 || c.FlushTimeout <= 0 || c.RetryInterval <= 0 {
		return fmt.Errorf("ingest WAL queue and flush limits must be positive")
	}
	reserve := c.WAL.ControlReserveBytes
	if reserve == 0 {
		reserve = defaultIngestWALControlReserve(c.WAL)
	}
	if reserve < ingestTerminalFrameBytes || c.WAL.SegmentBytes < ingestTerminalFrameBytes {
		return fmt.Errorf("ingest WAL segment and control reserve must hold a terminal frame")
	}
	if c.QueueMemoryBytes >= c.WAL.MaxBytes-reserve {
		return fmt.Errorf("ingest memory queue must be smaller than WAL payload capacity")
	}
	return nil
}

func (c IngestServiceConfig) Validate() error {
	return c.validate()
}

type IngestAcceptance struct {
	WriterID       string    `json:"writer_id,omitempty"`
	BatchID        string    `json:"batch_id"`
	Source         string    `json:"source"`
	CollectorID    string    `json:"collector_id"`
	State          string    `json:"state"`
	Durability     string    `json:"durability"`
	AcceptedAt     time.Time `json:"accepted_at"`
	EstimatedFlush time.Time `json:"estimated_flush_at"`
	acceptedLSN    uint64
	recordID       string
	completion     <-chan struct{}
	pending        *ingestPending
}

type IngestBatchStatus struct {
	WriterID         string        `json:"writer_id,omitempty"`
	TenantID         string        `json:"tenant_id"`
	Source           string        `json:"source"`
	CollectorID      string        `json:"collector_id"`
	BatchID          string        `json:"batch_id"`
	State            string        `json:"state"`
	Durability       string        `json:"durability"`
	AcceptedLSN      uint64        `json:"accepted_lsn,omitempty"`
	AcceptedAt       time.Time     `json:"accepted_at,omitempty"`
	EstimatedFlush   time.Time     `json:"estimated_flush_at,omitempty"`
	FinishedAt       time.Time     `json:"finished_at,omitempty"`
	ReceiptExpiresAt *time.Time    `json:"receipt_expires_at,omitempty"`
	Result           *IngestResult `json:"result,omitempty"`
	LastError        string        `json:"last_error,omitempty"`
	RecoveryPending  bool          `json:"recovery_pending,omitempty"`
}

type IngestServiceReadiness struct {
	WriterID     string    `json:"writer_id,omitempty"`
	Ready        bool      `json:"ready"`
	Writable     bool      `json:"writable"`
	Recovered    bool      `json:"recovered"`
	Pending      int       `json:"pending"`
	PendingBytes int64     `json:"pending_bytes"`
	Oldest       time.Time `json:"oldest_pending_at,omitempty"`
	LastError    string    `json:"last_error,omitempty"`
}

type IngestStore interface {
	SetIngestBarrier(func(context.Context, string) error)
	GetIngestBatch(context.Context, string, string, string, string) (IngestBatchRecord, error)
	IngestDurableBatchWithHooks(context.Context, string, []IngestBatchEntry, IngestBatchHooks) ([]IngestResult, error)
}

type ingestFailureStore interface {
	PersistIngestFailure(context.Context, string, IngestRequest, IngestResult, time.Time, time.Time) error
}

type ingestFailureResolver interface {
	ResolveIngestFailure(context.Context, string, IngestBatchEntry, IngestResult, time.Time) (IngestResult, error)
}

type ingestAttemptFailureStore interface {
	GetIngestAttemptFailure(context.Context, string, string, string, string, string) (IngestBatchRecord, error)
	PersistIngestAttemptFailure(context.Context, string, string, IngestRequest, IngestResult, time.Time, time.Time) error
}

type ingestAttemptFailureResolver interface {
	ResolveIngestAttemptFailure(context.Context, string, string, IngestRequest, IngestResult, time.Time, time.Time) error
}

type ingestGenerationStore interface {
	CaptureIngestWALGeneration(context.Context, string) (int64, error)
}

type ingestAdmissionStore interface {
	beginIngestAcceptance(context.Context, string) (func(), error)
}

// A generation lookup may require two sequential object reads, including
// the purge tombstone. Keep a ceiling even for callers without a deadline.
const ingestWALGenerationCaptureTimeout = 5 * time.Second

type walIngestEnvelope struct {
	RecordID           string                 `json:"record_id"`
	WriterID           string                 `json:"writer_id,omitempty"`
	TenantID           string                 `json:"tenant_id"`
	Request            IngestRequest          `json:"request"`
	Digest             string                 `json:"digest"`
	AcceptedAt         time.Time              `json:"accepted_at"`
	AcceptedLSN        uint64                 `json:"accepted_lsn,omitempty"`
	AcceptedGeneration int64                  `json:"accepted_generation,omitempty"`
	State              string                 `json:"state"`
	Result             *IngestResult          `json:"result,omitempty"`
	Prepared           *IngestPreparedRequest `json:"prepared,omitempty"`
	Trace              walTraceContext        `json:"trace,omitempty"`
	Error              string                 `json:"error,omitempty"`
	FinishedAt         time.Time              `json:"finished_at,omitempty"`
}

type walPreparedBatchEnvelope struct {
	Items []walPreparedEnvelope `json:"items"`
}

type walPreparedEnvelope struct {
	RecordID string                 `json:"record_id"`
	Prepared *IngestPreparedRequest `json:"prepared"`
}

type walPendingStateEnvelope struct {
	RecordID   string    `json:"record_id"`
	State      string    `json:"state"`
	Error      string    `json:"error,omitempty"`
	FinishedAt time.Time `json:"finished_at,omitempty"`
}

type ingestPending struct {
	envelope             walIngestEnvelope
	acceptedLSN          uint64
	acceptedSequence     uint64
	estimated            time.Time
	bytes                int64
	state                string
	result               IngestResult
	err                  error
	finishedAt           time.Time
	done                 chan struct{}
	completedOnce        sync.Once
	suppressFailureCache bool // defer to the durable attempt ordering
	statusRequested      bool // protected by IngestService.mu
	finalizing           bool // terminal append in progress, protected by IngestService.mu

	lastFlushSpan  trace.SpanContext
	lastFlushPhase string
	retryAttempts  int
	flushRequested bool // scheduler-owned
	skipSequence   bool // scheduler-owned no-op sequence advancement after late canceled WAL accept
}

type ingestAcceptFlight struct {
	tenantID  string
	digest    string
	done      chan struct{}
	err       error
	retainLSN uint64
}

type IngestService struct {
	openedAt          time.Time
	orphanScanMu      sync.Mutex
	orphanScan        *orphanScanResult
	orphanPeers       *orphanPeerInventory
	orphanStatusShard func(string) *IngestService
	store             IngestStore
	wal               *IngestWAL
	config            IngestServiceConfig

	mu                sync.RWMutex
	loadByTenant      map[string]walTenantLoad
	active            map[string]*ingestPending
	activeByStatus    map[string]*ingestPending
	accepting         map[string]*ingestAcceptFlight
	acceptingStatus   map[string]*ingestAcceptFlight
	pendingBytes      int64
	highestLSN        uint64
	completedBytes    int64
	closed            bool
	schedulerStopped  bool
	lastError         string
	oldestPending     time.Time
	failedStatuses    []ingestFailedStatus
	failedStatusBytes int64
	walFull           bool
	walFailed         bool
	fatalErr          error

	enqueueCh   chan *ingestPending
	forceCh     chan ingestForceRequest
	completeCh  chan ingestWorkerCompletion
	shutdownCh  chan struct{}
	schedulerOK chan struct{}
	readyCh     chan ingestTenantFlush
	runCtx      context.Context
	cancel      context.CancelFunc
	workers     sync.WaitGroup
	acceptors   sync.WaitGroup
	closeOnce   sync.Once
	closeErr    error
}

func OpenIngestService(store IngestStore, config IngestServiceConfig) (*IngestService, error) {
	recoveryStarted := time.Now()
	if store == nil {
		return nil, fmt.Errorf("tenant store is required")
	}
	if provider, ok := store.(ingestObjectStoreProvider); ok {
		if config.WAL.Objects == nil {
			config.WAL.Objects = provider.ObjectStoreBackend()
		}
		if config.WAL.Prefix == "" {
			config.WAL.Prefix = provider.ObjectStorePrefix()
		}
	}
	if config.WAL.OwnerID == "" && config.OwnerID != "" {
		config.WAL.OwnerID = config.OwnerID
	}

	if config.WAL.ControlReserveBytes == 0 {
		config.WAL.ControlReserveBytes = defaultIngestWALControlReserve(config.WAL)
	}
	if err := config.validate(); err != nil {
		return nil, err
	}
	_, recoverySpan := startStorageSpan(
		context.Background(),
		"graphdb.storage.ingest.recovery",
	)
	config.WAL.Observer = config.Observer
	config.WAL.Logger = config.Logger
	recovery := ingestRecovery{live: make(ingestWALLiveRecords)}
	wal, err := openIngestWAL(config.WAL, recovery.apply, recovery.live)
	if err != nil {
		recordIngestRecovery(config, "error", 0, 0, 0, recoveryStarted, err)
		endStorageSpan(recoverySpan, err)
		return nil, err
	}
	runCtx, cancel := context.WithCancel(context.Background())
	service := &IngestService{
		openedAt:        time.Now(),
		store:           store,
		wal:             wal,
		config:          config,
		active:          map[string]*ingestPending{},
		activeByStatus:  map[string]*ingestPending{},
		accepting:       map[string]*ingestAcceptFlight{},
		acceptingStatus: map[string]*ingestAcceptFlight{},

		enqueueCh:   make(chan *ingestPending, config.WAL.AppendQueue),
		forceCh:     make(chan ingestForceRequest),
		completeCh:  make(chan ingestWorkerCompletion, config.FlushWorkers*2),
		shutdownCh:  make(chan struct{}),
		schedulerOK: make(chan struct{}),
		readyCh:     make(chan ingestTenantFlush, config.FlushWorkers*2),
		runCtx:      runCtx,
		cancel:      cancel,
	}
	recovered, err := recovery.finish(service)
	if err != nil {
		recordIngestRecovery(config, "error", recovery.records, 0, 0, recoveryStarted, err)
		endStorageSpan(recoverySpan, err)
		cancel()
		_ = wal.Close()
		return nil, err
	}
	prepared := 0
	_, durableAttempts := store.(ingestAttemptFailureStore)
	for _, pending := range recovered {
		// A newer orphan attempt may have finished before this writer
		// crashed, leaving only the older request in the local WAL.
		pending.suppressFailureCache = durableAttempts
		if pending.envelope.Prepared != nil {
			prepared++
		}
	}
	go service.schedule(recovered...)
	for range config.FlushWorkers {
		service.workers.Add(1)
		go service.runWorker()
	}
	recordIngestRecovery(config, "ok", recovery.records, len(recovered), prepared, recoveryStarted, nil)
	recoverySpan.SetAttributes(
		attribute.Int("graphdb.ingest.recovery.records", recovery.records),
		attribute.Int("graphdb.ingest.recovery.pending", len(recovered)),
		attribute.Int("graphdb.ingest.recovery.prepared", prepared),
	)
	endStorageSpan(recoverySpan, nil)
	if !config.SkipInstallBarrier {
		store.SetIngestBarrier(service.FlushTenant)
		if receipts, ok := store.(interface {
			setIngestReceiptGCGuard(func(string, IngestRequest) bool)
		}); ok {
			receipts.setIngestReceiptGCGuard(service.ingestReceiptInUse)
		}
	}
	return service, nil
}

func (s *IngestService) FlushTenant(ctx context.Context, tenantID string) (err error) {
	ctx, span := startStorageSpan(ctx, "graphdb.storage.ingest.flush_tenant",
		tenantTraceAttr(tenantID),
		attribute.Int("graphdb.ingest.barrier.flush_workers", s.config.FlushWorkers),
		attribute.Int64("graphdb.ingest.barrier.flush_timeout_ms", s.config.FlushTimeout.Milliseconds()),
		attribute.Int64("graphdb.ingest.barrier.retry_interval_ms", s.config.RetryInterval.Milliseconds()),
	)
	if deadline, ok := ctx.Deadline(); ok {
		span.SetAttributes(attribute.Int64("graphdb.ingest.barrier.deadline_remaining_ms", max(0, time.Until(deadline).Milliseconds())))
	}
	var pending []*ingestPending
	var waiting *ingestPending
	var waitSpan trace.Span
	phase := "lock_queue"
	defer func() {
		if span.IsRecording() || (waitSpan != nil && waitSpan.IsRecording()) {
			attrs, links := s.ingestBarrierProgress(pending, waiting)
			span.SetAttributes(attrs...)
			for _, link := range links {
				span.AddLink(link)
			}
			if waitSpan != nil {
				waitSpan.SetAttributes(attrs...)
				for _, link := range links {
					waitSpan.AddLink(link)
				}
			}
		}
		span.SetAttributes(
			attribute.String("graphdb.ingest.barrier.phase", phase),
			attribute.Bool("graphdb.ingest.barrier.timed_out", errors.Is(err, context.DeadlineExceeded)),
			attribute.Bool("graphdb.ingest.barrier.canceled", errors.Is(err, context.Canceled)),
		)
		endStorageSpan(waitSpan, err)
		endStorageSpan(span, err)
	}()

	var activeRequests int
	var snapshotSpan trace.Span
	var throughLSN uint64
	var pendingBytes int64
	for {
		_, lockSpan := startStorageSpan(ctx, "graphdb.storage.ingest.flush_tenant.lock_queue", tenantTraceAttr(tenantID))
		s.mu.Lock()
		endStorageSpan(lockSpan, nil)
		if s.closed {
			s.mu.Unlock()
			return ErrIngestWALClosed
		}
		var accepting []<-chan struct{}
		for _, flight := range s.accepting {
			if flight != nil && flight.tenantID == tenantID {
				accepting = append(accepting, flight.done)
			}
		}
		if len(accepting) > 0 {
			s.mu.Unlock()
			for _, done := range accepting {
				select {
				case <-done:
				case <-ctx.Done():
					return ctx.Err()
				case <-s.runCtx.Done():
					return ErrIngestWALClosed
				}
			}
			continue
		}
		s.mu.Unlock()
		// Wait for any late WAL adoption callbacks whose Accept context timed out
		// so durably written records are enqueued into s.active before snapshotting.
		if err := s.wal.WaitLateCallbacks(ctx); err != nil {
			return err
		}
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			return ErrIngestWALClosed
		}
		stillAccepting := false
		for _, flight := range s.accepting {
			if flight != nil && flight.tenantID == tenantID {
				stillAccepting = true
				break
			}
		}
		if stillAccepting {
			s.mu.Unlock()
			continue
		}
		phase = "snapshot_pending"
		_, snapshotSpan = startStorageSpan(ctx, "graphdb.storage.ingest.flush_tenant.snapshot_pending", tenantTraceAttr(tenantID))
		activeRequests = len(s.active)
		pending = pending[:0]
		throughLSN = 0
		for _, item := range s.active {
			if item.envelope.TenantID != tenantID {
				continue
			}
			pending = append(pending, item)
			pendingBytes += item.bytes
			throughLSN = max(throughLSN, item.acceptedLSN)
		}
		s.mu.Unlock()
		break
	}
	attrs := []attribute.KeyValue{
		attribute.Int("graphdb.ingest.barrier.active_requests_total", activeRequests),
		attribute.Int("graphdb.ingest.barrier.pending_at_start", len(pending)),
		attribute.Int64("graphdb.ingest.barrier.pending_bytes_at_start", pendingBytes),
		attribute.Int64("graphdb.ingest.barrier.through_lsn", int64(throughLSN)),
	}
	span.SetAttributes(attrs...)
	snapshotSpan.SetAttributes(attrs...)
	endStorageSpan(snapshotSpan, nil)
	if len(pending) == 0 {
		phase = "empty"
		return nil
	}
	phase = "force_flush"
	_, forceSpan := startStorageSpan(ctx, "graphdb.storage.ingest.flush_tenant.force_flush",
		tenantTraceAttr(tenantID),
		attribute.Int64("graphdb.ingest.barrier.through_lsn", int64(throughLSN)),
		attribute.Int("graphdb.ingest.barrier.force_queue_length", len(s.forceCh)),
		attribute.Int("graphdb.ingest.barrier.force_queue_capacity", cap(s.forceCh)),
	)
	select {
	case s.forceCh <- ingestForceRequest{tenantID: tenantID, throughLSN: throughLSN}:
	case <-ctx.Done():
		err = ctx.Err()
	case <-s.runCtx.Done():
		err = ErrIngestWALClosed
	}
	endStorageSpan(forceSpan, err)
	if err != nil {
		return err
	}
	phase = "wait_pending"
	_, waitSpan = startStorageSpan(ctx, "graphdb.storage.ingest.flush_tenant.wait_pending", tenantTraceAttr(tenantID))
	waitSpan.SetAttributes(attrs...)
	for _, item := range pending {
		waiting = item
		select {
		case <-item.done:
		case <-ctx.Done():
			return ctx.Err()
		case <-s.runCtx.Done():
			return ErrIngestWALClosed
		}
	}
	waiting = nil
	phase = "completed"
	return nil
}

func (s *IngestService) Close(ctx context.Context) error {
	started := time.Now()
	s.mu.Lock()
	pending := len(s.active)
	s.mu.Unlock()
	if s.config.Logger != nil {
		s.config.Logger.Info("ingest_wal_shutdown_started", map[string]any{
			"pending": pending,
		})
	}
	s.closeOnce.Do(func() {
		s.mu.Lock()
		s.closed = true
		s.mu.Unlock()
		accepted := make(chan struct{})
		go func() {
			s.acceptors.Wait()
			close(accepted)
		}()
		select {
		case <-accepted:
		case <-ctx.Done():
			s.closeErr = ctx.Err()
			s.cancel()
		}
		if err := s.wal.WaitLateCallbacks(ctx); err != nil && s.closeErr == nil {
			s.closeErr = err
			s.cancel()
		}
		s.mu.Lock()
		s.schedulerStopped = true
		s.mu.Unlock()
		close(s.shutdownCh)
		select {
		case <-s.schedulerOK:
		case <-ctx.Done():
			s.closeErr = ctx.Err()
			s.cancel()
			<-s.schedulerOK
		}
		s.workers.Wait()
		s.cancel()
		if s.closeErr == nil {
			if err := s.prune(context.Background()); err != nil {
				s.closeErr = err
			}
		}
		if err := s.wal.Close(); err != nil {
			s.closeErr = errors.Join(s.closeErr, err)
		}
	})
	if s.config.Logger != nil {
		fields := map[string]any{
			"pending_at_start": pending,
			"duration_ms":      float64(time.Since(started).Microseconds()) / 1000,
		}
		if s.closeErr != nil {
			fields["error"] = s.closeErr.Error()
			s.config.Logger.Error("ingest_wal_shutdown_completed", fields)
		} else {
			s.config.Logger.Info("ingest_wal_shutdown_completed", fields)
		}
	}
	return s.closeErr
}

func (s *IngestService) recordError(err error) {
	if err == nil {
		return
	}
	fatal := errors.Is(err, ErrIngestWALFailed) || errors.Is(err, ErrIngestRepairRequired)
	s.mu.Lock()
	s.lastError = err.Error()
	if fatal {
		s.walFailed = true
		s.fatalErr = err
	}
	s.mu.Unlock()
	if fatal {
		s.cancel()
	}
}

func (s *IngestService) observeQueueLocked() {
	if s.config.Observer == nil {
		return
	}
	oldest := time.Duration(0)
	if !s.oldestPending.IsZero() {
		oldest = time.Since(s.oldestPending)
	}
	s.config.Observer.RecordIngestQueue(len(s.active), s.pendingBytes, oldest)
}

func recordIngestRecovery(
	config IngestServiceConfig,
	status string,
	records int,
	pending int,
	prepared int,
	started time.Time,
	recoveryErr error,
) {
	duration := time.Since(started)
	if config.Observer != nil {
		config.Observer.RecordIngestRecovery(status, records, pending, prepared, duration)
	}
	if config.Logger == nil {
		return
	}
	fields := map[string]any{
		"status":      status,
		"records":     records,
		"pending":     pending,
		"prepared":    prepared,
		"duration_ms": float64(duration.Microseconds()) / 1000,
	}
	if recoveryErr != nil {
		fields["error"] = recoveryErr.Error()
		config.Logger.Error("ingest_wal_recovery", fields)
		return
	}
	config.Logger.Info("ingest_wal_recovery", fields)
}

func (s *IngestService) scheduleCheckpoint() {
	s.mu.Lock()
	walFull := s.walFull
	s.mu.Unlock()
	if walFull {
		// Capacity pressure needs prompt reclamation and a consistent writable
		// state on return. Only routine history folding leaves the flush worker.
		_ = s.prune(context.Background())
		return
	}
	s.wal.requestCheckpoint(s.checkpointCompleted)
}

func (s *IngestService) checkpointCompleted(err error) {
	if err != nil {
		s.recordError(err)
	}
	if err == nil {
		s.mu.Lock()
		s.walFull = false
		s.mu.Unlock()
	}
}

// CommitTailRecoveryReason reports whether a tenant has active WAL work that
// cannot publish until the currently published commit tail is compacted.
func (s *IngestService) CommitTailRecoveryReason(tenantID string) (BackpressureReason, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, pending := range s.active {
		if pending.envelope.TenantID != tenantID || pending.state != IngestStateRetrying {
			continue
		}
		if reason, ok := findBackpressureReason(pending.err, backpressureReasonCommitTailTooLong); ok {
			return reason, true
		}
	}
	return BackpressureReason{}, false
}

// WakeTenantAfterRecovery bypasses retry backoff, without waiting for WAL
// completion. The scheduler remembers wakeups received during an active flush.
func (s *IngestService) WakeTenantAfterRecovery(ctx context.Context, tenantID string) error {
	select {
	case s.forceCh <- ingestForceRequest{tenantID: tenantID, recovered: true}:
		return nil
	case <-s.schedulerOK:
		return ErrIngestWALClosed
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *IngestService) commitTailBlocked(tenant string) bool {
	_, blocked := s.CommitTailRecoveryReason(tenant)
	return blocked
}

func maxDeadline(a, b time.Time) time.Time {
	if a.Before(b) {
		return b
	}
	return a
}
