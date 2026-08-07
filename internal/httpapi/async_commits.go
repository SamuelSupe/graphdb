package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
	"gitlab.jiagouyun.com/guance/graphdb/internal/storage"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

const (
	defaultAsyncCommitMaxDelay     = 5 * time.Second
	defaultAsyncCommitMaxRequests  = 100
	defaultAsyncCommitMaxMutations = 1000
	defaultAsyncCommitMaxBytes     = 64 << 20
	defaultAsyncCommitRetryDelay   = time.Second
	defaultAsyncCommitFlushTimeout = 2 * time.Minute
	asyncCommitOperation           = "async_commit"
	asyncCommitFlushOperation      = "async_commit_flush"
	asyncCommitFlushSpanName       = "graphdb.async_commit.flush"
	asyncCommitMaxTraceLinks       = 128

	asyncCommitFlushTriggerMaxRequests   = "max_requests"
	asyncCommitFlushTriggerMaxMutations  = "max_mutations"
	asyncCommitFlushTriggerMaxBytes      = "max_bytes"
	asyncCommitFlushTriggerMaxDelay      = "max_delay"
	asyncCommitFlushTriggerRetry         = "retry"
	asyncCommitFlushTriggerShutdown      = "shutdown"
	asyncCommitFlushTriggerSyncCommit    = "sync_commit_merge"
	asyncCommitFlushResultError          = "error"
	asyncCommitFlushResultAdmissionError = "admission_error"
	asyncCommitFlushResultDropped        = "dropped"
	asyncCommitFlushResultPublishedError = "published_with_error"
	asyncCommitFlushResultOK             = "ok"
	asyncCommitFlushResultSkipped        = "skipped"
	asyncCommitFlushResultReplay         = "idempotent_replay"

	asyncCommitLifecycleCheckIntake = "intake"
	asyncCommitLifecycleCheckCached = "cached"
	asyncCommitLifecycleCheckFlush  = "flush"
)

var (
	errAsyncCommitBufferClosed   = errors.New("async commit buffer is closed")
	errAsyncCommitBufferCapacity = errors.New("async commit total buffer byte limit exceeded")
)

type AsyncCommitConfig struct {
	Noop                      bool
	LifecycleCheck            string
	MaxDelay                  time.Duration
	MaxRequests               int
	MaxMutations              int
	MaxBytes                  int64
	TotalMaxBytes             int64
	MaxRetries                int
	RetryDelay                time.Duration
	FlushTimeout              time.Duration
	MergeOnCommit             bool
	DisableRelationValidation bool
}

type AsyncCommitRequest struct {
	Mutations graph.Mutations `json:"mutations"`
}

type AsyncCommitResult struct {
	Accepted          bool       `json:"accepted"`
	Noop              bool       `json:"noop,omitempty"`
	BufferedRequests  int        `json:"buffered_requests"`
	BufferedMutations int        `json:"buffered_mutations"`
	BufferedBytes     int64      `json:"buffered_bytes"`
	FlushTriggered    bool       `json:"flush_triggered"`
	FlushDeadline     *time.Time `json:"flush_deadline,omitempty"`
}

type asyncCommitBatch struct {
	Mutations      graph.Mutations
	Requests       int
	MutationsCount int
	Bytes          int64
	OldestAt       time.Time
	FlushAttempt   int
	FlushTrigger   string
	MaxRetries     int
	DropOnFailure  bool
	TraceLinks     []trace.Link
}

type asyncTenantBuffer struct {
	pending        asyncCommitBatch
	inFlight       asyncCommitBatch
	flushing       bool
	retryNotBefore time.Time
	timer          *time.Timer
}

type asyncCommitBuffer struct {
	mu         sync.Mutex
	config     AsyncCommitConfig
	persist    func(context.Context, string, asyncCommitBatch) error
	drop       func(context.Context, string, asyncCommitBatch, error)
	evict      func(context.Context, string, asyncCommitBatch)
	tenants    map[string]*asyncTenantBuffer
	totalBytes int64
	closed     bool
	ctx        context.Context
	cancel     context.CancelFunc
	wg         sync.WaitGroup
}

type asyncCommitEviction struct {
	tenantID string
	batch    asyncCommitBatch
}

func normalizeAsyncCommitConfig(config AsyncCommitConfig) AsyncCommitConfig {
	config.LifecycleCheck = normalizeAsyncCommitLifecycleCheck(config.LifecycleCheck)
	if config.MaxDelay <= 0 {
		config.MaxDelay = defaultAsyncCommitMaxDelay
	}
	if config.MaxRequests <= 0 {
		config.MaxRequests = defaultAsyncCommitMaxRequests
	}
	if config.MaxMutations <= 0 {
		config.MaxMutations = defaultAsyncCommitMaxMutations
	}
	if config.MaxBytes <= 0 {
		config.MaxBytes = defaultAsyncCommitMaxBytes
	}
	if config.TotalMaxBytes < 0 {
		config.TotalMaxBytes = 0
	}
	if config.MaxRetries < 0 {
		config.MaxRetries = 0
	}
	if config.RetryDelay <= 0 {
		config.RetryDelay = defaultAsyncCommitRetryDelay
	}
	if config.FlushTimeout <= 0 {
		config.FlushTimeout = defaultAsyncCommitFlushTimeout
	}
	return config
}

func normalizeAsyncCommitLifecycleCheck(mode string) string {
	switch mode {
	case asyncCommitLifecycleCheckIntake, asyncCommitLifecycleCheckCached, asyncCommitLifecycleCheckFlush:
		return mode
	default:
		return asyncCommitLifecycleCheckCached
	}
}

func newAsyncCommitBuffer(config AsyncCommitConfig, persist func(context.Context, string, asyncCommitBatch) error) *asyncCommitBuffer {
	ctx, cancel := context.WithCancel(context.Background())
	return &asyncCommitBuffer{
		config:  normalizeAsyncCommitConfig(config),
		persist: persist,
		tenants: map[string]*asyncTenantBuffer{},
		ctx:     ctx,
		cancel:  cancel,
	}
}

func (s *Server) asyncCommitRuntime() *asyncCommitBuffer {
	s.asyncCommitsOnce.Do(func() {
		s.asyncCommits = newAsyncCommitBuffer(s.AsyncCommitConfig, s.persistAsyncCommitBatch)
		s.asyncCommits.drop = s.recordDroppedAsyncCommitBatch
		s.asyncCommits.evict = s.recordEvictedAsyncCommitBatch
	})
	return s.asyncCommits
}

func (s *Server) asyncCommitNoopRequest(r *http.Request) bool {
	return s.AsyncCommitConfig.Noop &&
		s.asyncCommitRequest(r)
}

func (s *Server) noopWriteRequest(r *http.Request) bool {
	return s.commitNoopRequest(r) ||
		s.asyncCommitNoopRequest(r) ||
		s.ingestNoopRequest(r)
}

func (s *Server) asyncCommitRequest(r *http.Request) bool {
	return r.Method == http.MethodPost && r.URL.Path == "/v1/async_commits"
}

func (s *Server) asyncCommitLifecycleCheckMode() string {
	return normalizeAsyncCommitLifecycleCheck(s.AsyncCommitConfig.LifecycleCheck)
}

func (s *Server) asyncCommit(w http.ResponseWriter, r *http.Request) {
	if s.asyncCommitNoopRequest(r) {
		setAPITraceAttributes(r.Context(),
			attribute.Bool("graphdb.async_commit.noop", true),
			attribute.String("graphdb.async_commit.result", "noop"),
		)
		writeJSON(w, http.StatusAccepted, AsyncCommitResult{Accepted: true, Noop: true})
		return
	}
	setAPITraceAttributes(r.Context(),
		attribute.String("graphdb.async_commit.lifecycle_check.mode", s.asyncCommitLifecycleCheckMode()),
	)
	if !s.writeAllowed() {
		writeError(w, http.StatusMethodNotAllowed, "async commits are disabled in reader mode")
		return
	}
	tenantID, ok := tenantFromRequest(w, r)
	if !ok {
		return
	}
	writeMetrics := s.startWriteRequestMetrics(tenantID, asyncCommitOperation)
	defer writeMetrics.finish()

	var request AsyncCommitRequest
	if !decodeJSONBody(w, r, &request, maxWriteRequestBytes) {
		return
	}
	mutations := mutationCount(request.Mutations)
	writeMetrics.setPayload(mutations, mutations)
	setAPITraceAttributes(r.Context(), mutationAttributes(request.Mutations)...)

	_, encodeSpan := startAPIPhase(r.Context(), "measure_payload")
	encoded, err := json.Marshal(request)
	if encodeSpan != nil {
		encodeSpan.SetAttributes(attribute.Int("graphdb.async_commit.payload_bytes", len(encoded)))
	}
	endHTTPSpan(encodeSpan, err)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	runtime := s.asyncCommitRuntime()
	if s.Store == nil {
		err := errors.New("tenant store is not configured")
		s.auditError(r.Context(), "async_commit_rejected", tenantID, err, map[string]any{
			"validation": "relation_references",
		})
		writeError(w, http.StatusServiceUnavailable, err.Error())
		return
	}

	validationEnabled := !runtime.config.DisableRelationValidation
	validationRequired := graph.MutationsNeedRelationValidation(request.Mutations)
	setAPITraceAttributes(r.Context(),
		attribute.Bool("graphdb.async_commit.relation_validation.enabled", validationEnabled),
		attribute.Bool("graphdb.async_commit.relation_validation.required", validationRequired),
	)
	switch {
	case !validationEnabled:
		setAPITraceAttributes(r.Context(),
			attribute.Bool("graphdb.async_commit.relation_validation.skipped", true),
			attribute.String("graphdb.async_commit.relation_validation.skip_reason", "disabled"),
		)
	case !validationRequired:
		setAPITraceAttributes(r.Context(),
			attribute.Bool("graphdb.async_commit.relation_validation.skipped", true),
			attribute.String("graphdb.async_commit.relation_validation.skip_reason", "no_relation_mutations"),
		)
	default:
		validationCtx, validationSpan := startAPIPhase(r.Context(), "validate_relation_references",
			attribute.String("graphdb.tenant", tenantID),
		)
		validationMutations := runtime.mutationsForValidation(tenantID)
		appendRelationValidationMutations(&validationMutations, request.Mutations)
		if validationSpan != nil {
			validationSpan.SetAttributes(
				attribute.Int("graphdb.async_commit.relation_validation.edges", len(validationMutations.UpsertEdges)),
				attribute.Int("graphdb.async_commit.relation_validation.upsert_relation_types", len(validationMutations.UpsertRelationTypes)),
				attribute.Int("graphdb.async_commit.relation_validation.delete_relation_types", len(validationMutations.DeleteRelationTypes)),
			)
		}
		err = s.Store.ValidateMutationRelationReferences(validationCtx, tenantID, validationMutations)
		endHTTPSpan(validationSpan, err)
		if err != nil {
			s.auditError(r.Context(), "async_commit_rejected", tenantID, err, map[string]any{
				"validation": "relation_references",
			})
			writeErrorErr(w, http.StatusBadRequest, err)
			return
		}
		setAPITraceAttributes(r.Context(), attribute.Bool("graphdb.async_commit.relation_validation.skipped", false))
	}

	_, enqueueSpan := startAPIPhase(r.Context(), "enqueue", attribute.String("graphdb.tenant", tenantID))
	// Keep the intake request span as the async flush link target. The enqueue
	// phase is diagnostic detail, not the durable hand-off boundary.
	result, err := runtime.EnqueueContext(r.Context(), tenantID, request.Mutations, mutations, int64(len(encoded)))
	if enqueueSpan != nil {
		enqueueSpan.SetAttributes(
			attribute.Int("graphdb.async_commit.buffered_requests", result.BufferedRequests),
			attribute.Int("graphdb.async_commit.buffered_mutations", result.BufferedMutations),
			attribute.Int64("graphdb.async_commit.buffered_bytes", result.BufferedBytes),
			attribute.Bool("graphdb.async_commit.flush_triggered", result.FlushTriggered),
		)
	}
	endHTTPSpan(enqueueSpan, err)
	if err != nil {
		s.auditError(r.Context(), "async_commit_rejected", tenantID, err, map[string]any{})
		writeError(w, http.StatusServiceUnavailable, err.Error())
		return
	}
	writeMetrics.succeed()
	writeJSON(w, http.StatusAccepted, result)
}

func (b *asyncCommitBuffer) Enqueue(tenantID string, mutations graph.Mutations, mutationTotal int, payloadBytes int64) (AsyncCommitResult, error) {
	return b.EnqueueContext(context.Background(), tenantID, mutations, mutationTotal, payloadBytes)
}

func (b *asyncCommitBuffer) EnqueueContext(ctx context.Context, tenantID string, mutations graph.Mutations, mutationTotal int, payloadBytes int64) (AsyncCommitResult, error) {
	now := time.Now().UTC()
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return AsyncCommitResult{}, errAsyncCommitBufferClosed
	}
	evictions, err := b.makeRoomForIncomingLocked(payloadBytes)
	if err != nil {
		b.mu.Unlock()
		return AsyncCommitResult{}, err
	}
	tenant := b.tenants[tenantID]
	if tenant == nil {
		tenant = &asyncTenantBuffer{}
		b.tenants[tenantID] = tenant
	}
	if tenant.pending.Requests == 0 {
		tenant.pending.OldestAt = now
	}
	appendMutations(&tenant.pending.Mutations, mutations)
	tenant.pending.Requests++
	tenant.pending.MutationsCount += mutationTotal
	tenant.pending.Bytes += payloadBytes
	b.totalBytes += payloadBytes
	if spanContext := trace.SpanContextFromContext(ctx); spanContext.IsValid() &&
		len(tenant.pending.TraceLinks) < asyncCommitMaxTraceLinks {
		tenant.pending.TraceLinks = append(tenant.pending.TraceLinks, trace.Link{SpanContext: spanContext})
	}

	triggered := b.maybeStartFlushLocked(tenantID, tenant, now)
	if !triggered && !tenant.flushing {
		b.scheduleTenantLocked(tenantID, tenant, b.nextFlushAtLocked(tenant, now))
	}
	result := AsyncCommitResult{
		Accepted:          true,
		BufferedRequests:  tenant.pending.Requests + tenant.inFlight.Requests,
		BufferedMutations: tenant.pending.MutationsCount + tenant.inFlight.MutationsCount,
		BufferedBytes:     tenant.pending.Bytes + tenant.inFlight.Bytes,
		FlushTriggered:    triggered,
	}
	if tenant.pending.Requests > 0 && !tenant.flushing {
		deadline := b.nextFlushAtLocked(tenant, now)
		result.FlushDeadline = &deadline
	}
	b.mu.Unlock()
	b.recordAsyncCommitEvictions(ctx, evictions)
	return result, nil
}

func (b *asyncCommitBuffer) makeRoomForIncomingLocked(incomingBytes int64) ([]asyncCommitEviction, error) {
	limit := b.config.TotalMaxBytes
	if incomingBytes < 0 {
		incomingBytes = 0
	}
	if limit <= 0 || !asyncCommitBufferLimitExceeded(limit, b.totalBytes, incomingBytes) {
		return nil, nil
	}
	var evictableBytes int64
	for _, tenant := range b.tenants {
		evictableBytes += tenant.pending.Bytes
	}
	nonEvictableBytes := max(b.totalBytes-evictableBytes, 0)
	if asyncCommitBufferLimitExceeded(limit, nonEvictableBytes, incomingBytes) {
		return nil, fmt.Errorf("%w: limit=%d buffered=%d incoming=%d", errAsyncCommitBufferCapacity, limit, b.totalBytes, incomingBytes)
	}
	evictions := make([]asyncCommitEviction, 0)
	for asyncCommitBufferLimitExceeded(limit, b.totalBytes, incomingBytes) {
		tenantID, tenant := b.oldestPendingTenantLocked()
		if tenant == nil {
			return nil, fmt.Errorf("%w: limit=%d buffered=%d incoming=%d", errAsyncCommitBufferCapacity, limit, b.totalBytes, incomingBytes)
		}
		batch := tenant.pending
		tenant.pending = asyncCommitBatch{}
		tenant.retryNotBefore = time.Time{}
		if tenant.timer != nil {
			tenant.timer.Stop()
			tenant.timer = nil
		}
		b.releaseBytesLocked(batch.Bytes)
		if !tenant.flushing {
			delete(b.tenants, tenantID)
		}
		evictions = append(evictions, asyncCommitEviction{tenantID: tenantID, batch: batch})
	}
	return evictions, nil
}

func asyncCommitBufferLimitExceeded(limit int64, buffered int64, incoming int64) bool {
	if limit <= 0 {
		return false
	}
	if buffered < 0 {
		buffered = 0
	}
	if incoming < 0 {
		incoming = 0
	}
	return incoming > limit || buffered > limit-incoming
}

func (b *asyncCommitBuffer) oldestPendingTenantLocked() (string, *asyncTenantBuffer) {
	var oldestID string
	var oldest *asyncTenantBuffer
	for tenantID, tenant := range b.tenants {
		if tenant.pending.Requests == 0 {
			continue
		}
		if oldest == nil ||
			tenant.pending.OldestAt.Before(oldest.pending.OldestAt) ||
			(tenant.pending.OldestAt.Equal(oldest.pending.OldestAt) && tenantID < oldestID) {
			oldestID = tenantID
			oldest = tenant
		}
	}
	return oldestID, oldest
}

func (b *asyncCommitBuffer) recordAsyncCommitEvictions(ctx context.Context, evictions []asyncCommitEviction) {
	if b.evict == nil {
		return
	}
	for _, eviction := range evictions {
		b.evict(ctx, eviction.tenantID, eviction.batch)
	}
}

func (b *asyncCommitBuffer) consumeDetachedBatch(batch asyncCommitBatch) {
	if batch.Requests == 0 {
		return
	}
	b.mu.Lock()
	b.releaseBytesLocked(batch.Bytes)
	b.mu.Unlock()
}

func (b *asyncCommitBuffer) releaseBytes(bytes int64) {
	if bytes <= 0 {
		return
	}
	b.mu.Lock()
	b.releaseBytesLocked(bytes)
	b.mu.Unlock()
}

func (b *asyncCommitBuffer) releaseBytesLocked(bytes int64) {
	b.totalBytes -= bytes
	if b.totalBytes < 0 {
		b.totalBytes = 0
	}
}

func (b *asyncCommitBuffer) mutationsForValidation(tenantID string) graph.Mutations {
	b.mu.Lock()
	defer b.mu.Unlock()
	tenant := b.tenants[tenantID]
	if tenant == nil {
		return graph.Mutations{}
	}
	mutations := graph.Mutations{}
	appendRelationValidationMutations(&mutations, tenant.inFlight.Mutations)
	appendRelationValidationMutations(&mutations, tenant.pending.Mutations)
	return mutations
}

func appendRelationValidationMutations(target *graph.Mutations, source graph.Mutations) {
	target.ConditionalEntities = append(target.ConditionalEntities, source.ConditionalEntities...)
	target.UpsertRelationTypes = append(target.UpsertRelationTypes, source.UpsertRelationTypes...)
	target.DeleteRelationTypes = append(target.DeleteRelationTypes, source.DeleteRelationTypes...)
	target.UpsertEdges = append(target.UpsertEdges, source.UpsertEdges...)
}

func (b *asyncCommitBuffer) takePendingForCommit(tenantID string) asyncCommitBatch {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return asyncCommitBatch{}
	}
	tenant := b.tenants[tenantID]
	if tenant == nil || tenant.pending.Requests == 0 {
		return asyncCommitBatch{}
	}
	batch := tenant.pending
	tenant.pending = asyncCommitBatch{}
	if tenant.timer != nil {
		tenant.timer.Stop()
		tenant.timer = nil
	}
	if !tenant.flushing {
		delete(b.tenants, tenantID)
	}
	return batch
}

func (b *asyncCommitBuffer) restorePendingAfterCommit(tenantID string, batch asyncCommitBatch) {
	if batch.Requests == 0 {
		return
	}
	now := time.Now().UTC()
	b.mu.Lock()
	defer b.mu.Unlock()
	tenant := b.tenants[tenantID]
	if tenant == nil {
		tenant = &asyncTenantBuffer{}
		b.tenants[tenantID] = tenant
	}
	tenant.pending = prependAsyncCommitBatch(batch, tenant.pending)
	if b.closed || tenant.flushing {
		return
	}
	if !b.maybeStartFlushLocked(tenantID, tenant, now) {
		b.scheduleTenantLocked(tenantID, tenant, b.nextFlushAtLocked(tenant, now))
	}
}

func (b *asyncCommitBuffer) maybeStartFlushLocked(tenantID string, tenant *asyncTenantBuffer, now time.Time) bool {
	if b.closed || tenant.flushing || tenant.pending.Requests == 0 {
		return false
	}
	if now.Before(tenant.retryNotBefore) {
		b.scheduleTenantLocked(tenantID, tenant, tenant.retryNotBefore)
		return false
	}
	thresholdReached := tenant.pending.Requests >= b.config.MaxRequests ||
		tenant.pending.MutationsCount >= b.config.MaxMutations ||
		tenant.pending.Bytes >= b.config.MaxBytes
	timeReached := !tenant.pending.OldestAt.IsZero() && !now.Before(tenant.pending.OldestAt.Add(b.config.MaxDelay))
	if !thresholdReached && !timeReached {
		return false
	}
	batch := tenant.pending
	switch {
	case batch.FlushAttempt > 0:
		batch.FlushTrigger = asyncCommitFlushTriggerRetry
	case tenant.pending.Requests >= b.config.MaxRequests:
		batch.FlushTrigger = asyncCommitFlushTriggerMaxRequests
	case tenant.pending.MutationsCount >= b.config.MaxMutations:
		batch.FlushTrigger = asyncCommitFlushTriggerMaxMutations
	case tenant.pending.Bytes >= b.config.MaxBytes:
		batch.FlushTrigger = asyncCommitFlushTriggerMaxBytes
	default:
		batch.FlushTrigger = asyncCommitFlushTriggerMaxDelay
	}
	tenant.pending = asyncCommitBatch{}
	tenant.inFlight = batch
	tenant.flushing = true
	tenant.retryNotBefore = time.Time{}
	if tenant.timer != nil {
		tenant.timer.Stop()
		tenant.timer = nil
	}
	b.wg.Add(1)
	go b.runFlush(tenantID, batch)
	return true
}

func (b *asyncCommitBuffer) runFlush(tenantID string, batch asyncCommitBatch) {
	defer b.wg.Done()
	batch.FlushAttempt++
	batch.MaxRetries = b.config.MaxRetries
	batch.DropOnFailure = batch.FlushAttempt > b.config.MaxRetries
	ctx, cancel := context.WithTimeout(b.ctx, b.config.FlushTimeout)
	err := b.persist(ctx, tenantID, batch)
	if err != nil && batch.DropOnFailure && b.drop != nil {
		b.drop(ctx, tenantID, batch, err)
	}
	cancel()

	now := time.Now().UTC()
	b.mu.Lock()
	defer b.mu.Unlock()
	if err == nil || batch.DropOnFailure {
		b.releaseBytesLocked(batch.Bytes)
	}
	tenant := b.tenants[tenantID]
	if tenant == nil {
		return
	}
	tenant.inFlight = asyncCommitBatch{}
	tenant.flushing = false
	if err != nil && !batch.DropOnFailure {
		tenant.pending = prependAsyncCommitBatch(batch, tenant.pending)
		tenant.retryNotBefore = now.Add(b.config.RetryDelay)
		if !b.closed {
			b.scheduleTenantLocked(tenantID, tenant, tenant.retryNotBefore)
		}
		return
	}
	if tenant.pending.Requests == 0 {
		if tenant.timer != nil {
			tenant.timer.Stop()
		}
		delete(b.tenants, tenantID)
		return
	}
	if b.closed {
		return
	}
	if !b.maybeStartFlushLocked(tenantID, tenant, now) {
		b.scheduleTenantLocked(tenantID, tenant, b.nextFlushAtLocked(tenant, now))
	}
}

func (b *asyncCommitBuffer) scheduleTenantLocked(tenantID string, tenant *asyncTenantBuffer, deadline time.Time) {
	if b.closed || tenant.flushing || tenant.pending.Requests == 0 {
		return
	}
	if tenant.timer != nil {
		tenant.timer.Stop()
	}
	delay := time.Until(deadline)
	if delay < 0 {
		delay = 0
	}
	tenant.timer = time.AfterFunc(delay, func() {
		b.triggerTenant(tenantID)
	})
}

func (b *asyncCommitBuffer) triggerTenant(tenantID string) {
	now := time.Now().UTC()
	b.mu.Lock()
	defer b.mu.Unlock()
	tenant := b.tenants[tenantID]
	if tenant == nil || b.closed {
		return
	}
	tenant.timer = nil
	if !b.maybeStartFlushLocked(tenantID, tenant, now) && !tenant.flushing {
		b.scheduleTenantLocked(tenantID, tenant, b.nextFlushAtLocked(tenant, now))
	}
}

func (b *asyncCommitBuffer) nextFlushAtLocked(tenant *asyncTenantBuffer, now time.Time) time.Time {
	deadline := tenant.pending.OldestAt.Add(b.config.MaxDelay)
	if deadline.Before(now) {
		deadline = now
	}
	if tenant.retryNotBefore.After(deadline) {
		deadline = tenant.retryNotBefore
	}
	return deadline
}

func (b *asyncCommitBuffer) Close(ctx context.Context) error {
	b.mu.Lock()
	b.closed = true
	for _, tenant := range b.tenants {
		if tenant.timer != nil {
			tenant.timer.Stop()
			tenant.timer = nil
		}
	}
	b.mu.Unlock()

	if err := waitAsyncCommitGroup(ctx, &b.wg); err != nil {
		b.cancel()
		return err
	}
	var droppedErrors []error
	for {
		batches := b.takePendingBatches()
		if len(batches) == 0 {
			b.cancel()
			return errors.Join(droppedErrors...)
		}
		var flushErrors []error
		for tenantID, batch := range batches {
			batch.FlushAttempt++
			batch.FlushTrigger = asyncCommitFlushTriggerShutdown
			batch.MaxRetries = b.config.MaxRetries
			batch.DropOnFailure = batch.FlushAttempt > b.config.MaxRetries
			if err := b.persist(ctx, tenantID, batch); err != nil {
				wrapped := fmt.Errorf("flush tenant %q: %w", tenantID, err)
				if batch.DropOnFailure {
					b.releaseBytes(batch.Bytes)
					if b.drop != nil {
						b.drop(ctx, tenantID, batch, err)
					}
					droppedErrors = append(droppedErrors, wrapped)
					continue
				}
				b.requeueClosedBatch(tenantID, batch)
				flushErrors = append(flushErrors, wrapped)
			} else {
				b.releaseBytes(batch.Bytes)
			}
		}
		if len(flushErrors) == 0 {
			continue
		}
		if err := waitAsyncCommitRetry(ctx, b.config.RetryDelay); err != nil {
			b.cancel()
			return errors.Join(append(append(droppedErrors, flushErrors...), err)...)
		}
	}
}

func (b *asyncCommitBuffer) takePendingBatches() map[string]asyncCommitBatch {
	b.mu.Lock()
	defer b.mu.Unlock()
	batches := map[string]asyncCommitBatch{}
	for tenantID, tenant := range b.tenants {
		if tenant.pending.Requests == 0 {
			if !tenant.flushing {
				delete(b.tenants, tenantID)
			}
			continue
		}
		batches[tenantID] = tenant.pending
		tenant.pending = asyncCommitBatch{}
	}
	return batches
}

func (b *asyncCommitBuffer) requeueClosedBatch(tenantID string, batch asyncCommitBatch) {
	b.mu.Lock()
	defer b.mu.Unlock()
	tenant := b.tenants[tenantID]
	if tenant == nil {
		tenant = &asyncTenantBuffer{}
		b.tenants[tenantID] = tenant
	}
	tenant.pending = prependAsyncCommitBatch(batch, tenant.pending)
}

func waitAsyncCommitGroup(ctx context.Context, group *sync.WaitGroup) error {
	done := make(chan struct{})
	go func() {
		group.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func waitAsyncCommitRetry(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func prependAsyncCommitBatch(first asyncCommitBatch, second asyncCommitBatch) asyncCommitBatch {
	if first.Requests == 0 {
		return second
	}
	if second.Requests == 0 {
		return first
	}
	merged := first
	appendMutations(&merged.Mutations, second.Mutations)
	merged.Requests += second.Requests
	merged.MutationsCount += second.MutationsCount
	merged.Bytes += second.Bytes
	merged.TraceLinks = appendAsyncCommitTraceLinks(merged.TraceLinks, second.TraceLinks)
	if merged.OldestAt.IsZero() || (!second.OldestAt.IsZero() && second.OldestAt.Before(merged.OldestAt)) {
		merged.OldestAt = second.OldestAt
	}
	return merged
}

func appendAsyncCommitTraceLinks(target []trace.Link, source []trace.Link) []trace.Link {
	remaining := asyncCommitMaxTraceLinks - len(target)
	if remaining <= 0 || len(source) == 0 {
		return target
	}
	if len(source) > remaining {
		source = source[:remaining]
	}
	return append(target, source...)
}

func appendMutations(target *graph.Mutations, source graph.Mutations) {
	target.UpsertCITypes = append(target.UpsertCITypes, source.UpsertCITypes...)
	target.DeleteCITypes = append(target.DeleteCITypes, source.DeleteCITypes...)
	target.UpsertRelationTypes = append(target.UpsertRelationTypes, source.UpsertRelationTypes...)
	target.DeleteRelationTypes = append(target.DeleteRelationTypes, source.DeleteRelationTypes...)
	target.UpsertEntities = append(target.UpsertEntities, source.UpsertEntities...)
	target.ConditionalEntities = append(target.ConditionalEntities, source.ConditionalEntities...)
	target.DeleteEntities = append(target.DeleteEntities, source.DeleteEntities...)
	target.DeleteEntityRequests = append(target.DeleteEntityRequests, source.DeleteEntityRequests...)
	target.MarkSourceStale = append(target.MarkSourceStale, source.MarkSourceStale...)
	target.UpsertEdges = append(target.UpsertEdges, source.UpsertEdges...)
	target.DeleteEdges = append(target.DeleteEdges, source.DeleteEdges...)
	target.DeleteEdgeRequests = append(target.DeleteEdgeRequests, source.DeleteEdgeRequests...)
	target.MergeEntities = append(target.MergeEntities, source.MergeEntities...)
	target.SplitEntities = append(target.SplitEntities, source.SplitEntities...)
}

func (s *Server) persistAsyncCommitBatch(ctx context.Context, tenantID string, batch asyncCommitBatch) (err error) {
	started := time.Now()
	status := writeMetricStatusError
	result := storage.CommitResult{}
	flushResult := asyncCommitFlushResultError
	ctx, flushSpan := startAsyncCommitFlushSpan(ctx, tenantID, batch)
	flushSpan.SetAttributes(
		attribute.String("graphdb.async_commit.lifecycle_check.mode", s.asyncCommitLifecycleCheckMode()),
	)
	defer func() {
		if err != nil && batch.DropOnFailure {
			flushResult = asyncCommitFlushResultDropped
		}
		endAsyncCommitFlushSpan(flushSpan, result, flushResult, err)
		s.recordAsyncCommitBatch(tenantID, batch, status, time.Since(started))
	}()
	if s.Store == nil {
		return errors.New("tenant store is not configured")
	}
	admissionCtx, admissionSpan := otel.Tracer("graphdb/async_commit").Start(ctx, asyncCommitFlushSpanName+".write_admission.acquire",
		trace.WithAttributes(attribute.String("graphdb.tenant", tenantID)))
	release, waited, err := s.WriteAdmission.Acquire(admissionCtx, tenantID)
	admissionSpan.SetAttributes(attribute.Int64("graphdb.write_admission.wait_ms", waited.Milliseconds()))
	if err != nil {
		flushResult = asyncCommitFlushResultAdmissionError
		admissionSpan.SetAttributes(attribute.String("graphdb.write_admission.result", "rejected"))
		endHTTPSpan(admissionSpan, err)
		s.obs().Metrics.RecordWriteAdmissionQueue(tenantID, "rejected", waited)
		s.auditError(ctx, "async_commit_flush_failed", tenantID, err, map[string]any{
			"requests": batch.Requests, "mutations": batch.MutationsCount, "bytes": batch.Bytes,
		})
		return err
	}
	admissionSpan.SetAttributes(attribute.String("graphdb.write_admission.result", "accepted"))
	endHTTPSpan(admissionSpan, nil)
	s.obs().Metrics.RecordWriteAdmissionQueue(tenantID, "accepted", waited)
	defer release()

	result, err = s.commitAsyncBatchWithTailRecovery(ctx, tenantID, batch.Mutations)
	if err != nil {
		if commitMayHaveChangedData(result) {
			flushResult = asyncCommitFlushResultPublishedError
			s.invalidate(tenantID)
		}
		s.auditError(ctx, "async_commit_flush_failed", tenantID, err, map[string]any{
			"requests": batch.Requests, "mutations": batch.MutationsCount, "bytes": batch.Bytes,
		})
		return err
	}
	flushResult = asyncCommitFlushResultOK
	if result.Skipped {
		flushResult = asyncCommitFlushResultSkipped
	}
	s.invalidate(tenantID)
	s.recordSuppressed(tenantID, result.Suppressed)
	s.auditInfo(ctx, "async_commit_flushed", tenantID, map[string]any{
		"requests": batch.Requests, "mutations": batch.MutationsCount, "bytes": batch.Bytes,
		"version": result.Version, "skipped": result.Skipped, "suppressed": len(result.Suppressed),
	})
	status = writeMetricStatusOK
	return nil
}

func (s *Server) commitAsyncBatchWithTailRecovery(ctx context.Context, tenantID string, mutations graph.Mutations) (storage.CommitResult, error) {
	result, err := s.Store.CommitWithReport(ctx, tenantID, mutations, storage.CommitOptions{})
	reason, recoverable := commitTailBackpressureReason(err)
	if !recoverable {
		return result, err
	}

	compactCtx, compactSpan := otel.Tracer("graphdb/async_commit").Start(
		ctx,
		asyncCommitFlushSpanName+".compact_commit_tail",
		trace.WithAttributes(
			attribute.String("graphdb.tenant", tenantID),
			attribute.Float64("graphdb.async_commit.commit_tail.current", reason.Current),
			attribute.Float64("graphdb.async_commit.commit_tail.threshold", reason.Threshold),
		),
	)
	manifest, compactErr := s.Store.Compact(compactCtx, tenantID)
	if compactErr != nil {
		compactSpan.SetAttributes(attribute.String("graphdb.async_commit.commit_tail.recovery", "failed"))
		endHTTPSpan(compactSpan, compactErr)
		return result, errors.Join(err, fmt.Errorf("compact commit tail before async flush retry: %w", compactErr))
	}
	compactSpan.SetAttributes(
		attribute.String("graphdb.async_commit.commit_tail.recovery", "compacted"),
		attribute.Int64("graphdb.commit.version", manifest.Version),
		attribute.Int("graphdb.async_commit.commit_tail.after", storage.ManifestCommitTailLength(manifest)),
	)
	endHTTPSpan(compactSpan, nil)
	s.invalidate(tenantID)
	s.auditInfo(ctx, "async_commit_tail_compacted", tenantID, map[string]any{
		"version": manifest.Version,
		"before":  reason.Current,
		"after":   storage.ManifestCommitTailLength(manifest),
		"limit":   reason.Threshold,
	})

	return s.Store.CommitWithReport(ctx, tenantID, mutations, storage.CommitOptions{})
}

func commitTailBackpressureReason(err error) (storage.BackpressureReason, bool) {
	var pressure *storage.BackpressureError
	if !errors.As(err, &pressure) {
		return storage.BackpressureReason{}, false
	}
	for _, reason := range pressure.Reasons {
		if reason.Code == "commit_tail_too_long" {
			return reason, true
		}
	}
	return storage.BackpressureReason{}, false
}

func startAsyncCommitFlushSpan(ctx context.Context, tenantID string, batch asyncCommitBatch) (context.Context, trace.Span) {
	if ctx == nil {
		ctx = context.Background()
	}
	age := time.Duration(0)
	if !batch.OldestAt.IsZero() {
		age = time.Since(batch.OldestAt)
		if age < 0 {
			age = 0
		}
	}
	return otel.Tracer("graphdb/async_commit").Start(ctx, asyncCommitFlushSpanName,
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithLinks(batch.TraceLinks...),
		trace.WithAttributes(
			attribute.String("graphdb.tenant", tenantID),
			attribute.String("graphdb.async_commit.flush.trigger", batch.FlushTrigger),
			attribute.Int("graphdb.async_commit.flush.attempt", batch.FlushAttempt),
			attribute.Int("graphdb.async_commit.flush.retry_count", max(batch.FlushAttempt-1, 0)),
			attribute.Int("graphdb.async_commit.flush.max_retries", batch.MaxRetries),
			attribute.Bool("graphdb.async_commit.flush.final_attempt", batch.DropOnFailure),
			attribute.Int("graphdb.async_commit.flush.requests", batch.Requests),
			attribute.Int("graphdb.async_commit.flush.mutations", batch.MutationsCount),
			attribute.Int64("graphdb.async_commit.flush.bytes", batch.Bytes),
			attribute.Int64("graphdb.async_commit.flush.age_ms", age.Milliseconds()),
			attribute.Int("graphdb.async_commit.flush.trace_links", len(batch.TraceLinks)),
		),
	)
}

func endAsyncCommitFlushSpan(span trace.Span, result storage.CommitResult, flushResult string, err error) {
	if span == nil {
		return
	}
	span.SetAttributes(
		attribute.String("graphdb.async_commit.flush.result", flushResult),
		attribute.Int64("graphdb.commit.version", result.Version),
		attribute.Int64("graphdb.commit.readable_version", result.ReadableVersion),
		attribute.Bool("graphdb.commit.skipped", result.Skipped),
		attribute.Bool("graphdb.commit.idempotent_replay", result.IdempotentReplay),
		attribute.Int("graphdb.commit.suppressed", len(result.Suppressed)),
	)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	}
	span.End()
}

func (s *Server) recordAsyncCommitBatch(tenantID string, batch asyncCommitBatch, status string, duration time.Duration) {
	s.obs().Metrics.RecordWriteRequest(tenantID, asyncCommitFlushOperation, status, duration)
	s.obs().Metrics.RecordWriteMutations(tenantID, asyncCommitFlushOperation, batch.MutationsCount)
	s.obs().Metrics.RecordWriteBatchSize(tenantID, asyncCommitFlushOperation, batch.Requests)
}

func (s *Server) recordDroppedAsyncCommitBatch(ctx context.Context, tenantID string, batch asyncCommitBatch, err error) {
	s.auditError(ctx, "async_commit_flush_dropped", tenantID, err, map[string]any{
		"requests": batch.Requests, "mutations": batch.MutationsCount, "bytes": batch.Bytes,
		"attempt": batch.FlushAttempt, "max_retries": batch.MaxRetries,
	})
}

func (s *Server) recordEvictedAsyncCommitBatch(ctx context.Context, tenantID string, batch asyncCommitBatch) {
	s.auditError(ctx, "async_commit_buffer_evicted", tenantID, errAsyncCommitBufferCapacity, map[string]any{
		"requests": batch.Requests, "mutations": batch.MutationsCount, "bytes": batch.Bytes,
		"oldest_at": batch.OldestAt,
	})
}

func (s *Server) Shutdown(ctx context.Context) error {
	return s.asyncCommitRuntime().Close(ctx)
}
