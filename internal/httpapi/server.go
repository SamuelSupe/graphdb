package httpapi

import (
	"bufio"
	"context"
	"fmt"
	"net/http"
	"net/url"
	"runtime/debug"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/buildinfo"
	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"github.com/SamuelSupe/graphdb/v3/internal/maintenance"
	"github.com/SamuelSupe/graphdb/v3/internal/observability"
	"github.com/SamuelSupe/graphdb/v3/internal/storage"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

type Server struct {
	Store                     *storage.TenantStore
	Cache                     *storage.ReaderCache
	Mode                      string
	StorageBackend            string
	AuthToken                 string
	AdminToken                string
	AllowAuthTokenForAdmin    bool
	CORSAllowedOrigins        []string
	RequireTenantScope        bool
	MaxWriteBodyBytes         int64
	MaxQueryBodyBytes         int64
	StreamMaxLifetime         time.Duration
	AcceptedIngestLogEvery    uint64
	WriterForwardMaxBodyBytes int64
	WriterForwardBlockedCIDRs []string
	WriterForwardBlockedHosts []string
	Admission                 *QueryAdmission
	ReadAdmission             *QueryAdmission
	WriteAdmission            *WriteAdmission
	WriteExecutionTimeout     time.Duration
	ReaderCatchupTimeout      time.Duration
	ReadinessTimeout          time.Duration
	QueryRegistry             *RunningQueryRegistry
	IngestService             IngestService
	Observability             *observability.Observability
	UsageCacheTTL             time.Duration
	DisableUsageCache         bool
	MaintenanceGC             maintenance.GCConfig
	maintenance               *maintenance.Runner
	maintenanceOnce           sync.Once
	prepareOnce               sync.Once
	usageCache                *tenantUsageCache
	emptyProbeMu              sync.Mutex
	emptyProbes               map[string]time.Time
	GCWorkers                 int
	IngestReceiptGCEnabled    *bool
	IngestReceiptMaxAge       time.Duration
	AdvertiseURL              string
	WriterForwarding          bool
	WriterForwardAllowlist    []string
	WriterForwardTimeout      time.Duration
	forwardClientOnce         sync.Once
	forwardClient             *http.Client
	maintenanceWG             sync.WaitGroup
	acceptedHTTPLogCount      atomic.Uint64
	lazyUnavailable           sync.Map
}

type IngestService interface {
	WriterID() string
	Accept(context.Context, string, storage.IngestRequest) (storage.IngestAcceptance, error)
	WaitCommitted(context.Context, storage.IngestAcceptance) (storage.IngestResult, error)
	Status(context.Context, string, string, string, string) (storage.IngestBatchStatus, error)
	Readiness() storage.IngestServiceReadiness
	ObserveMetrics()
}

type CommitRequest struct {
	ExpectedVersion *int64          `json:"expected_version,omitempty"`
	IdempotencyKey  string          `json:"idempotency_key,omitempty"`
	Mutations       graph.Mutations `json:"mutations"`
}

func (s *Server) streamLifetime() time.Duration {
	if s != nil && s.StreamMaxLifetime > 0 {
		return s.StreamMaxLifetime
	}
	return streamMaxLifetime
}

func (s *Server) acceptedLogEvery() uint64 {
	if s != nil && s.AcceptedIngestLogEvery > 0 {
		return s.AcceptedIngestLogEvery
	}
	return acceptedHTTPLogEvery
}

func (s *Server) maxWriteBodyBytes() int64 {
	if s != nil && s.MaxWriteBodyBytes > 0 {
		return s.MaxWriteBodyBytes
	}
	return maxWriteRequestBytes
}

func (s *Server) maxQueryBodyBytes() int64 {
	if s != nil && s.MaxQueryBodyBytes > 0 {
		return s.MaxQueryBodyBytes
	}
	return maxQueryRequestBytes
}

func (s *Server) maxWriterForwardBodyBytes() int64 {
	if s != nil && s.WriterForwardMaxBodyBytes > 0 {
		return s.WriterForwardMaxBodyBytes
	}
	return s.maxWriteBodyBytes()
}

func (s *Server) tenantUsageCacheTTL() time.Duration {
	if s.DisableUsageCache {
		return -1
	}
	if s.UsageCacheTTL != 0 {
		return s.UsageCacheTTL
	}
	return defaultTenantUsageCacheTTL
}

func (s *Server) health(w http.ResponseWriter, r *http.Request) {
	coordinator := s.Store.CachedCoordinatorStatus()
	status := "ok"
	if !coordinator.Available {
		status = "degraded"
	}
	response := map[string]any{
		"status": status, "mode": s.Mode, "coordination": coordinator, "build": buildinfo.Current(),
	}
	if s.IngestService != nil {
		response["ingest_wal"] = s.IngestService.Readiness()
	}
	writeJSON(w, http.StatusOK, response)
}

func (s *Server) readiness(w http.ResponseWriter, r *http.Request) {
	timeout := s.ReadinessTimeout
	if timeout <= 0 {
		timeout = 2 * time.Second
	}
	ctx, cancel := context.WithTimeout(r.Context(), timeout)
	defer cancel()
	coordinator, objectStore := s.readinessDependencies(ctx)
	status := "ready"
	code := http.StatusOK
	if !coordinator.Available || !objectStore.Available {
		status = "not_ready"
		code = http.StatusServiceUnavailable
	}
	response := map[string]any{
		"status": status, "mode": s.Mode, "coordination": coordinator,
		"object_store": objectStore, "build": buildinfo.Current(),
	}
	if s.IngestService != nil {
		walStatus := s.IngestService.Readiness()
		response["ingest_wal"] = walStatus
		if !walStatus.Ready {
			response["status"] = "not_ready"
			code = http.StatusServiceUnavailable
		}
	}
	writeJSON(w, code, response)
}

func (s *Server) readinessDependencies(ctx context.Context) (storage.CoordinatorStatus, storage.ObjectStoreStatus) {
	coordinatorResult := make(chan storage.CoordinatorStatus, 1)
	objectStoreResult := make(chan storage.ObjectStoreStatus, 1)
	go func() {
		coordinatorResult <- s.Store.CoordinatorStatus(ctx)
	}()
	go func() {
		objectStoreResult <- s.Store.ObjectStoreStatus(ctx)
	}()
	coordinator := storage.CoordinatorStatus{}
	select {
	case coordinator = <-coordinatorResult:
	case <-ctx.Done():
		coordinator = storage.CoordinatorStatus{
			Backend:   s.Store.CoordinationBackend(),
			Available: false,
			CheckedAt: time.Now().UTC(),
			LastError: ctx.Err().Error(),
		}
	}
	objectStore := storage.ObjectStoreStatus{}
	select {
	case objectStore = <-objectStoreResult:
	case <-ctx.Done():
		objectStore = storage.ObjectStoreStatus{
			Available: false,
			CheckedAt: time.Now().UTC(),
			LastError: ctx.Err().Error(),
		}
	}
	return coordinator, objectStore
}

func (s *Server) metrics(w http.ResponseWriter, r *http.Request) {
	if s.IngestService != nil {
		s.IngestService.ObserveMetrics()
	}
	status := s.Store.CachedCoordinatorStatus()
	s.obs().Metrics.RecordCoordinatorStatus(
		status.Backend,
		status.Available,
		status.MaxMirrorLag,
		status.OutboxBacklog,
		status.DerivedBacklog,
	)
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	bw := bufio.NewWriterSize(w, 16<<10)
	s.writeResourceMetrics(bw, r.Context())
	_, _ = bw.Write(s.obs().Metrics.SnapshotPrometheus())
	_ = bw.Flush()
	s.writeReceiptGCPolicyMetrics(w)
}

func (s *Server) commit(w http.ResponseWriter, r *http.Request) {
	tracer := otel.Tracer("graphdb/http")
	ctx, span := tracer.Start(r.Context(), "graphdb.commit.http")
	recording := span.IsRecording()
	var spanErr error
	if recording {
		defer func() { endHTTPSpan(span, spanErr) }()
	}
	r = r.WithContext(ctx)

	if !s.writeAllowed() {
		if recording {
			span.SetAttributes(attribute.String("graphdb.commit.result", "write_disabled"))
		}
		writeError(w, http.StatusMethodNotAllowed, "writes are disabled in reader mode")
		return
	}
	tenantID, ok := tenantFromRequest(w, r)
	if !ok {
		if recording {
			span.SetAttributes(attribute.String("graphdb.commit.result", "tenant_required"))
		}
		return
	}
	writeMetrics := s.startWriteRequestMetrics(tenantID, "commit")
	defer writeMetrics.finish()
	if recording {
		span.SetAttributes(attribute.String("graphdb.tenant", tenantID))
	}
	queueTimeout, err := writeQueueTimeoutFromRequest(r)
	if err != nil {
		span.SetAttributes(attribute.String("graphdb.commit.result", "invalid_write_queue_timeout"))
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if queueTimeout != nil {
		span.SetAttributes(
			attribute.Int64("graphdb.write_admission.queue_timeout_ms", queueTimeout.Milliseconds()),
			attribute.Bool("graphdb.write_admission.queue_timeout_overridden", true),
		)
	}
	effectiveQueueTimeout := s.WriteAdmission.QueueTimeout()
	if queueTimeout != nil {
		effectiveQueueTimeout = *queueTimeout
	}
	executionTimeout, err := writeExecutionTimeoutFromRequest(r)
	if err != nil {
		span.SetAttributes(attribute.String("graphdb.commit.result", "invalid_write_execution_timeout"))
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	effectiveExecutionTimeout := s.writeExecutionTimeout(executionTimeout)
	span.SetAttributes(
		attribute.Int64("graphdb.commit.write_queue_timeout_ms", effectiveQueueTimeout.Milliseconds()),
		attribute.Int64("graphdb.commit.write_execution_timeout_ms", effectiveExecutionTimeout.Milliseconds()),
		attribute.Int64("graphdb.write_execution.timeout_ms", effectiveExecutionTimeout.Milliseconds()),
		attribute.Bool("graphdb.write_execution.timeout_overridden", executionTimeout != nil),
	)

	lease, ok := s.enterWriteLease(w, r, tenantID, queueTimeout)
	if !ok {
		if recording {
			span.SetAttributes(attribute.String("graphdb.commit.result", "write_admission_rejected"))
		}
		return
	}
	defer lease.release()

	var request CommitRequest
	var decodeSpan trace.Span
	if recording {
		_, decodeSpan = tracer.Start(r.Context(), "graphdb.commit.decode_request", trace.WithAttributes(attribute.String("graphdb.tenant", tenantID)))
	}
	if !decodeJSONBody(w, r, &request, s.maxWriteBodyBytes()) {
		if recording {
			span.SetAttributes(attribute.String("graphdb.commit.result", "decode_failed"))
			endHTTPSpan(decodeSpan, traceError("decode commit request failed"))
		}
		return
	}
	mutationTotal := mutationCount(request.Mutations)
	writeMetrics.setPayload(mutationTotal, mutationTotal)
	var commitAttrs []attribute.KeyValue
	if recording {
		commitAttrs = commitRequestAttributes(request)
		decodeSpan.SetAttributes(commitAttrs...)
		endHTTPSpan(decodeSpan, nil)
	}

	writeCtx, cancel := s.writeExecutionContext(r.Context(), executionTimeout)
	defer cancel()

	storeCtx := writeCtx
	var storeSpan trace.Span
	if recording {
		attrs := make([]attribute.KeyValue, 0, len(commitAttrs)+1)
		attrs = append(attrs, attribute.String("graphdb.tenant", tenantID))
		attrs = append(attrs, attribute.Int64("graphdb.write_execution.timeout_ms", effectiveExecutionTimeout.Milliseconds()), attribute.Bool("graphdb.write_execution.timeout_overridden", executionTimeout != nil))
		attrs = append(attrs, commitAttrs...)
		storeCtx, storeSpan = tracer.Start(writeCtx, "graphdb.commit.store_commit", trace.WithAttributes(attrs...))
	}
	result, err := s.Store.CommitWithReport(storeCtx, tenantID, request.Mutations, storage.CommitOptions{
		ExpectedVersion:          request.ExpectedVersion,
		IdempotencyKey:           request.IdempotencyKey,
		WriteBackpressureChecked: true,
		AfterPublication:         lease.releaseTenant,
	})
	if recording {
		storeSpan.SetAttributes(
			attribute.Int64("graphdb.commit.version", result.Version),
			attribute.Int64("graphdb.commit.readable_version", result.ReadableVersion),
			attribute.Bool("graphdb.commit.skipped", result.Skipped),
			attribute.Bool("graphdb.commit.idempotent_replay", result.IdempotentReplay),
			attribute.Int("graphdb.commit.index_warnings", len(result.IndexWarnings)),
		)
		endHTTPSpan(storeSpan, err)
	}
	if err != nil {
		spanErr = err
		if s.writeBackpressureIfNeeded(r.Context(), w, tenantID, err) {
			if recording {
				span.SetAttributes(attribute.String("graphdb.commit.result", "write_backpressure"))
			}
			return
		}
		if writeCtx.Err() != nil {
			s.auditError(r.Context(), "commit_timeout", tenantID, err, map[string]any{"idempotency_key": request.IdempotencyKey})
			if commitMayHaveChangedData(result) {
				s.invalidate(tenantID)
				if strings.TrimSpace(request.IdempotencyKey) == "" {
					if recording {
						span.SetAttributes(attribute.String("graphdb.commit.result", "write_outcome_unknown"))
					}
					writeErrorDetail(w, http.StatusServiceUnavailable, ErrorCodeWriteOutcomeUnknown, "commit timed out after mutating state; check status before retrying", false, nil)
					return
				}
			}
			if recording {
				span.SetAttributes(attribute.String("graphdb.commit.result", "write_context_error"))
			}
			writeRequestError(w, writeCtx.Err())
			return
		}
		if commitMayHaveChangedData(result) {
			s.invalidate(tenantID)
			s.auditError(r.Context(), "commit_metadata_failed", tenantID, err, map[string]any{"idempotency_key": request.IdempotencyKey})
			if recording {
				span.SetAttributes(attribute.String("graphdb.commit.result", "metadata_failed"))
			}
			writeError(w, http.StatusInternalServerError, "internal storage error")
			return
		}
		s.auditError(r.Context(), "commit_failed", tenantID, err, map[string]any{})
		if recording {
			span.SetAttributes(attribute.String("graphdb.commit.result", "failed"))
		}
		writeStorageError(w, err)
		return
	}

	var afterSpan trace.Span
	if recording {
		_, afterSpan = tracer.Start(r.Context(), "graphdb.commit.after_commit", trace.WithAttributes(
			attribute.String("graphdb.tenant", tenantID),
			attribute.Int64("graphdb.commit.version", result.Version),
			attribute.Int("graphdb.commit.suppressed", len(result.Suppressed)),
			attribute.Int("graphdb.commit.canonical_entities", len(result.CanonicalEntities)),
			attribute.Int("graphdb.commit.canonical_edges", len(result.CanonicalEdges)),
		))
	}
	if result.Version > 0 {
		s.obs().RegisterTenant(tenantID)
	}
	s.recordSuppressed(tenantID, result.Suppressed)
	fields := map[string]any{
		"version": result.Version, "suppressed": len(result.Suppressed), "canonical_entities": len(result.CanonicalEntities), "canonical_edges": len(result.CanonicalEdges),
	}
	if len(result.IndexWarnings) > 0 {
		fields["index_warnings"] = result.IndexWarnings
	}
	s.auditInfo(r.Context(), "commit_applied", tenantID, fields)
	endHTTPSpan(afterSpan, nil)
	if recording {
		span.SetAttributes(
			attribute.String("graphdb.commit.result", "ok"),
			attribute.Int64("graphdb.commit.version", result.Version),
			attribute.Int("graphdb.commit.index_warnings", len(result.IndexWarnings)),
		)
	}
	writeMetrics.succeed()
	writeJSON(w, http.StatusOK, result)
}

func commitMayHaveChangedData(result storage.CommitResult) bool {
	return result.Version > 0 || result.ReadAfterCommitID != "" || result.DataHash != ""
}

func (s *Server) entity(w http.ResponseWriter, r *http.Request) {
	tenantID, ok := tenantFromRequest(w, r)
	if !ok {
		return
	}
	id, err := escapedPathTail(r, "/v1/entities/")
	if err != nil || id == "" {
		writeError(w, http.StatusBadRequest, "entity id is required")
		return
	}
	release, ok := s.enterRead(w, r, tenantID)
	if !ok {
		return
	}
	defer release()
	if s.Store.ReadOnly {
		r = r.WithContext(storage.WithQueryReadMemo(r.Context()))
	}
	target, err := s.readTarget(r, tenantID, readFreshness{})
	if err != nil {
		writeReadError(w, err)
		return
	}
	if s.Mode == "all" && s.Cache != nil {
		used, err := s.Cache.WithCachedReadOnlyGraph(r.Context(), tenantID, target.TargetVersion, func(g *graph.Graph, manifest storage.Manifest) error {
			entity, found := g.GetEntityByReference(id)
			if !found {
				writeError(w, http.StatusNotFound, "entity not found")
				return nil
			}
			s.recordReaderVisible(tenantID, manifest.Version)
			writeJSON(w, http.StatusOK, map[string]any{"version": manifest.Version, "entity": entity.JSONValue()})
			return nil
		})
		if err != nil {
			writeReadError(w, err)
			return
		}
		if used {
			return
		}
	}
	if target.ManifestVersion > 0 {
		options, version, ok := s.Store.QueryOptions(
			r.Context(), tenantID, target.ManifestVersion, false,
		)
		if ok && target.requiresVersion(version) && options.EntityLookup != nil {
			entity, ok, err := options.EntityLookup.GetEntity(r.Context(), id, nil)
			if err != nil {
				writeReadError(w, err)
				return
			}
			if ok {
				s.recordReaderVisible(tenantID, version)
				writeJSON(w, http.StatusOK, map[string]any{"version": version, "entity": entity.JSONValue()})
				return
			}
		}
	}
	var entity graph.Entity
	var found bool
	var version int64
	err = s.withReadOnlyGraphForRead(r.Context(), tenantID, target, func(g *graph.Graph, manifest storage.Manifest) error {
		entity, found = g.GetEntityByReference(id)
		version = manifest.Version
		return nil
	})
	if err != nil {
		writeReadError(w, err)
		return
	}
	if !found {
		writeError(w, http.StatusNotFound, "entity not found")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"version": version, "entity": entity.JSONValue()})
}

func escapedPathTail(r *http.Request, prefix string) (string, error) {
	escaped := r.URL.EscapedPath()
	if !strings.HasPrefix(escaped, prefix) {
		return "", nil
	}
	return url.PathUnescape(strings.TrimPrefix(escaped, prefix))
}

func escapedPathParts(r *http.Request, prefix string, count int) ([]string, error) {
	escaped := r.URL.EscapedPath()
	if !strings.HasPrefix(escaped, prefix) {
		return nil, nil
	}
	raw := strings.TrimPrefix(escaped, prefix)
	parts := strings.Split(raw, "/")
	if len(parts) != count {
		return nil, nil
	}
	decoded := make([]string, 0, len(parts))
	for _, part := range parts {
		value, err := url.PathUnescape(part)
		if err != nil {
			return nil, err
		}
		decoded = append(decoded, value)
	}
	return decoded, nil
}

func (s *Server) ciTypes(w http.ResponseWriter, r *http.Request) {
	s.listEntityTypes(w, r, "ci_types")
}

func (s *Server) relationTypes(w http.ResponseWriter, r *http.Request) {
	tenantID, ok := tenantFromRequest(w, r)
	if !ok {
		return
	}
	release, ok := s.enterRead(w, r, tenantID)
	if !ok {
		return
	}
	defer release()
	if s.Store.ReadOnly {
		r = r.WithContext(storage.WithQueryReadMemo(r.Context()))
	}
	target, err := s.readTarget(r, tenantID, readFreshness{})
	if err != nil {
		writeReadError(w, err)
		return
	}
	var items []graph.RelationType
	var version int64
	err = s.withReadOnlyGraphForRead(r.Context(), tenantID, target, func(g *graph.Graph, manifest storage.Manifest) error {
		items = g.ListRelationTypes()
		version = manifest.Version
		return nil
	})
	if err != nil {
		writeReadError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"version": version, "relation_types": items})
}

func (s *Server) compact(w http.ResponseWriter, r *http.Request) {
	if !s.writeAllowed() {
		writeError(w, http.StatusMethodNotAllowed, "compaction is disabled in reader mode")
		return
	}
	tenantID, ok := tenantFromRequest(w, r)
	if !ok {
		return
	}
	ctx, release, ok := s.enterMaintenanceContext(w, r.Context(), tenantID)
	if !ok {
		return
	}
	defer release()

	reason, recovery := storage.BackpressureReason{}, false
	if service, ok := s.IngestService.(interface {
		CommitTailRecoveryReason(string) (storage.BackpressureReason, bool)
	}); ok {
		reason, recovery = service.CommitTailRecoveryReason(tenantID)
	}
	manifest, err := s.Store.Compact(ctx, tenantID)
	if err != nil {
		s.auditError(r.Context(), "compact_failed", tenantID, err, map[string]any{
			"recovery_compact": recovery, "current": reason.Current, "threshold": reason.Threshold,
		})
		writeStorageError(w, err)
		return
	}
	s.invalidate(tenantID)
	s.auditInfo(r.Context(), "compact_applied", tenantID, map[string]any{
		"version": manifest.Version, "recovery_compact": recovery,
		"current": reason.Current, "threshold": reason.Threshold,
	})
	writeJSON(w, http.StatusOK, manifest)
}

func (s *Server) writeAllowed() bool {
	return s.Mode == "" || s.Mode == "all" || s.Mode == "writer"
}

func (s *Server) loadGraphAtLeast(ctx context.Context, tenantID string, minVersion int64) (*graph.Graph, storage.Manifest, error) {
	if s.Cache != nil {
		if minVersion > 0 {
			return s.Cache.LoadAtLeast(ctx, tenantID, minVersion)
		}
		return s.Cache.Load(ctx, tenantID)
	}
	return s.Store.LoadAtLeast(ctx, tenantID, minVersion)
}

func (s *Server) invalidate(tenantID string) {
	if s.Cache != nil {
		s.Cache.Invalidate(tenantID)
	}
	if s.usageCache != nil {
		s.usageCache.invalidate(tenantID)
	}
	s.emptyProbeMu.Lock()
	delete(s.emptyProbes, tenantID)
	s.emptyProbeMu.Unlock()
}

func (s *Server) obs() *observability.Observability {
	s.prepareHandler()
	return s.Observability
}

func (s *Server) observeHTTP(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		obs := s.obs()
		ctx := otel.GetTextMapPropagator().Extract(r.Context(), propagation.HeaderCarrier(r.Header))
		tenantID := r.Header.Get("X-Tenant-ID")
		tracer := otel.Tracer("graphdb/http")
		ctx, span := tracer.Start(ctx, "HTTP request")
		recording := span.IsRecording()
		if recording {
			defer span.End()
			r = r.WithContext(ctx)
		}
		recorder := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		var apiSpan trace.Span
		var apiTraced bool
		if recording {
			r, apiSpan, apiTraced = startAPIRequestTrace(r)
		}
		var interrupted bool
		if apiTraced {
			defer func() { endAPIRequestTrace(apiSpan, recorder.status, interrupted) }()
		}
		start := time.Now()
		defer func() {
			failure := recover()
			interrupted = failure == http.ErrAbortHandler
			if failure != nil && !interrupted {
				panicErr := fmt.Errorf("http handler panic: %v", failure)
				if obs.Logger.Enabled() {
					obs.Logger.Error("http_panic", map[string]any{
						"tenant": tenantID, "method": r.Method, "path": r.URL.Path,
						"error": panicErr.Error(), "stack": string(debug.Stack()),
					})
				}
				if recording {
					span.RecordError(panicErr)
					span.SetStatus(codes.Error, panicErr.Error())
				}
				if !recorder.wroteHeader {
					writeError(recorder, http.StatusInternalServerError, "internal server error")
				} else {
					interrupted = true
				}
			}
			duration := time.Since(start)
			route := observedRoute(r)
			obs.Metrics.RecordHTTPRequest(r.Method, route, recorder.status, duration)
			if interrupted {
				obs.Metrics.RecordInterruptedHTTPStream()
			}
			if recording {
				span.SetName(route)
				if interrupted {
					span.SetStatus(codes.Error, "stream interrupted")
				}
				span.SetAttributes(
					attribute.String("http.request.method", r.Method),
					attribute.String("url.path", r.URL.Path),
					attribute.String("http.route", route),
					attribute.Int("http.response.status_code", recorder.status),
					attribute.String("graphdb.tenant", tenantID),
				)
				if recorder.status >= 500 || recorder.status == statusClientClosedRequest {
					span.SetStatus(codes.Error, traceHTTPStatusText(recorder.status))
				}
			}
			logRequest := true
			if route == "POST /v1/ingest/batches" && recorder.status == http.StatusAccepted {
				n := s.acceptedHTTPLogCount.Add(1)
				every := s.acceptedLogEvery()
				logRequest = n == 1 || n%every == 0
			}
			if logRequest && obs.Logger.Enabled() {
				obs.Logger.LogHTTPRequest(r.Context(), tenantID, r.Method, r.URL.Path, route, interrupted, recorder.status, float64(duration.Microseconds())/1000)
			}
			if interrupted {
				panic(http.ErrAbortHandler)
			}
		}()
		next.ServeHTTP(recorder, r)
		if recorder.status < 400 && r.Pattern != "" && isTenantScopedRoute(r.URL.Path) && s.Store != nil && storage.ValidateTenantID(tenantID) == nil && !obs.HasTenant(tenantID) {
			if s.shouldProbeEmptyTenant(tenantID) {
				if version, err := s.Store.CurrentVersion(r.Context(), tenantID); err == nil && version > 0 {
					obs.RegisterTenant(tenantID)
				} else if err == nil {
					s.markEmptyTenantProbed(tenantID)
				}
			}
		}
	})
}

func (s *Server) shouldProbeEmptyTenant(tenantID string) bool {
	s.emptyProbeMu.Lock()
	defer s.emptyProbeMu.Unlock()
	if s.emptyProbes == nil {
		return true
	}
	until, ok := s.emptyProbes[tenantID]
	return !ok || time.Now().After(until)
}

func (s *Server) markEmptyTenantProbed(tenantID string) {
	s.emptyProbeMu.Lock()
	defer s.emptyProbeMu.Unlock()
	if s.emptyProbes == nil {
		s.emptyProbes = make(map[string]time.Time)
	}
	if len(s.emptyProbes) >= 4096 {
		clear(s.emptyProbes)
	}
	s.emptyProbes[tenantID] = time.Now().Add(30 * time.Second)
}

func isTenantScopedRoute(path string) bool {
	switch path {
	case "/v1/health", "/v1/readiness", "/openapi.yaml", "/metrics", "/v1/metrics", "/v1/tenants", "/v1/diagnostics", "/ui":
		return false
	default:
		return !strings.HasPrefix(path, "/debug/") &&
			!strings.HasPrefix(path, "/v1/tenants/") &&
			!strings.HasPrefix(path, "/ui/")
	}
}

type statusRecorder struct {
	http.ResponseWriter
	status      int
	wroteHeader bool
}

func (w *statusRecorder) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *statusRecorder) WriteHeader(status int) {
	if !w.wroteHeader {
		w.status = status
		w.wroteHeader = true
	}
	w.ResponseWriter.WriteHeader(status)
}

func (w *statusRecorder) Write(p []byte) (int, error) {
	w.wroteHeader = true
	return w.ResponseWriter.Write(p)
}

func (w *statusRecorder) FlushError() error {
	w.wroteHeader = true
	return http.NewResponseController(w.ResponseWriter).Flush()
}

func (w *statusRecorder) Flush() { _ = w.FlushError() }

func observedRoute(r *http.Request) string {
	if r.Pattern != "" {
		return r.Pattern
	}
	path := r.URL.Path
	switch {
	case path == "/v1/entities":
		return "GET /v1/entities"
	case path == "/v1/tenant-usage":
		return "GET /v1/tenant-usage"
	case path == "/v1/tenants":
		return traceRouteMethod(r.Method) + " /v1/tenants"
	case strings.HasPrefix(path, "/v1/tenants/"):
		return traceRouteMethod(r.Method) + " /v1/tenants/{tenant_id}"
	case path == "/v1/entities/stream":
		return "GET /v1/entities/stream"
	case strings.HasPrefix(path, "/v1/entities/"):
		return "GET /v1/entities/{id}"
	case path == "/v1/edges":
		return "GET /v1/edges"
	case path == "/v1/edges/stream":
		return "GET /v1/edges/stream"
	case path == "/v1/export/snapshot":
		return "GET /v1/export/snapshot"
	case path == "/v1/export/snapshot/stream":
		return "GET /v1/export/snapshot/stream"
	case strings.HasPrefix(path, "/v1/ingest/collectors/"):
		return "GET /v1/ingest/collectors/{source}/{collector_id}"
	case strings.HasPrefix(path, "/v1/ingest/deadletters/") && strings.HasSuffix(path, "/replay"):
		return "POST /v1/ingest/deadletters/{source}/replay"
	case strings.HasPrefix(path, "/v1/ingest/deadletters/"):
		return "GET /v1/ingest/deadletters/{source}"
	case path == "/v1/imports":
		return "POST /v1/imports"
	case strings.HasPrefix(path, "/v1/query/templates/"):
		return "POST /v1/query/templates/{name}/run"
	case path == "/v1/queries/running":
		return "GET /v1/queries/running"
	case strings.HasPrefix(path, "/v1/queries/running/"):
		return "DELETE /v1/queries/running/{id}"
	case strings.HasPrefix(path, "/v1/tasks/"):
		return "GET /v1/tasks/{id}"
	case strings.HasPrefix(path, "/v1/indexes/definitions/"):
		return "DELETE /v1/indexes/definitions/{name}"
	case strings.HasPrefix(path, "/v1/indexes/tasks/"):
		return "GET /v1/indexes/tasks/{task_id}"
	case path == "/v1/control/reader-lag":
		return "GET /v1/control/reader-lag"
	case path == "/v1/control/reader-freshness":
		return "GET /v1/control/reader-freshness"
	case path == "/v1/control/reader-fleet-readiness":
		return "GET /v1/control/reader-fleet-readiness"
	case path == "/v1/control/reader-traffic-gate":
		return "GET /v1/control/reader-traffic-gate"
	case path == "/v1/control/integrity-audit":
		return "GET /v1/control/integrity-audit"
	default:
		return "unmatched"
	}
}

func (s *Server) recordSuppressed(tenantID string, conflicts []graph.FieldConflict) {
	if len(conflicts) == 0 {
		return
	}
	counts := map[string]int{}
	for _, conflict := range conflicts {
		resource := conflict.ResourceType
		if resource == "" {
			resource = "entity"
		}
		counts[resource]++
	}
	for resource, count := range counts {
		s.obs().Metrics.RecordSuppressed(tenantID, resource, count)
	}
}

func (s *Server) auditInfo(ctx context.Context, event string, tenantID string, fields map[string]any) {
	logger := s.obs().Logger
	if !logger.Enabled() {
		return
	}
	if fields == nil {
		fields = make(map[string]any, 1)
	}
	fields["tenant"] = tenantID
	logger.InfoContext(ctx, event, fields)
}

func (s *Server) auditError(ctx context.Context, event string, tenantID string, err error, fields map[string]any) {
	logger := s.obs().Logger
	if !logger.Enabled() {
		return
	}
	if fields == nil {
		fields = make(map[string]any, 2)
	}
	fields["tenant"] = tenantID
	fields["error"] = err.Error()
	logger.ErrorContext(ctx, event, fields)
}

const acceptedHTTPLogEvery = 1024
