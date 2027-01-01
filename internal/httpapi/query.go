package httpapi

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"github.com/SamuelSupe/graphdb/v3/internal/query"
	"github.com/SamuelSupe/graphdb/v3/internal/storage"

	"go.opentelemetry.io/otel/attribute"
)

type GQLQueryRequest struct {
	Query      string `json:"query"`
	MinVersion int64  `json:"min_version,omitempty"`
	AllowStale bool   `json:"allow_stale,omitempty"`
	Cursor     string `json:"cursor,omitempty"`
	TimeoutMS  int    `json:"timeout_ms,omitempty"`
	CostLimit  int    `json:"cost_limit,omitempty"`
	Profile    bool   `json:"profile,omitempty"`
}

const streamFlushEvery = 32

func (s *Server) query(w http.ResponseWriter, r *http.Request) {
	tenantID, ok := tenantFromRequest(w, r)
	if !ok {
		return
	}
	var request query.Request
	if !decodeJSONBody(w, r, &request, s.maxQueryBodyBytes()) {
		return
	}
	if isAPITracing(r.Context()) {
		setAPITraceAttributes(r.Context(), queryRequestTraceAttributes(request)...)
	}
	start := time.Now()
	if err := query.ValidateRequest(request); err != nil {
		s.observeQuery(r.Context(), tenantID, request, query.Response{}, err, time.Since(start))
		writeQueryError(w, err)
		return
	}
	ctx, queryID, finish := s.QueryRegistry.Start(r.Context(), tenantID, request, "POST /v1/query", r.RemoteAddr)
	defer finish()
	w.Header().Set("X-GraphDB-Query-ID", queryID)
	r = r.WithContext(ctx)
	response, err := s.executeValidatedQuery(r, tenantID, request)
	s.observeQuery(r.Context(), tenantID, request, response, err, time.Since(start))
	if err != nil {
		writeQueryError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, response)
}

func (s *Server) queryGQL(w http.ResponseWriter, r *http.Request) {
	tenantID, ok := tenantFromRequest(w, r)
	if !ok {
		return
	}
	request, ok := s.decodeGQLQueryRequest(w, r)
	if !ok {
		return
	}
	if isAPITracing(r.Context()) {
		setAPITraceAttributes(r.Context(), queryRequestTraceAttributes(request)...)
	}
	start := time.Now()
	if err := query.ValidateRequest(request); err != nil {
		s.observeQuery(r.Context(), tenantID, request, query.Response{}, err, time.Since(start))
		writeQueryError(w, err)
		return
	}
	ctx, queryID, finish := s.QueryRegistry.Start(r.Context(), tenantID, request, "POST /v1/query/gql", r.RemoteAddr)
	defer finish()
	w.Header().Set("X-GraphDB-Query-ID", queryID)
	r = r.WithContext(ctx)
	response, err := s.executeValidatedQuery(r, tenantID, request)
	s.observeQuery(r.Context(), tenantID, request, response, err, time.Since(start))
	if err != nil {
		writeQueryError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, response)
}

func (s *Server) queryGQLStream(w http.ResponseWriter, r *http.Request) {
	tenantID, ok := tenantFromRequest(w, r)
	if !ok {
		return
	}
	request, ok := s.decodeGQLQueryRequest(w, r)
	if !ok {
		return
	}
	if isAPITracing(r.Context()) {
		setAPITraceAttributes(r.Context(), queryRequestTraceAttributes(request)...)
	}
	s.executeQueryStream(w, r, tenantID, request, "POST /v1/query/gql/stream")
}

func (s *Server) decodeGQLQueryRequest(w http.ResponseWriter, r *http.Request) (query.Request, bool) {
	contentType := strings.ToLower(r.Header.Get("Content-Type"))
	if strings.HasPrefix(contentType, "text/plain") || strings.HasPrefix(contentType, "application/gql") {
		_, span := startAPIPhase(r.Context(), "decode_request")
		if span != nil {
			span.SetAttributes(traceRequestAttributes(r, s.maxQueryBodyBytes())...)
		}
		if r.Body == nil {
			r.Body = http.NoBody
		}
		data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, s.maxQueryBodyBytes()))
		if err != nil {
			endHTTPSpan(span, err)
			writeDecodeError(w, r, err)
			return query.Request{}, false
		}
		if span != nil {
			span.SetAttributes(
				attribute.Bool("graphdb.request.decoded", true),
				attribute.Int("graphdb.request.body_bytes", len(data)),
			)
		}
		endHTTPSpan(span, nil)
		request, err := parseGQLRequest(r.Context(), string(data))
		if err != nil {
			writeQueryError(w, err)
			return query.Request{}, false
		}
		return request, true
	}
	var body GQLQueryRequest
	if !decodeJSONBody(w, r, &body, s.maxQueryBodyBytes()) {
		return query.Request{}, false
	}
	if strings.TrimSpace(body.Query) == "" {
		writeError(w, http.StatusBadRequest, "gql query is required")
		return query.Request{}, false
	}
	request, err := parseGQLRequest(r.Context(), body.Query)
	if err != nil {
		writeQueryError(w, err)
		return query.Request{}, false
	}
	request.MinVersion = body.MinVersion
	request.AllowStale = body.AllowStale
	request.Cursor = body.Cursor
	request.TimeoutMS = body.TimeoutMS
	request.CostLimit = body.CostLimit
	request.Profile = request.Profile || body.Profile
	return request, true
}

func parseGQLRequest(ctx context.Context, gql string) (request query.Request, err error) {
	_, span := startAPIPhase(ctx, "parse_gql")
	if span != nil {
		span.SetAttributes(attribute.Int("graphdb.query.gql_bytes", len(gql)))
		defer func() { endHTTPSpan(span, err) }()
	}
	return query.ParseGQL(gql)
}

func (s *Server) queryStream(w http.ResponseWriter, r *http.Request) {
	tenantID, ok := tenantFromRequest(w, r)
	if !ok {
		return
	}
	var request query.Request
	if !decodeJSONBody(w, r, &request, s.maxQueryBodyBytes()) {
		return
	}
	if isAPITracing(r.Context()) {
		setAPITraceAttributes(r.Context(), queryRequestTraceAttributes(request)...)
	}
	s.executeQueryStream(w, r, tenantID, request, "POST /v1/query/stream")
}

func (s *Server) executeQueryStream(w http.ResponseWriter, r *http.Request, tenantID string, request query.Request, route string) {
	start := time.Now()
	if err := query.ValidateRequest(request); err != nil {
		s.observeQuery(r.Context(), tenantID, request, query.Response{}, err, time.Since(start))
		writeQueryError(w, err)
		return
	}
	ctx, queryID, finish := s.QueryRegistry.Start(r.Context(), tenantID, request, route, r.RemoteAddr)
	defer finish()
	w.Header().Set("X-GraphDB-Query-ID", queryID)
	ctx, cancel := queryRequestContext(ctx, request)
	defer cancel()
	r = r.WithContext(storage.WithQueryReadMemo(ctx))
	release, err := s.acquireQuery(r.Context(), tenantID)
	if err != nil {
		err = normalizeQueryExecutionError(r.Context(), err)
		s.observeQuery(r.Context(), tenantID, request, query.Response{}, err, time.Since(start))
		writeQueryError(w, err)
		return
	}
	defer release()
	stream := queryStreamWriter{w: w, lifetime: s.streamLifetime()}
	defer stream.release()
	target, err := s.readTarget(r, tenantID, queryReadFreshness(request))
	var response query.Response
	if err == nil {
		var handled bool
		var skipLazy bool
		response, handled, skipLazy, err = s.tryLazyQueryStreamAdmitted(&stream, r, tenantID, request, target)
		if !handled {
			response, err = s.executeQueryAdmittedWithTarget(r, tenantID, request, target, skipLazy)
			if err == nil {
				err = encodeMaterializedQueryStream(&stream, r, response)
			}
		}
	}
	if err == nil {
		err = stream.finish()
	}
	if err != nil {
		err = normalizeQueryExecutionError(r.Context(), err)
	}
	s.observeQuery(r.Context(), tenantID, request, response, err, time.Since(start))
	if err != nil {
		stream.finishError(err)
		return
	}
}

func encodeMaterializedQueryStream(stream *queryStreamWriter, r *http.Request, response query.Response) (err error) {
	ctx, span := startAPIPhase(r.Context(), "encode_stream")
	if span != nil {
		span.SetAttributes(queryResponseTraceAttributes(response)...)
		defer func() { endHTTPSpan(span, err) }()
	}
	if err = stream.write(ctx, response.StreamMeta(false)); err != nil {
		return err
	}
	for _, result := range response.Results {
		if err = stream.write(ctx, queryResultJSON(result)); err != nil {
			return err
		}
	}
	err = stream.write(ctx, response.StreamMeta(true))
	return err
}

func (s *Server) tryLazyQueryStreamAdmitted(stream *queryStreamWriter, r *http.Request, tenantID string, request query.Request, target readTarget) (response query.Response, handled bool, skipLazy bool, resultErr error) {
	ctx, span := startAPIPhase(r.Context(), "execute_lazy_stream")
	if span != nil {
		span.SetAttributes(append([]attribute.KeyValue{
			attribute.String("graphdb.tenant", tenantID),
		}, queryRequestTraceAttributes(request)...)...)
		r = r.WithContext(ctx)
		defer func() {
			span.SetAttributes(
				attribute.Bool("graphdb.query.lazy_stream.handled", handled),
				attribute.Bool("graphdb.query.lazy_stream.started", stream.started),
			)
			endHTTPSpan(span, resultErr)
		}()
	}

	options, version, ok := s.Store.SelectQueryRead(r.Context(), tenantID, request, target.TargetVersion, target.ManifestVersion, s.cachedMaterializedQueryAvailable(tenantID, target))
	if !ok {
		return response, false, true, nil
	}
	g := graph.New()
	g.Version = version
	response.Version = version
	var err error
	ok, err = query.StreamContextWithOptions(r.Context(), g, request, options, func(item any) error {
		switch v := item.(type) {
		case query.Result:
			item = queryResultJSON(v)
		case query.StreamMeta:
			if v.Version > 0 {
				response.Version = v.Version
			}
			if v.Stats != nil {
				response.Stats = *v.Stats
			}
			if v.NextCursor != "" {
				response.NextCursor = v.NextCursor
			}
			if v.Plan != nil {
				response.Plan = v.Plan
			}
			if len(v.Profile) > 0 {
				response.Profile = v.Profile
			}
		}
		return stream.write(r.Context(), item)
	})
	if !ok {
		// Streaming lazy execution declined (for example, sorted or aggregated
		// match, or a non-match op), but SelectQueryRead already confirmed lazy
		// index execution is eligible. Let the buffered path use lazy indexes
		// instead of forcing a full materialized graph load.
		return query.Response{}, false, false, nil
	}
	if !stream.started && errors.Is(err, query.ErrIndexUnavailable) {
		if !errors.Is(err, query.ErrMaterializedFallback) {
			s.Store.MarkQueryIndexUnavailable(tenantID, version)
		}
		return query.Response{}, false, true, nil
	}
	return response, true, true, err
}

type queryStreamWriter struct {
	w           http.ResponseWriter
	lifetime    time.Duration
	encoder     *json.Encoder
	flusher     *streamFlusher
	started     bool
	writeFailed bool
}

func (s *queryStreamWriter) write(ctx context.Context, item any) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !s.started {
		s.w.Header().Set("Content-Type", "application/x-ndjson")
		s.flusher = newBufferedStreamFlusherWithLifetime(s.w, s.lifetime)
		s.encoder = json.NewEncoder(s.flusher.writer())
		s.started = true
	}
	if err := s.flusher.beforeWrite(); err != nil {
		s.writeFailed = true
		return err
	}
	err := s.encoder.Encode(item)
	if err == nil {
		err = s.flusher.afterWrite()
	}
	s.writeFailed = err != nil
	return err
}

func (s *queryStreamWriter) release() {
	if s.flusher != nil {
		s.flusher.clearDeadline()
		s.flusher.release()
		s.flusher = nil
	}
}

func (s *queryStreamWriter) finish() error {
	if s.started && !s.writeFailed && s.flusher != nil {
		err := s.flusher.finish()
		s.flusher.release()
		s.flusher = nil
		if err != nil {
			s.writeFailed = true
			return err
		}
		return nil
	}
	s.release()
	return nil
}

func (s *queryStreamWriter) finishError(err error) {
	defer s.release()
	if !s.started {
		writeQueryError(s.w, err)
		return
	}
	// A partial JSON write cannot be repaired. A query timeout can still use the connection.
	if s.writeFailed {
		panic(http.ErrAbortHandler)
	}
	if err := encodeStreamError(s.w, s.encoder, s.flusher, queryStreamError(err)); err != nil {
		panic(http.ErrAbortHandler)
	}
}

func encodeStreamItem(ctx context.Context, encoder *json.Encoder, item any, flusher *streamFlusher) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if flusher != nil {
		if err := flusher.beforeWrite(); err != nil {
			return err
		}
	}
	if err := encoder.Encode(item); err != nil {
		return err
	}
	if flusher != nil {
		if err := flusher.afterWrite(); err != nil {
			return err
		}
	}
	return ctx.Err()
}

const (
	streamChunkWriteDeadline = 2 * time.Minute
	streamMaxLifetime        = 30 * time.Minute
)

var streamBufWriterPool = sync.Pool{
	New: func() any {
		return bufio.NewWriterSize(io.Discard, 16<<10)
	},
}

type streamFlusher struct {
	w          http.ResponseWriter
	buf        *bufio.Writer
	controller *http.ResponseController
	streamEnd  time.Time
	deadline   time.Time
	pending    int
}

func newStreamFlusher(w http.ResponseWriter) *streamFlusher {
	return newStreamFlusherWithLifetime(w, streamMaxLifetime)
}

func newStreamFlusherWithLifetime(w http.ResponseWriter, lifetime time.Duration) *streamFlusher {
	if lifetime <= 0 {
		lifetime = streamMaxLifetime
	}
	return &streamFlusher{
		w:          w,
		controller: http.NewResponseController(w),
		streamEnd:  time.Now().Add(lifetime),
		pending:    streamFlushEvery - 1,
	}
}

func newBufferedStreamFlusher(w http.ResponseWriter) *streamFlusher {
	return newBufferedStreamFlusherWithLifetime(w, streamMaxLifetime)
}

func newBufferedStreamFlusherWithLifetime(w http.ResponseWriter, lifetime time.Duration) *streamFlusher {
	bw := streamBufWriterPool.Get().(*bufio.Writer)
	bw.Reset(w)
	f := newStreamFlusherWithLifetime(w, lifetime)
	f.buf = bw
	return f
}

func (s *Server) newBufferedStreamFlusher(w http.ResponseWriter) *streamFlusher {
	return newBufferedStreamFlusherWithLifetime(w, s.streamLifetime())
}

func (f *streamFlusher) writer() io.Writer {
	if f != nil && f.buf != nil {
		return f.buf
	}
	return f.w
}

func (f *streamFlusher) release() {
	if f == nil || f.buf == nil {
		return
	}
	f.buf.Reset(io.Discard)
	streamBufWriterPool.Put(f.buf)
	f.buf = nil
}

func (f *streamFlusher) beforeWrite() error {
	now := time.Now()
	if !now.Before(f.streamEnd) {
		return context.DeadlineExceeded
	}
	if f.deadline.IsZero() || now.Add(streamChunkWriteDeadline/2).After(f.deadline) {
		deadline := now.Add(streamChunkWriteDeadline)
		if deadline.After(f.streamEnd) {
			deadline = f.streamEnd
		}
		if err := f.controller.SetWriteDeadline(deadline); err != nil && !errors.Is(err, http.ErrNotSupported) {
			return err
		}
		f.deadline = deadline
	}
	return nil
}

func (f *streamFlusher) afterWrite() error {
	f.pending++
	if f.pending < streamFlushEvery {
		return nil
	}
	f.pending = 0
	if err := f.beforeWrite(); err != nil {
		return err
	}
	if f.buf != nil {
		if err := f.buf.Flush(); err != nil {
			return err
		}
	}
	if err := f.controller.Flush(); err != nil && !errors.Is(err, http.ErrNotSupported) {
		return err
	}
	return nil
}

func (f *streamFlusher) clearDeadline() {
	if f == nil || f.deadline.IsZero() {
		return
	}
	_ = f.controller.SetWriteDeadline(time.Time{})
	f.deadline = time.Time{}
}

func (f *streamFlusher) finish() error {
	if f == nil {
		return nil
	}
	var flushErr error
	if f.buf != nil && f.buf.Buffered() > 0 {
		if err := f.beforeWrite(); err != nil {
			flushErr = err
		} else {
			flushErr = f.buf.Flush()
		}
	}
	f.clearDeadline()
	return flushErr
}

func (s *Server) listQueryTemplates(w http.ResponseWriter, r *http.Request) {
	tenantID, ok := tenantFromRequest(w, r)
	if !ok {
		return
	}
	release, ok := s.enterRead(w, r, tenantID)
	if !ok {
		return
	}
	defer release()
	items, err := s.Store.ListSavedQueries(r.Context(), tenantID)
	if err != nil {
		writeStorageError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"queries": items})
}

func (s *Server) saveQueryTemplate(w http.ResponseWriter, r *http.Request) {
	if !s.writeAllowed() {
		writeError(w, http.StatusMethodNotAllowed, "saved query updates are disabled in reader mode")
		return
	}
	tenantID, ok := tenantFromRequest(w, r)
	if !ok {
		return
	}
	release, _, slotErr := s.acquireWriteSlot(w, r, tenantID)
	if slotErr != nil {
		return
	}
	defer release()
	var saved storage.SavedQuery
	if !decodeJSONBody(w, r, &saved, s.maxQueryBodyBytes()) {
		return
	}
	saved, err := s.Store.SaveQuery(r.Context(), tenantID, saved)
	if err != nil {
		writeStorageError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, saved)
}

func (s *Server) runQueryTemplate(w http.ResponseWriter, r *http.Request) {
	tenantID, ok := tenantFromRequest(w, r)
	if !ok {
		return
	}
	name, err := queryTemplateNameFromPath(r)
	if err != nil || name == "" {
		writeError(w, http.StatusBadRequest, "template path must be /v1/query/templates/{name}/run")
		return
	}
	saved, err := s.Store.GetSavedQuery(r.Context(), tenantID, name)
	if err != nil {
		writeStorageError(w, err)
		return
	}
	if isAPITracing(r.Context()) {
		setAPITraceAttributes(r.Context(), queryRequestTraceAttributes(saved.Request)...)
	}
	start := time.Now()
	if err := query.ValidateRequest(saved.Request); err != nil {
		s.observeQuery(r.Context(), tenantID, saved.Request, query.Response{}, err, time.Since(start))
		writeQueryError(w, err)
		return
	}
	ctx, queryID, finish := s.QueryRegistry.Start(r.Context(), tenantID, saved.Request, "POST /v1/query/templates/{name}/run", r.RemoteAddr)
	defer finish()
	w.Header().Set("X-GraphDB-Query-ID", queryID)
	r = r.WithContext(ctx)
	response, err := s.executeValidatedQuery(r, tenantID, saved.Request)
	s.observeQuery(r.Context(), tenantID, saved.Request, response, err, time.Since(start))
	if err != nil {
		writeQueryError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, response)
}

func queryTemplateNameFromPath(r *http.Request) (string, error) {
	const prefix = "/v1/query/templates/"
	const suffix = "/run"
	escaped := r.URL.EscapedPath()
	if !strings.HasPrefix(escaped, prefix) || !strings.HasSuffix(escaped, suffix) {
		return "", nil
	}
	rawName := strings.TrimSuffix(strings.TrimPrefix(escaped, prefix), suffix)
	if rawName == "" {
		return "", nil
	}
	return url.PathUnescape(rawName)
}

func (s *Server) executeValidatedQuery(r *http.Request, tenantID string, request query.Request) (query.Response, error) {
	ctx, cancel := queryRequestContext(r.Context(), request)
	defer cancel()
	r = r.WithContext(storage.WithQueryReadMemo(ctx))
	release, err := s.acquireQuery(r.Context(), tenantID)
	if err != nil {
		return query.Response{}, normalizeQueryExecutionError(ctx, err)
	}
	defer release()
	response, err := s.executeQueryAdmitted(r, tenantID, request)
	return response, normalizeQueryExecutionError(ctx, err)
}

func (s *Server) executeQueryAdmitted(r *http.Request, tenantID string, request query.Request) (query.Response, error) {
	target, err := s.readTarget(r, tenantID, queryReadFreshness(request))
	if err != nil {
		return query.Response{}, err
	}
	return s.executeQueryAdmittedWithTarget(r, tenantID, request, target, false)
}

func (s *Server) executeQueryAdmittedWithTarget(r *http.Request, tenantID string, request query.Request, target readTarget, skipLazy bool) (response query.Response, err error) {
	ctx, span := startAPIPhase(r.Context(), "execute_query")
	if span != nil {
		span.SetAttributes(append([]attribute.KeyValue{
			attribute.String("graphdb.tenant", tenantID),
		}, queryRequestTraceAttributes(request)...)...)
		r = r.WithContext(ctx)
		defer func() {
			span.SetAttributes(queryResponseTraceAttributes(response)...)
			endHTTPSpan(span, err)
		}()
	}
	setEffectiveQueryFreshnessTraceAttributes(ctx, span, target)
	useCachedGraph := s.cachedMaterializedQueryAvailable(tenantID, target)
	if !skipLazy {
		options, version, ok := s.Store.SelectQueryRead(r.Context(), tenantID, request, target.TargetVersion, target.ManifestVersion, useCachedGraph)
		if ok {
			if span != nil {
				span.SetAttributes(attribute.String("graphdb.query.execution_path", "lazy_index"))
			}
			g := graph.New()
			g.Version = version
			options.BorrowReadOnlyResults = true
			response, err = query.ExecuteContextWithOptions(r.Context(), g, request, options)
			if err == nil || !errors.Is(err, query.ErrIndexUnavailable) {
				return response, err
			}
			if !errors.Is(err, query.ErrMaterializedFallback) {
				s.Store.MarkQueryIndexUnavailable(tenantID, version)
			}
			if span != nil {
				span.SetAttributes(attribute.Bool("graphdb.query.lazy_fallback", true))
			}
		}
	}
	if span != nil {
		span.SetAttributes(
			attribute.String("graphdb.query.execution_path", "materialized_graph"),
			attribute.Bool("graphdb.query.materialized_cache_available", useCachedGraph),
		)
	}
	err = s.withReadOnlyGraphForRead(r.Context(), tenantID, target, func(g *graph.Graph, _ storage.Manifest) error {
		var executeErr error
		response, executeErr = query.ExecuteContextWithOptions(r.Context(), g, request, query.ExecuteOptions{
			BorrowReadOnlyResults: true,
		})
		return executeErr
	})
	return response, err
}

func (s *Server) cachedMaterializedQueryAvailable(tenantID string, target readTarget) bool {
	if s.Mode != "all" || s.Cache == nil {
		return false
	}
	version, ok := s.Cache.CachedVersion(tenantID)
	return ok && target.requiresVersion(version)
}

func queryRequestContext(parent context.Context, request query.Request) (context.Context, context.CancelFunc) {
	if request.TimeoutMS <= 0 {
		return parent, func() {}
	}
	return context.WithTimeout(parent, time.Duration(request.TimeoutMS)*time.Millisecond)
}

func normalizeQueryExecutionError(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	return err
}

func (s *Server) acquireQuery(ctx context.Context, tenantID string) (func(), error) {
	acquireCtx, span := startAPIPhase(ctx, "query_admission.acquire")
	if span != nil {
		span.SetAttributes(attribute.String("graphdb.tenant", tenantID))
	}
	start := time.Now()
	release, err := s.Admission.Acquire(acquireCtx, tenantID)
	waited := time.Since(start)
	if span != nil {
		result := "accepted"
		if err != nil {
			result = "rejected"
		}
		span.SetAttributes(
			attribute.String("graphdb.query_admission.result", result),
			attribute.Int64("graphdb.query_admission.wait_ms", waited.Milliseconds()),
		)
	}
	endHTTPSpan(span, err)
	return release, err
}

func queryReadFreshness(request query.Request) readFreshness {
	return readFreshness{MinVersion: request.MinVersion, AllowStale: request.AllowStale}
}

func writeQueryError(w http.ResponseWriter, err error) {
	if writeReaderNotFresh(w, err) {
		return
	}
	status, response := queryErrorResponse(err)
	if status == http.StatusTooManyRequests && w.Header().Get("Retry-After") == "" {
		w.Header().Set("Retry-After", "1")
	}
	writeJSON(w, status, response)
}

func queryStreamError(err error) StreamErrorResponse {
	_, response := queryErrorResponse(err)
	return streamErrorResponse(response)
}

func queryErrorResponse(err error) (int, ErrorResponse) {
	if freshness, ok := asReaderNotFresh(err); ok {
		return http.StatusServiceUnavailable, buildErrorResponse(ErrorCodeReaderNotFresh, err.Error(), true, freshness.detail())
	}
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return http.StatusGatewayTimeout, errorResponseFor(http.StatusGatewayTimeout, err, "", nil)
	case errors.Is(err, context.Canceled):
		return statusClientClosedRequest, errorResponseFor(statusClientClosedRequest, err, "", nil)
	case errors.Is(err, query.ErrInvalid):
		return http.StatusUnprocessableEntity, errorResponseFor(http.StatusUnprocessableEntity, err, "", nil)
	case errors.Is(err, query.ErrLimitExceeded), errors.Is(err, storage.ErrReaderLoadBusy):
		return http.StatusTooManyRequests, errorResponseFor(http.StatusTooManyRequests, err, "", nil)
	}
	response := errorResponseFor(http.StatusInternalServerError, err, "", nil)
	if response.Code == ErrorCodeInternal {
		response = buildErrorResponse(ErrorCodeInternal, "internal storage error", false, nil)
	}
	return storageErrorStatus(response.Code), response
}

func (s *Server) observeQuery(ctx context.Context, tenantID string, request query.Request, response query.Response, err error, duration time.Duration) {
	status := "ok"
	if err != nil {
		status = "error"
	}
	op := request.Op
	if op == "profile" || op == "explain" {
		op = request.TargetOp
	}
	if op == "" {
		op = "unknown"
	}
	obs := s.obs()
	threshold := obs.SlowQueryThreshold
	slow := threshold > 0 && duration >= threshold
	obs.Metrics.RecordQuery(tenantID, op, status, duration, slow)
	if response.Version > 0 {
		s.recordReaderVisible(tenantID, response.Version)
	}
	if !obs.Logger.Enabled() {
		return
	}
	errMsg := ""
	if err != nil {
		errMsg = err.Error()
	}
	obs.Logger.LogQueryCompleted(
		ctx,
		slow,
		tenantID,
		op,
		status,
		float64(duration.Microseconds())/1000,
		response.Version,
		response.Stats.Scanned,
		response.Stats.Visited,
		response.Stats.Returned,
		response.Stats.Cost,
		response.Stats.Truncated,
		errMsg,
	)
}

func encodeStreamError(w http.ResponseWriter, encoder *json.Encoder, flusher *streamFlusher, item any) error {
	controller := http.NewResponseController(w)
	if err := controller.SetWriteDeadline(time.Now().Add(streamChunkWriteDeadline)); err != nil && !errors.Is(err, http.ErrNotSupported) {
		return err
	}
	if err := encoder.Encode(item); err != nil {
		return err
	}
	if flusher != nil && flusher.buf != nil {
		if err := flusher.buf.Flush(); err != nil {
			return err
		}
	}
	if err := controller.Flush(); err != nil && !errors.Is(err, http.ErrNotSupported) {
		return err
	}
	_ = controller.SetWriteDeadline(time.Time{})
	return nil
}
