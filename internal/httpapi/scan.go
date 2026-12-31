package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"

	"github.com/SamuelSupe/graphdb/v2/internal/graph"
	"github.com/SamuelSupe/graphdb/v2/internal/storage"

	"go.opentelemetry.io/otel/attribute"
)

type streamResourceHeader struct {
	Stream   bool   `json:"stream"`
	Resource string `json:"resource"`
	TenantID string `json:"tenant_id"`
	Version  int64  `json:"version"`
}

type streamEntityItem struct {
	Entity any `json:"entity"`
}

type streamEdgeItem struct {
	Edge graph.Edge `json:"edge"`
}

type streamDoneItem struct {
	Done    bool  `json:"done"`
	Version int64 `json:"version"`
}

func (s *Server) listEntities(w http.ResponseWriter, r *http.Request) {
	tenantID, ok := tenantFromRequest(w, r)
	if !ok {
		return
	}
	release, ok := s.enterRead(w, r, tenantID)
	if !ok {
		return
	}
	defer release()
	target, err := s.readTarget(r, tenantID, readFreshness{})
	if err != nil {
		writeReadError(w, err)
		return
	}
	options := entityScanOptions(r)
	setAPITraceAttributes(r.Context(), attribute.String("graphdb.scan.kind", options.Kind),
		attribute.Int("graphdb.scan.requested_limit", options.Limit),
		attribute.Bool("graphdb.read.allow_stale", false))
	options.BorrowReadOnly = true
	enforceTarget := options.Cursor == "" || hasExplicitReadMinVersion(r)
	if enforceTarget {
		options.MinVersion = target.TargetVersion
	}
	result, err := s.listEntitiesPage(r.Context(), tenantID, options, target)
	if err != nil {
		writeReadError(w, err)
		return
	}
	if enforceTarget && !target.requiresVersion(result.Version) {
		writeReadError(w, s.readerNotFresh(tenantID, result.Version, target.TargetVersion, "version_lag", nil))
		return
	}
	s.recordReaderVisible(tenantID, result.Version)
	setAPITraceAttributes(r.Context(),
		attribute.Int64("graphdb.scan.version", result.Version),
		attribute.Int("graphdb.scan.returned", len(result.Entities)),
		attribute.Bool("graphdb.scan.next_cursor_present", result.NextCursor != ""),
		attribute.Bool("graphdb.scan.indexed_read", result.IndexedRead),
	)
	_, encodeSpan := startAPIPhase(r.Context(), "encode_response",
		attribute.Int64("graphdb.scan.version", result.Version),
		attribute.Int("graphdb.scan.returned", len(result.Entities)),
		attribute.Bool("graphdb.scan.next_cursor_present", result.NextCursor != ""),
		attribute.Bool("graphdb.scan.indexed_read", result.IndexedRead),
	)
	writeJSON(w, http.StatusOK, result)
	endHTTPSpan(encodeSpan, nil)
}

func (s *Server) streamEntities(w http.ResponseWriter, r *http.Request) {
	tenantID, ok := tenantFromRequest(w, r)
	if !ok {
		return
	}
	release, ok := s.enterRead(w, r, tenantID)
	if !ok {
		return
	}
	defer release()
	target, err := s.readTarget(r, tenantID, readFreshness{})
	if err != nil {
		writeReadError(w, err)
		return
	}
	options := entityScanOptions(r)
	options.BorrowReadOnly = true
	enforceTarget := options.Cursor == "" || hasExplicitReadMinVersion(r)
	if enforceTarget {
		options.MinVersion = target.TargetVersion
	}
	if options.Cursor == "" {
		if catalog, err := s.Store.CurrentScanCatalog(r.Context(), tenantID); err == nil && target.requiresVersion(catalog.Version) {
			s.recordReaderVisible(tenantID, catalog.Version)
			s.streamEntitiesFromCatalog(w, r, tenantID, catalog, options)
			return
		}
	}
	if !enforceTarget {
		options.MinVersion = 0
	}
	options.Limit = scanStreamPageSize
	result, err := s.listEntitiesPage(r.Context(), tenantID, options, target)
	if err != nil {
		writeReadError(w, err)
		return
	}
	if enforceTarget && !target.requiresVersion(result.Version) {
		writeReadError(w, s.readerNotFresh(tenantID, result.Version, target.TargetVersion, "version_lag", nil))
		return
	}
	s.recordReaderVisible(tenantID, result.Version)
	streamScanPages(w, r, "entity", tenantID, result.Version, result.Entities, result.NextCursor,
		func(entity graph.Entity) any { return streamEntityItem{Entity: entity.JSONValue()} },
		func(cursor string) ([]graph.Entity, string, error) {
			options.Cursor = cursor
			page, err := s.listEntitiesPage(r.Context(), tenantID, options, target)
			return page.Entities, page.NextCursor, err
		},
	)
}

func streamScanPages[T any](
	w http.ResponseWriter,
	r *http.Request,
	resource string,
	tenantID string,
	version int64,
	firstItems []T,
	firstNext string,
	encodeItem func(T) any,
	nextPage func(cursor string) ([]T, string, error),
) {
	w.Header().Set("Content-Type", "application/x-ndjson")
	flusher := newBufferedStreamFlusher(w)
	defer flusher.release()
	defer flusher.clearDeadline()
	encoder := json.NewEncoder(flusher.writer())
	abortScanWrite(encodeStreamItem(r.Context(), encoder, streamResourceHeader{
		Stream: true, Resource: resource, TenantID: tenantID, Version: version,
	}, flusher))
	items, nextCursor := firstItems, firstNext
	for {
		for _, item := range items {
			abortScanWrite(encodeStreamItem(r.Context(), encoder, encodeItem(item), flusher))
		}
		if nextCursor == "" {
			abortScanWrite(encodeStreamItem(r.Context(), encoder, streamDoneItem{Done: true, Version: version}, flusher))
			abortScanWrite(flusher.finish())
			return
		}
		var err error
		items, nextCursor, err = nextPage(nextCursor)
		if err != nil {
			abortScanWrite(encodeStreamError(w, encoder, flusher, readStreamError(err)))
			return
		}
	}
}

func readStreamError(err error) StreamErrorResponse {
	if freshness, ok := asReaderNotFresh(err); ok {
		return streamErrorResponse(buildErrorResponse(ErrorCodeReaderNotFresh, err.Error(), true, freshness.detail()))
	}
	if errors.Is(err, context.Canceled) {
		return streamErrorResponse(errorResponseFor(statusClientClosedRequest, err, "", nil))
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return streamErrorResponse(errorResponseFor(http.StatusGatewayTimeout, err, "", nil))
	}
	if errors.Is(err, storage.ErrReaderLoadBusy) {
		return streamErrorResponse(buildErrorResponse(ErrorCodeTooManyRequests, err.Error(), true, nil))
	}
	response := errorResponseFor(http.StatusInternalServerError, err, "", nil)
	if response.Code == ErrorCodeInternal {
		response = buildErrorResponse(ErrorCodeInternal, "internal storage error", false, nil)
	}
	return streamErrorResponse(response)
}

func abortScanWrite(err error) {
	if err != nil {
		panic(http.ErrAbortHandler)
	}
}

func (s *Server) streamEntitiesFromCatalog(w http.ResponseWriter, r *http.Request, tenantID string, catalog storage.IndexCatalog, options storage.EntityScanOptions) {
	options.Limit = scanStreamPageSize
	result, err := s.Store.ListEntitiesFromCatalog(r.Context(), tenantID, catalog, options)
	if err != nil {
		writeReadError(w, err)
		return
	}
	streamScanPages(w, r, "entity", tenantID, catalog.Version, result.Entities, result.NextCursor,
		func(entity graph.Entity) any { return streamEntityItem{Entity: entity.JSONValue()} },
		func(cursor string) ([]graph.Entity, string, error) {
			options.Cursor = cursor
			page, err := s.Store.ListEntitiesFromCatalog(r.Context(), tenantID, catalog, options)
			return page.Entities, page.NextCursor, err
		},
	)
}

func (s *Server) listEdges(w http.ResponseWriter, r *http.Request) {
	tenantID, ok := tenantFromRequest(w, r)
	if !ok {
		return
	}
	release, ok := s.enterRead(w, r, tenantID)
	if !ok {
		return
	}
	defer release()
	target, err := s.readTarget(r, tenantID, readFreshness{})
	if err != nil {
		writeReadError(w, err)
		return
	}
	options := edgeScanOptions(r)
	enforceTarget := options.Cursor == "" || hasExplicitReadMinVersion(r)
	if enforceTarget {
		options.MinVersion = target.TargetVersion
	}
	result, err := s.listEdgesPage(r.Context(), tenantID, options, target)
	if err != nil {
		writeReadError(w, err)
		return
	}
	if enforceTarget && !target.requiresVersion(result.Version) {
		writeReadError(w, s.readerNotFresh(tenantID, result.Version, target.TargetVersion, "version_lag", nil))
		return
	}
	s.recordReaderVisible(tenantID, result.Version)
	writeJSON(w, http.StatusOK, result)
}

func (s *Server) streamEdges(w http.ResponseWriter, r *http.Request) {
	tenantID, ok := tenantFromRequest(w, r)
	if !ok {
		return
	}
	release, ok := s.enterRead(w, r, tenantID)
	if !ok {
		return
	}
	defer release()
	target, err := s.readTarget(r, tenantID, readFreshness{})
	if err != nil {
		writeReadError(w, err)
		return
	}
	options := edgeScanOptions(r)
	enforceTarget := options.Cursor == "" || hasExplicitReadMinVersion(r)
	if enforceTarget {
		options.MinVersion = target.TargetVersion
	}
	if options.Cursor == "" {
		if catalog, err := s.Store.CurrentScanCatalog(r.Context(), tenantID); err == nil && target.requiresVersion(catalog.Version) {
			s.recordReaderVisible(tenantID, catalog.Version)
			s.streamEdgesFromCatalog(w, r, tenantID, catalog, options)
			return
		}
	}
	if !enforceTarget {
		options.MinVersion = 0
	}
	options.Limit = scanStreamPageSize
	result, err := s.listEdgesPage(r.Context(), tenantID, options, target)
	if err != nil {
		writeReadError(w, err)
		return
	}
	if enforceTarget && !target.requiresVersion(result.Version) {
		writeReadError(w, s.readerNotFresh(tenantID, result.Version, target.TargetVersion, "version_lag", nil))
		return
	}
	s.recordReaderVisible(tenantID, result.Version)
	streamScanPages(w, r, "edge", tenantID, result.Version, result.Edges, result.NextCursor,
		func(edge graph.Edge) any { return streamEdgeItem{Edge: edge} },
		func(cursor string) ([]graph.Edge, string, error) {
			options.Cursor = cursor
			page, err := s.listEdgesPage(r.Context(), tenantID, options, target)
			return page.Edges, page.NextCursor, err
		},
	)
}

func (s *Server) streamEdgesFromCatalog(w http.ResponseWriter, r *http.Request, tenantID string, catalog storage.IndexCatalog, options storage.EdgeScanOptions) {
	options.Limit = scanStreamPageSize
	result, err := s.Store.ListEdgesFromCatalog(r.Context(), tenantID, catalog, options)
	if err != nil {
		writeReadError(w, err)
		return
	}
	streamScanPages(w, r, "edge", tenantID, catalog.Version, result.Edges, result.NextCursor,
		func(edge graph.Edge) any { return streamEdgeItem{Edge: edge} },
		func(cursor string) ([]graph.Edge, string, error) {
			options.Cursor = cursor
			page, err := s.Store.ListEdgesFromCatalog(r.Context(), tenantID, catalog, options)
			return page.Edges, page.NextCursor, err
		},
	)
}

func (s *Server) listEntitiesPage(ctx context.Context, tenantID string, options storage.EntityScanOptions, target readTarget) (result storage.EntityScanResult, err error) {
	binding, err := s.Store.ValidateScanCursor(ctx, tenantID, options.Cursor)
	if err != nil {
		return result, err
	}
	pinned := false
	defer func() {
		if err == nil && !pinned {
			result.NextCursor, err = binding.PinGeneration(result.NextCursor)
		}
	}()
	if options.Cursor == "" {
		var result storage.EntityScanResult
		var hasCatalogBinding bool
		used, err := s.withCachedScanGraph(ctx, tenantID, options.MinVersion, func(g *graph.Graph, manifest storage.Manifest, catalogBinding storage.ScanCursorBinding, hasBinding bool) error {
			var err error
			result, err = s.Cache.ListEntitiesFromReadView(ctx, tenantID, g, manifest, options)
			if err == nil && hasBinding {
				result.NextCursor, err = catalogBinding.Pin(result.NextCursor)
				hasCatalogBinding = true
			}
			return err
		})
		if used || err != nil {
			pinned = hasCatalogBinding
			return result, err
		}
	}
	indexedOptions := options
	indexedOptions.SkipGraphFallback = s.Cache != nil
	result, err = s.Store.ListEntities(ctx, tenantID, indexedOptions)
	if !errors.Is(err, storage.ErrGraphScanFallbackRequired) || s.Cache == nil {
		return result, err
	}
	target.TargetVersion = options.MinVersion
	err = s.withReadOnlyGraphForRead(ctx, tenantID, target, func(g *graph.Graph, manifest storage.Manifest) error {
		result, err = s.Cache.ListEntitiesFromReadView(ctx, tenantID, g, manifest, options)
		return err
	})
	return result, err
}

func (s *Server) listEdgesPage(ctx context.Context, tenantID string, options storage.EdgeScanOptions, target readTarget) (result storage.EdgeScanResult, err error) {
	binding, err := s.Store.ValidateScanCursor(ctx, tenantID, options.Cursor)
	if err != nil {
		return result, err
	}
	pinned := false
	defer func() {
		if err == nil && !pinned {
			result.NextCursor, err = binding.PinGeneration(result.NextCursor)
		}
	}()
	if options.Cursor == "" {
		var result storage.EdgeScanResult
		var hasCatalogBinding bool
		used, err := s.withCachedScanGraph(ctx, tenantID, options.MinVersion, func(g *graph.Graph, manifest storage.Manifest, catalogBinding storage.ScanCursorBinding, hasBinding bool) error {
			var err error
			result, err = storage.ListEdgesFromGraph(ctx, tenantID, g, manifest, options)
			if err == nil && hasBinding {
				result.NextCursor, err = catalogBinding.Pin(result.NextCursor)
				hasCatalogBinding = true
			}
			return err
		})
		if used || err != nil {
			pinned = hasCatalogBinding
			return result, err
		}
	}
	indexedOptions := options
	indexedOptions.SkipGraphFallback = s.Cache != nil
	result, err = s.Store.ListEdges(ctx, tenantID, indexedOptions)
	if !errors.Is(err, storage.ErrGraphScanFallbackRequired) || s.Cache == nil {
		return result, err
	}
	target.TargetVersion = options.MinVersion
	err = s.withReadOnlyGraphForRead(ctx, tenantID, target, func(g *graph.Graph, manifest storage.Manifest) error {
		result, err = storage.ListEdgesFromGraph(ctx, tenantID, g, manifest, options)
		return err
	})
	return result, err
}

func (s *Server) exportSnapshot(w http.ResponseWriter, r *http.Request) {
	tenantID, ok := tenantFromRequest(w, r)
	if !ok {
		return
	}
	release, ok := s.enterRead(w, r, tenantID)
	if !ok {
		return
	}
	defer release()
	target, err := s.readTarget(r, tenantID, readFreshness{})
	if err != nil {
		writeReadError(w, err)
		return
	}
	started := false
	err = s.withReadOnlyGraphForRead(r.Context(), tenantID, target, func(g *graph.Graph, manifest storage.Manifest) error {
		if err := r.Context().Err(); err != nil {
			return err
		}
		started = true
		return writeGraphSnapshotJSON(w, r.Context(), tenantID, manifest.Version, g)
	})
	if err != nil {
		if started {
			panic(http.ErrAbortHandler)
		}
		writeReadError(w, err)
	}
}

func (s *Server) streamSnapshot(w http.ResponseWriter, r *http.Request) {
	tenantID, ok := tenantFromRequest(w, r)
	if !ok {
		return
	}
	release, ok := s.enterRead(w, r, tenantID)
	if !ok {
		return
	}
	defer release()
	target, err := s.readTarget(r, tenantID, readFreshness{})
	if err != nil {
		writeReadError(w, err)
		return
	}
	if !parseBoolQuery(r, "inline") {
		if catalog, _, err := s.Store.CurrentShardedSnapshotCatalog(r.Context(), tenantID); err == nil {
			if target.requiresVersion(catalog.Version) {
				s.recordReaderVisible(tenantID, catalog.Version)
				s.streamSnapshotRefs(w, r, tenantID, catalog)
				return
			}
		}
	}
	if s.Mode == "all" && s.Cache != nil {
		used, err := s.Cache.WithCachedReadOnlyGraph(r.Context(), tenantID, target.TargetVersion, func(g *graph.Graph, manifest storage.Manifest) error {
			s.recordReaderVisible(tenantID, manifest.Version)
			s.streamGraphSnapshot(w, r, tenantID, g, manifest.Version)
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
	if catalog, err := s.Store.CurrentScanCatalog(r.Context(), tenantID); err == nil {
		if target.requiresVersion(catalog.Version) {
			s.recordReaderVisible(tenantID, catalog.Version)
			s.streamIndexedSnapshot(w, r, tenantID, catalog)
			return
		}
	}
	s.streamLoadedSnapshot(w, r, tenantID, target)
}

type streamSnapshotRefsHeader struct {
	Stream   string `json:"stream"`
	TenantID string `json:"tenant_id"`
	Version  int64  `json:"version"`
	Mode     string `json:"mode"`
	Sharded  bool   `json:"sharded"`
}

type streamSnapshotSchemaItem struct {
	Schema storage.SnapshotSchemaSpec `json:"schema"`
}

type streamEntityPageItem struct {
	EntityPage storage.SnapshotEntityPageSpec `json:"entity_page"`
}

type streamEdgeShardItem struct {
	EdgeShard storage.SnapshotEdgeShardSpec `json:"edge_shard"`
}

type streamSnapshotRefsDone struct {
	Done    bool   `json:"done"`
	Version int64  `json:"version"`
	Mode    string `json:"mode"`
	Sharded bool   `json:"sharded"`
}

type streamIndexedSnapshotHeader struct {
	Stream      string `json:"stream"`
	TenantID    string `json:"tenant_id"`
	Version     int64  `json:"version"`
	IndexedRead bool   `json:"indexed_read"`
}

type streamIndexedSnapshotDone struct {
	Done        bool  `json:"done"`
	Version     int64 `json:"version"`
	IndexedRead bool  `json:"indexed_read"`
}

func (s *Server) streamSnapshotRefs(w http.ResponseWriter, r *http.Request, tenantID string, catalog storage.ShardedSnapshotCatalog) {
	w.Header().Set("Content-Type", "application/x-ndjson")
	flusher := s.newBufferedStreamFlusher(w)
	defer flusher.release()
	defer flusher.clearDeadline()
	encoder := json.NewEncoder(flusher.writer())
	abortScanWrite(encodeStreamItem(r.Context(), encoder, streamSnapshotRefsHeader{
		Stream: "snapshot", TenantID: tenantID, Version: catalog.Version, Mode: "refs", Sharded: true,
	}, flusher))
	abortScanWrite(encodeStreamItem(r.Context(), encoder, streamSnapshotSchemaItem{Schema: catalog.Schema}, flusher))
	for _, page := range catalog.EntityPages {
		abortScanWrite(encodeStreamItem(r.Context(), encoder, streamEntityPageItem{EntityPage: page}, flusher))
	}
	for _, shard := range catalog.EdgeShards {
		abortScanWrite(encodeStreamItem(r.Context(), encoder, streamEdgeShardItem{EdgeShard: shard}, flusher))
	}
	abortScanWrite(encodeStreamItem(r.Context(), encoder, streamSnapshotRefsDone{
		Done: true, Version: catalog.Version, Mode: "refs", Sharded: true,
	}, flusher))
	abortScanWrite(flusher.finish())
}

func (s *Server) streamIndexedSnapshot(w http.ResponseWriter, r *http.Request, tenantID string, catalog storage.IndexCatalog) {
	w.Header().Set("Content-Type", "application/x-ndjson")
	flusher := s.newBufferedStreamFlusher(w)
	defer flusher.release()
	defer flusher.clearDeadline()
	encoder := json.NewEncoder(flusher.writer())
	abortScanWrite(encodeStreamItem(r.Context(), encoder, streamIndexedSnapshotHeader{
		Stream: "snapshot", TenantID: tenantID, Version: catalog.Version, IndexedRead: true,
	}, flusher))
	if schemaGraph, _, err := s.Store.ReadCurrentSchema(r.Context(), tenantID); err == nil && schemaGraph != nil {
		for _, ciType := range schemaGraph.ListCITypes() {
			abortScanWrite(encodeStreamItem(r.Context(), encoder, streamCITypeItem{CIType: ciType}, flusher))
		}
		for _, relType := range schemaGraph.ListRelationTypes() {
			abortScanWrite(encodeStreamItem(r.Context(), encoder, streamRelationTypeItem{RelationType: relType}, flusher))
		}
	} else if err != nil && !errors.Is(err, storage.ErrNotFound) {
		abortScanWrite(encodeStreamError(w, encoder, flusher, readStreamError(err)))
		return
	}
	entityOptions := storage.EntityScanOptions{Limit: scanStreamPageSize}
	for {
		result, err := s.Store.ListEntitiesFromCatalog(r.Context(), tenantID, catalog, entityOptions)
		if err != nil {
			abortScanWrite(encodeStreamError(w, encoder, flusher, readStreamError(err)))
			return
		}
		for _, entity := range result.Entities {
			abortScanWrite(encodeStreamItem(r.Context(), encoder, streamEntityItem{Entity: entity.JSONValue()}, flusher))
		}
		if result.NextCursor == "" {
			break
		}
		entityOptions.Cursor = result.NextCursor
	}
	edgeOptions := storage.EdgeScanOptions{Limit: scanStreamPageSize}
	for {
		result, err := s.Store.ListEdgesFromCatalog(r.Context(), tenantID, catalog, edgeOptions)
		if err != nil {
			abortScanWrite(encodeStreamError(w, encoder, flusher, readStreamError(err)))
			return
		}
		for _, edge := range result.Edges {
			abortScanWrite(encodeStreamItem(r.Context(), encoder, streamEdgeItem{Edge: edge}, flusher))
		}
		if result.NextCursor == "" {
			break
		}
		edgeOptions.Cursor = result.NextCursor
	}
	abortScanWrite(encodeStreamItem(r.Context(), encoder, streamIndexedSnapshotDone{
		Done: true, Version: catalog.Version, IndexedRead: true,
	}, flusher))
	abortScanWrite(flusher.finish())
}

func (s *Server) streamLoadedSnapshot(w http.ResponseWriter, r *http.Request, tenantID string, target readTarget) {
	err := s.withReadOnlyGraphForRead(r.Context(), tenantID, target, func(g *graph.Graph, manifest storage.Manifest) error {
		s.streamGraphSnapshot(w, r, tenantID, g, manifest.Version)
		return nil
	})
	if err != nil {
		writeReadError(w, err)
	}
}

const scanStreamPageSize = 500

func entityScanOptions(r *http.Request) storage.EntityScanOptions {
	query := r.URL.Query()
	return storage.EntityScanOptions{
		Kind:   query.Get("kind"),
		Source: query.Get("source"),
		Shard:  firstQuery(query.Get("shard"), query.Get("entity_shard")),
		Limit:  parsePositiveInt(query.Get("limit")),
		Cursor: query.Get("cursor"),
	}
}

func edgeScanOptions(r *http.Request) storage.EdgeScanOptions {
	query := r.URL.Query()
	return storage.EdgeScanOptions{
		Type:      firstQuery(query.Get("type"), query.Get("relation_type")),
		From:      query.Get("from"),
		FromShard: firstQuery(query.Get("from_shard"), query.Get("shard")),
		Source:    query.Get("source"),
		Limit:     parsePositiveInt(query.Get("limit")),
		Cursor:    query.Get("cursor"),
	}
}

func parsePositiveInt(raw string) int {
	if raw == "" {
		return 0
	}
	value, err := strconv.Atoi(raw)
	if err != nil || value < 0 {
		return 0
	}
	return value
}

func firstQuery(values ...string) string {
	for _, value := range values {
		if value != "" {
			return value
		}
	}
	return ""
}

func parseBoolQuery(r *http.Request, key string) bool {
	value := r.URL.Query().Get(key)
	switch value {
	case "1", "true", "TRUE", "True", "yes", "on":
		return true
	default:
		return false
	}
}
