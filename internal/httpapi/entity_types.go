package httpapi

import (
	"context"
	"net/http"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
	"gitlab.jiagouyun.com/guance/graphdb/internal/storage"

	"go.opentelemetry.io/otel/attribute"
)

func (s *Server) entityTypes(w http.ResponseWriter, r *http.Request) {
	s.listEntityTypes(w, r, "entity_types")
}

func (s *Server) listEntityTypes(w http.ResponseWriter, r *http.Request, responseField string) {
	tenantID, ok := tenantFromRequest(w, r)
	if !ok {
		return
	}
	release, ok := s.enterRead(w, r, tenantID)
	if !ok {
		return
	}
	defer release()
	freshness, err := parseReadFreshness(r, readFreshness{})
	if err != nil {
		writeReadError(w, err)
		return
	}
	items, manifest, err := s.loadCITypeCatalogForRead(r.Context(), tenantID, freshness)
	if err != nil {
		writeReadError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"version": manifest.Version, responseField: items})
}

func (s *Server) loadCITypeCatalogForRead(ctx context.Context, tenantID string, freshness readFreshness) (items []graph.EntityType, manifest storage.Manifest, err error) {
	requireFresh := !freshness.AllowStale || freshness.MinVersion > 0
	ctx, span := startAPIPhase(ctx, "load_ci_type_catalog",
		attribute.String("graphdb.tenant", tenantID),
		attribute.Int64("graphdb.read.target_version", freshness.MinVersion),
		attribute.Bool("graphdb.read.allow_stale", freshness.AllowStale),
		attribute.Bool("graphdb.ci_type_catalog.best_effort", !requireFresh),
	)
	defer func() {
		if span == nil {
			return
		}
		span.SetAttributes(
			attribute.Int64("graphdb.read.visible_version", manifest.Version),
			attribute.Int("graphdb.ci_type_catalog.returned", len(items)),
		)
		endHTTPSpan(span, err)
	}()

	loadCtx := ctx
	cancel := func() {}
	catchupStart := time.Time{}
	if requireFresh {
		loadCtx, cancel = context.WithTimeout(ctx, s.readerCatchupTimeout())
		catchupStart = time.Now()
	}
	defer cancel()
	items, manifest, err = s.Store.ListCITypesForRead(loadCtx, tenantID, freshness.MinVersion, freshness.AllowStale)
	if err != nil {
		if requireFresh {
			s.recordReaderCatchup(tenantID, "error", catchupStart)
		}
		return nil, manifest, err
	}
	if freshness.MinVersion > 0 && manifest.Version < freshness.MinVersion {
		s.recordReaderCatchup(tenantID, "version_lag", catchupStart)
		return nil, manifest, s.readerNotFresh(tenantID, manifest.Version, freshness.MinVersion, "version_lag", nil)
	}
	if requireFresh {
		s.recordReaderCatchup(tenantID, "ok", catchupStart)
	}
	s.recordReaderVisible(tenantID, manifest.Version)
	return items, manifest, nil
}
