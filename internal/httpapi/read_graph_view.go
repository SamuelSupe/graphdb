package httpapi

import (
	"context"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
	"gitlab.jiagouyun.com/guance/graphdb/internal/storage"

	"go.opentelemetry.io/otel/attribute"
)

func (s *Server) withReadOnlyGraphForRead(ctx context.Context, tenantID string, target readTarget, fn func(*graph.Graph, storage.Manifest) error) (err error) {
	ctx, span := startAPIPhase(ctx, "read_graph_view")
	if span != nil {
		span.SetAttributes(
			attribute.String("graphdb.tenant", tenantID),
			attribute.Int64("graphdb.read.target_version", target.TargetVersion),
			attribute.Bool("graphdb.read.allow_stale", target.AllowStale),
			attribute.Bool("graphdb.reader_cache.configured", s.Cache != nil),
		)
		defer func() { endHTTPSpan(span, err) }()
	}

	if s.Cache == nil {
		var g *graph.Graph
		var manifest storage.Manifest
		g, manifest, err = s.loadGraphForRead(ctx, tenantID, target)
		if err != nil {
			return err
		}
		return fn(g, manifest)
	}
	loadCtx := ctx
	cancel := func() {}
	catchupStart := time.Time{}
	if target.TargetVersion > 0 {
		loadCtx, cancel = s.readGraphLoadContext(ctx, tenantID, target)
		catchupStart = time.Now()
	}
	defer cancel()
	var callbackErr error
	err = s.Cache.WithReadOnlyGraphAtLeast(loadCtx, tenantID, target.TargetVersion, func(g *graph.Graph, manifest storage.Manifest) error {
		cancel()
		if target.TargetVersion > 0 && manifest.Version < target.TargetVersion {
			s.recordReaderCatchup(tenantID, "version_lag", catchupStart)
			callbackErr = s.readerNotFresh(tenantID, manifest.Version, target.TargetVersion, "version_lag", nil)
			return nil
		}
		if target.TargetVersion > 0 {
			s.recordReaderCatchup(tenantID, "ok", catchupStart)
		}
		s.recordReaderVisible(tenantID, manifest.Version)
		callbackErr = fn(g, manifest)
		return nil
	})
	if err == nil {
		return callbackErr
	}
	if target.TargetVersion <= 0 || ctx.Err() != nil || !readCatchupFailed(loadCtx, err) {
		if target.TargetVersion > 0 {
			s.recordReaderCatchup(tenantID, "error", catchupStart)
		}
		return err
	}
	if ok, cacheErr := s.Cache.WithCachedReadOnlyGraphAtLeast(tenantID, target.TargetVersion, func(cached *graph.Graph, manifest storage.Manifest) error {
		s.recordReaderCatchup(tenantID, "ok", catchupStart)
		s.recordReaderVisible(tenantID, manifest.Version)
		return fn(cached, manifest)
	}); ok {
		return cacheErr
	}
	reason := readCatchupReason(loadCtx, err)
	s.recordReaderCatchup(tenantID, reason, catchupStart)
	visible := visibleVersionFromError(err, s.visibleVersion(tenantID, target))
	return s.readerNotFresh(tenantID, visible, target.TargetVersion, reason, err)
}
