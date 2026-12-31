package httpapi

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/SamuelSupe/graphdb/v2/internal/graph"
	"github.com/SamuelSupe/graphdb/v2/internal/storage"
	"go.opentelemetry.io/otel/attribute"
)

const (
	headerReadMinVersion  = "X-GraphDB-Min-Version"
	headerReadAllowStale  = "X-GraphDB-Allow-Stale"
	defaultCatchupTimeout = 20 * time.Second
	defaultReadRetryAfter = time.Second
	unconstrainedVersion  = storage.UnconstrainedQueryVersion
)

type readFreshness struct {
	MinVersion int64
	AllowStale bool
}

type readTarget struct {
	ManifestVersion    int64
	TargetVersion      int64
	AllowStale         bool
	ExplicitMinVersion bool
}

type readerNotFreshError struct {
	VisibleVersion  int64
	RequiredVersion int64
	RetryAfter      time.Duration
	Reason          string
	Err             error
}

func (e *readerNotFreshError) Error() string {
	if e.RequiredVersion > 0 && e.VisibleVersion >= e.RequiredVersion {
		return fmt.Sprintf("reader not fresh: required version %d is not available in reader cache", e.RequiredVersion)
	}
	return fmt.Sprintf("reader not fresh: visible version %d is below required version %d", e.VisibleVersion, e.RequiredVersion)
}

func (e *readerNotFreshError) Unwrap() error {
	return e.Err
}

func (s *Server) readTarget(r *http.Request, tenantID string, body readFreshness) (target readTarget, err error) {
	ctx, span := startAPIPhase(r.Context(), "read_target")
	if span != nil {
		span.SetAttributes(
			attribute.String("graphdb.tenant", tenantID),
			attribute.Int64("graphdb.read.body_min_version", body.MinVersion),
			attribute.Bool("graphdb.read.body_allow_stale", body.AllowStale),
		)
	}
	r = r.WithContext(ctx)
	defer func() {
		if span != nil {
			span.SetAttributes(
				attribute.Int64("graphdb.read.manifest_version", target.ManifestVersion),
				attribute.Int64("graphdb.read.target_version", target.TargetVersion),
				attribute.Bool("graphdb.read.allow_stale", target.AllowStale),
			)
		}
		endHTTPSpan(span, err)
	}()

	freshness, err := parseReadFreshness(r, body)
	if err != nil {
		return readTarget{}, err
	}
	if freshness.AllowStale && freshness.MinVersion == 0 {
		return readTarget{ManifestVersion: unconstrainedVersion, AllowStale: true}, nil
	}
	manifest, err := s.Store.QueryManifest(r.Context(), tenantID)
	if err != nil {
		return readTarget{}, err
	}
	if freshness.MinVersion > manifest.Version {
		return readTarget{}, s.readerNotFresh(tenantID, manifest.Version, freshness.MinVersion, "manifest_behind", nil)
	}
	targetVersion := manifest.Version
	if freshness.AllowStale {
		targetVersion = freshness.MinVersion
	}
	return readTarget{ManifestVersion: manifest.Version, TargetVersion: targetVersion, AllowStale: freshness.AllowStale, ExplicitMinVersion: freshness.MinVersion > 0}, nil
}

func parseReadFreshness(r *http.Request, body readFreshness) (readFreshness, error) {
	freshness := body
	if raw := strings.TrimSpace(firstQuery(r.Header.Get(headerReadMinVersion), r.URL.Query().Get("min_version"))); raw != "" {
		value, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || value < 0 {
			return readFreshness{}, fmt.Errorf("%w: min_version must be a non-negative integer", storage.ErrInvalidArgument)
		}
		freshness.MinVersion = value
	}
	if raw := strings.TrimSpace(firstQuery(r.Header.Get(headerReadAllowStale), r.URL.Query().Get("allow_stale"))); raw != "" {
		value, err := parseReadBool(raw)
		if err != nil {
			return readFreshness{}, err
		}
		freshness.AllowStale = value
	}
	if freshness.MinVersion < 0 {
		return readFreshness{}, fmt.Errorf("%w: min_version must be a non-negative integer", storage.ErrInvalidArgument)
	}
	return freshness, nil
}

func hasExplicitReadMinVersion(r *http.Request) bool {
	return strings.TrimSpace(firstQuery(r.Header.Get(headerReadMinVersion), r.URL.Query().Get("min_version"))) != ""
}

func parseReadBool(raw string) (bool, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "1", "true", "yes", "y", "on":
		return true, nil
	case "0", "false", "no", "n", "off":
		return false, nil
	default:
		return false, fmt.Errorf("%w: allow_stale must be a boolean", storage.ErrInvalidArgument)
	}
}

func (target readTarget) requiresVersion(version int64) bool {
	return target.TargetVersion == 0 || version >= target.TargetVersion
}

func (s *Server) loadGraphForRead(ctx context.Context, tenantID string, target readTarget) (g *graph.Graph, manifest storage.Manifest, err error) {
	ctx, span := startAPIPhase(ctx, "load_graph")
	if span != nil {
		span.SetAttributes(
			attribute.String("graphdb.tenant", tenantID),
			attribute.Int64("graphdb.read.target_version", target.TargetVersion),
			attribute.Bool("graphdb.read.allow_stale", target.AllowStale),
			attribute.Bool("graphdb.reader_cache.configured", s.Cache != nil),
		)
		defer func() {
			span.SetAttributes(attribute.Int64("graphdb.read.visible_version", manifest.Version))
			endHTTPSpan(span, err)
		}()
	}

	loadCtx := ctx
	cancel := func() {}
	catchupStart := time.Time{}
	if target.TargetVersion > 0 {
		loadCtx, cancel = s.readGraphLoadContext(ctx, tenantID, target)
		catchupStart = time.Now()
	}
	defer cancel()
	g, manifest, err = s.loadGraphAtLeast(loadCtx, tenantID, target.TargetVersion)
	if err != nil {
		if target.TargetVersion > 0 && ctx.Err() == nil && readCatchupFailed(loadCtx, err) {
			if cached, cachedManifest, ok, cacheErr := s.cachedGraphAtLeast(tenantID, target.TargetVersion); cacheErr != nil {
				return nil, storage.Manifest{}, cacheErr
			} else if ok {
				s.recordReaderCatchup(tenantID, "ok", catchupStart)
				s.recordReaderVisible(tenantID, cachedManifest.Version)
				return cached, cachedManifest, nil
			}
			reason := readCatchupReason(loadCtx, err)
			s.recordReaderCatchup(tenantID, reason, catchupStart)
			visible := visibleVersionFromError(err, s.visibleVersion(tenantID, target))
			return nil, storage.Manifest{}, s.readerNotFresh(tenantID, visible, target.TargetVersion, reason, err)
		}
		if target.TargetVersion > 0 {
			s.recordReaderCatchup(tenantID, "error", catchupStart)
		}
		return nil, storage.Manifest{}, err
	}
	if target.TargetVersion > 0 && manifest.Version < target.TargetVersion {
		s.recordReaderCatchup(tenantID, "version_lag", catchupStart)
		return nil, storage.Manifest{}, s.readerNotFresh(tenantID, manifest.Version, target.TargetVersion, "version_lag", nil)
	}
	if target.TargetVersion > 0 {
		s.recordReaderCatchup(tenantID, "ok", catchupStart)
	}
	s.recordReaderVisible(tenantID, manifest.Version)
	return g, manifest, nil
}

func (s *Server) recordReaderCatchup(tenantID string, status string, start time.Time) {
	if start.IsZero() {
		return
	}
	s.obs().Metrics.RecordReaderCatchup(tenantID, status, time.Since(start))
}

func (s *Server) recordReaderVisible(tenantID string, version int64) {
	if version > 0 {
		obs := s.obs()
		obs.RegisterTenant(tenantID)
		obs.Metrics.RecordReaderVisibleVersion(tenantID, version)
	}
}

func readCatchupFailed(ctx context.Context, err error) bool {
	return (errors.Is(ctx.Err(), context.DeadlineExceeded) && errors.Is(err, context.DeadlineExceeded)) ||
		errors.Is(err, storage.ErrVersionBelowRequired) ||
		strings.Contains(err.Error(), "below required version")
}

func readCatchupReason(ctx context.Context, err error) string {
	if errors.Is(ctx.Err(), context.DeadlineExceeded) && errors.Is(err, context.DeadlineExceeded) {
		return "catchup_timeout"
	}
	if errors.Is(err, storage.ErrVersionBelowRequired) || strings.Contains(err.Error(), "below required version") {
		return "version_lag"
	}
	return "catchup_failed"
}

func visibleVersionFromError(err error, fallback int64) int64 {
	var versionErr *storage.VersionBelowRequiredError
	if errors.As(err, &versionErr) {
		return versionErr.VisibleVersion
	}
	var visible, required int64
	if _, scanErr := fmt.Sscanf(err.Error(), "loaded graph version %d is below required version %d", &visible, &required); scanErr == nil {
		return visible
	}
	return fallback
}

func (s *Server) visibleVersion(tenantID string, target readTarget) int64 {
	if s.Cache == nil {
		return 0
	}
	if cached, ok := s.Cache.CachedVersion(tenantID); ok {
		return cached
	}
	return 0
}

func (s *Server) cachedGraphAtLeast(tenantID string, minVersion int64) (*graph.Graph, storage.Manifest, bool, error) {
	if s.Cache == nil {
		return nil, storage.Manifest{}, false, nil
	}
	return s.Cache.CachedAtLeast(tenantID, minVersion)
}

func (s *Server) readerCatchupTimeout() time.Duration {
	if s.ReaderCatchupTimeout > 0 {
		return s.ReaderCatchupTimeout
	}
	return defaultCatchupTimeout
}

func (s *Server) readGraphLoadContext(ctx context.Context, tenantID string, target readTarget) (context.Context, context.CancelFunc) {
	if target.ExplicitMinVersion {
		return context.WithTimeout(ctx, s.readerCatchupTimeout())
	}
	if s.Cache != nil {
		if version, ok := s.Cache.CachedVersion(tenantID); ok && version < target.TargetVersion {
			return context.WithTimeout(ctx, s.readerCatchupTimeout())
		}
	}
	// A first load has no stale view to catch up. Its existing load admission,
	// LoadTimeout and request context bound materialization of the pinned version.
	return ctx, func() {}
}

func (s *Server) readerNotFresh(tenantID string, visible int64, required int64, reason string, err error) error {
	s.obs().Metrics.RecordReaderNotFresh(tenantID, reason)
	return &readerNotFreshError{
		VisibleVersion:  visible,
		RequiredVersion: required,
		RetryAfter:      defaultReadRetryAfter,
		Reason:          reason,
		Err:             err,
	}
}

func asReaderNotFresh(err error) (*readerNotFreshError, bool) {
	var target *readerNotFreshError
	if errors.As(err, &target) {
		return target, true
	}
	return nil, false
}

func writeReadError(w http.ResponseWriter, err error) {
	if writeReaderNotFresh(w, err) {
		return
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		writeRequestError(w, err)
		return
	}
	if errors.Is(err, storage.ErrReaderLoadBusy) {
		w.Header().Set("Retry-After", "1")
		writeErrorDetail(w, http.StatusTooManyRequests, ErrorCodeTooManyRequests, err.Error(), true, nil)
		return
	}
	writeStorageError(w, err)
}

func writeReaderNotFresh(w http.ResponseWriter, err error) bool {
	freshness, ok := asReaderNotFresh(err)
	if !ok {
		return false
	}
	w.Header().Set("Retry-After", strconv.FormatInt(retryAfterSeconds(freshness.RetryAfter), 10))
	writeErrorDetail(w, http.StatusServiceUnavailable, ErrorCodeReaderNotFresh, err.Error(), true, freshness.detail())
	return true
}

func (e *readerNotFreshError) detail() map[string]any {
	return map[string]any{
		"visible_version":  e.VisibleVersion,
		"required_version": e.RequiredVersion,
		"retry_after_ms":   e.RetryAfter.Milliseconds(),
		"reason":           e.Reason,
	}
}

// ReadFreshness combines a requested minimum graph version with optional stale
// reads. HTTP headers and URL parameters take precedence over body values.
type ReadFreshness = readFreshness

// ParseReadFreshness applies the public API's shared parsing and validation
// rules for freshness headers, URL parameters and JSON-body defaults.
func ParseReadFreshness(r *http.Request, body ReadFreshness) (ReadFreshness, error) {
	return parseReadFreshness(r, body)
}
