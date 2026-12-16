package storage

import (
	"context"
	"errors"
	"sync"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

type queryReadMemoKey struct{}
type snapshotReadKey struct{}

// WithSnapshotReadMemo shares one full manifest for a snapshot stream.
// Both schema replay and sharded references need the body, so a 304 on
// the initial version probe would just add a round trip.
func WithSnapshotReadMemo(ctx context.Context) context.Context {
	return context.WithValue(WithQueryReadMemo(ctx), snapshotReadKey{}, true)
}

type queryReadMemo struct {
	store *TenantStore
	mu    sync.Mutex

	tenantID    string
	generation  uint64
	manifest    Manifest
	observed    *manifestObservation
	manifestErr error
	manifestSet bool
	catalog     IndexCatalog
	catalogErr  error
	catalogSet  bool
	catalogVer  int64
	reverse     ReverseIndexCatalog
	reverseErr  error
	reverseSet  bool
	reverseVer  int64
}

func WithQueryReadMemo(ctx context.Context) context.Context {
	if _, ok := ctx.Value(queryReadMemoKey{}).(*queryReadMemo); ok {
		return ctx
	}
	return context.WithValue(ctx, queryReadMemoKey{}, &queryReadMemo{})
}

func (s *TenantStore) QueryManifest(ctx context.Context, tenantID string) (manifest Manifest, err error) {
	ctx, span := startStorageSpan(ctx, "graphdb.query.execute.current_manifest", attribute.String("graphdb.tenant", tenantID))
	cached := false
	defer func() {
		setReadMemoSpanAttributes(span, cached, manifest.Version)
		endStorageSpan(span, err)
	}()
	memo, _ := ctx.Value(queryReadMemoKey{}).(*queryReadMemo)
	if memo == nil {
		version, versionErr := s.CurrentVersion(ctx, tenantID)
		return Manifest{TenantID: tenantID, Version: version}, versionErr
	}

	memo.mu.Lock()
	generation := memo.resetForTenant(s, tenantID)
	if memo.manifestSet {
		cached = true
		manifest, err = memo.manifest, memo.manifestErr
		memo.mu.Unlock()
		return
	}
	memo.mu.Unlock()
	head, loadErr := s.currentVersionProbe(ctx, tenantID)
	manifest, err = Manifest{TenantID: tenantID, Version: head.Version}, loadErr
	memo.mu.Lock()
	defer memo.mu.Unlock()
	if memo.store == s && memo.tenantID == tenantID && memo.generation == generation && cacheableMemoError(ctx, err) {
		if memo.manifestSet {
			cached = true
			return memo.manifest, memo.manifestErr
		}
		memo.manifest, memo.manifestErr, memo.manifestSet = manifest, err, true
		if err == nil && s.manifestVersions != nil && head.HeadCommitID != "" && head.DataHash != "" {
			// Keep the verified observation private. QueryManifest only
			// returns a version and must not expose these immutable slices.
			memo.observed = &head
		}
	}
	return
}

func (s *TenantStore) observedQueryHead(ctx context.Context, tenantID string, version int64) *manifestObservation {
	memo, _ := ctx.Value(queryReadMemoKey{}).(*queryReadMemo)
	if memo == nil {
		return nil
	}
	memo.mu.Lock()
	defer memo.mu.Unlock()
	if memo.store == s && memo.tenantID == tenantID && memo.observed != nil && memo.observed.Version == version &&
		memo.observed.generation == s.readGeneration(tenantID) {
		return memo.observed
	}
	return nil
}

// queryManifestBody supplies immutable object references to snapshot and delta
// readers. Only a complete, validated head from this request can replace a GET.
func (s *TenantStore) queryManifestBody(ctx context.Context, tenantID string) (Manifest, error) {
	memo, _ := ctx.Value(queryReadMemoKey{}).(*queryReadMemo)
	if memo == nil || s.manifestVersions == nil {
		return s.CurrentManifest(ctx, tenantID)
	}
	memo.mu.Lock()
	p := memo.observed
	same := memo.store == s && memo.tenantID == tenantID
	memo.mu.Unlock()
	if !same || !p.validFor(s, tenantID, s.readGeneration(tenantID)) {
		return s.CurrentManifest(ctx, tenantID)
	}
	if p.complete() {
		return cloneManifest(p.Manifest), ctx.Err()
	}

	// A 304 only confirmed the identity. Share the subsequent full GET
	// with a fallback load if it still belongs to exactly that read.
	m, meta, err := s.getManifest(ctx, tenantID)
	if err == nil && meta.Exists && meta.Key == p.meta.Key && meta.ETag == p.meta.ETag &&
		m.Version == p.Version && m.HeadCommitID == p.HeadCommitID && m.DataHash == p.DataHash &&
		p.generation == s.readGeneration(tenantID) {
		memo.mu.Lock()
		if memo.observed == p {
			memo.observed = &manifestObservation{Manifest: cloneManifest(m), meta: meta, generation: p.generation}
		}
		memo.mu.Unlock()
	}
	return m, err
}

func (s *TenantStore) QueryCatalog(ctx context.Context, tenantID string, expectedVersion int64) (IndexCatalog, error) {
	catalog, err := s.queryCatalogView(ctx, tenantID, expectedVersion)
	if _, shared := ctx.Value(queryReadMemoKey{}).(*queryReadMemo); shared {
		catalog = copyIndexCatalog(catalog)
	}
	return catalog, err
}

func (s *TenantStore) queryCatalogView(ctx context.Context, tenantID string, expectedVersion int64) (catalog IndexCatalog, err error) {
	ctx, span := startStorageSpan(ctx, "graphdb.query.execute.current_index_catalog",
		attribute.String("graphdb.tenant", tenantID),
		attribute.Int64("graphdb.index.expected_version", expectedVersion),
	)
	cached := false
	defer func() {
		setReadMemoSpanAttributes(span, cached, catalog.Version)
		if span != nil {
			span.SetAttributes(attribute.Bool("graphdb.index.catalog_available", err == nil))
		}
		spanErr := err
		if errors.Is(err, ErrNotFound) {
			spanErr = nil
		}
		endStorageSpan(span, spanErr)
	}()
	memo, _ := ctx.Value(queryReadMemoKey{}).(*queryReadMemo)
	if memo == nil {
		return s.GetIndexCatalogAtVersion(ctx, tenantID, expectedVersion)
	}

	memo.mu.Lock()
	generation := memo.resetForTenant(s, tenantID)
	if memo.catalogSet && (memo.catalogVer == expectedVersion || memo.catalogErr == nil && memo.catalog.Version == expectedVersion) {
		cached = true
		catalog, err = memo.catalog, memo.catalogErr
		memo.mu.Unlock()
		return
	}
	memo.mu.Unlock()
	if err := ValidateTenantID(tenantID); err != nil {
		return IndexCatalog{}, err
	}
	catalog, _, err = s.readIndexCatalog(ctx, tenantID, indexCatalogRead{borrow: true})
	memo.mu.Lock()
	defer memo.mu.Unlock()
	if memo.store == s && memo.tenantID == tenantID && memo.generation == generation && cacheableMemoError(ctx, err) {
		memo.catalog, memo.catalogErr, memo.catalogSet, memo.catalogVer = catalog, err, true, expectedVersion
	}
	return

}

func (s *TenantStore) QueryReverseCatalog(
	ctx context.Context,
	tenantID string,
	version int64,
) (catalog ReverseIndexCatalog, err error) {
	ctx, span := startStorageSpan(ctx, "graphdb.query.execute.current_reverse_index_catalog",
		attribute.String("graphdb.tenant", tenantID),
		attribute.Int64("graphdb.index.expected_version", version),
	)
	cached := false
	defer func() {
		setReadMemoSpanAttributes(span, cached, catalog.Version)
		spanErr := err
		if errors.Is(err, ErrNotFound) {
			spanErr = nil
		}
		endStorageSpan(span, spanErr)
	}()
	memo, _ := ctx.Value(queryReadMemoKey{}).(*queryReadMemo)
	if memo == nil {
		return s.GetReverseIndexCatalog(ctx, tenantID, version)
	}

	memo.mu.Lock()
	generation := memo.resetForTenant(s, tenantID)
	if memo.reverseSet && memo.reverseVer == version {
		cached = true
		catalog, err = memo.reverse, memo.reverseErr
		memo.mu.Unlock()
		return
	}
	memo.mu.Unlock()
	catalog, err = s.GetReverseIndexCatalog(ctx, tenantID, version)
	memo.mu.Lock()
	defer memo.mu.Unlock()
	if memo.store == s && memo.tenantID == tenantID && memo.generation == generation && cacheableMemoError(ctx, err) {
		memo.reverse, memo.reverseErr, memo.reverseSet, memo.reverseVer = catalog, err, true, version
	}
	return

}

func setReadMemoSpanAttributes(span trace.Span, cached bool, version int64) {
	if span == nil {
		return
	}
	span.SetAttributes(
		attribute.Bool("graphdb.read_memo.hit", cached),
		attribute.Int64("graphdb.read.version", version),
	)
}

func (m *queryReadMemo) resetForTenant(store *TenantStore, tenantID string) uint64 {
	// Independent S3 readers can lose their whole read view on restore.
	// Drop catalog references together with the corresponding head.
	var generation uint64
	if store.manifestVersions != nil {
		generation = store.readGeneration(tenantID)
	}
	if m.store == store && m.tenantID == tenantID && m.generation == generation {
		return generation
	}
	m.generation = generation
	m.store = store
	m.tenantID = tenantID
	m.manifest = Manifest{}
	m.observed = nil
	m.manifestErr = nil
	m.manifestSet = false
	m.catalog = IndexCatalog{}
	m.catalogErr = nil
	m.catalogSet = false
	m.catalogVer = 0
	m.reverse = ReverseIndexCatalog{}
	m.reverseErr = nil
	m.reverseSet = false
	m.reverseVer = 0
	return generation
}

func cacheableMemoError(ctx context.Context, err error) bool {
	return ctx.Err() == nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded)
}
