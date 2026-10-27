package storage

import (
	"context"
	"time"

	"go.opentelemetry.io/otel/attribute"
)

// A local GC batch stops at its first missing candidate page. Enumeration runs
// outside the tenant lock, then the next batch revalidates current roots and
// pinned readers before deleting anything from that page.
type gcListingRequest struct {
	prefix string
	after  string
	limit  int
}

func (s *TenantStore) prefetchGCListing(ctx context.Context, tenantID string, options GCOptions, request *gcListingRequest) (err error) {
	ctx, span := startStorageSpan(ctx, "graphdb.storage.gc.list_candidates",
		tenantTraceAttr(tenantID),
		attribute.Int("graphdb.gc.list.limit", request.limit),
		attribute.Bool("graphdb.gc.list.cursor_present", request.after != ""),
	)
	defer func() { endStorageSpan(span, err) }()
	started := time.Now()
	defer s.recordMaintenance("gc_list", started)
	// Preserve tenant lifecycle exclusion during enumeration without holding
	// the mutation lock. Restore/purge must not replace the directory mid-page.
	release, err := s.lockGCReadViews(ctx, tenantID)
	if err != nil {
		return err
	}
	defer release()
	ctx = context.WithValue(ctx, fileListBeforeKey{}, options.listBefore)
	page := gcListing{after: request.after, limit: request.limit}
	page.items, page.next, err = listObjectPage(ctx, s.Objects, request.prefix, request.after, request.limit)
	if err != nil {
		return err
	}
	options.listings[request.prefix] = page
	span.SetAttributes(
		attribute.Int("graphdb.gc.list.candidates", len(page.items)),
		attribute.Bool("graphdb.gc.list.has_more", page.next != ""),
	)
	return nil
}
