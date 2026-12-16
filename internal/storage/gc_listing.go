package storage

import (
	"context"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
)

const gcSnapshotFirstPage = 16

// A GC batch stops at its first missing candidate page. Enumeration runs
// outside the tenant lock, then the next batch revalidates current roots and
// pinned readers before deleting anything from that page.
type gcListingRequest struct {
	prefix string
	after  string
	limit  int
}

func (o GCOptions) candidateListingContext(ctx context.Context) context.Context {
	return ctx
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
	// the mutation lock. Restore/purge must not replace the tenant mid-page.
	release, err := s.lockGCReadViews(ctx, tenantID)
	if err != nil {
		return err
	}
	defer release()
	page := gcListing{after: request.after, limit: request.limit}
	listCtx := options.candidateListingContext(ctx)
	if request.prefix == s.snapshotPrefix(tenantID) {
		// Retention needs enough real snapshot anchors to make progress. Other
		// files in a page do not count towards the retention lookahead, and
		// listBefore filtering MUST happen inside the loop while preserving the
		// sharded/ boundary (clearing page.next) so GC never livelocks.
		after := request.after
		for {
			var items []ObjectInfo
			limit := request.limit
			if options.remoteCandidates && after == "" && limit > gcSnapshotFirstPage {
				limit = gcSnapshotFirstPage
			}
			items, page.next, err = listObjectPage(listCtx, s.Objects, request.prefix, after, limit)
			reachedSharded := false
			for _, item := range items {
				if strings.HasPrefix(item.Key, request.prefix+"sharded/") {
					page.items = append(page.items, item)
					reachedSharded = true
					page.next = ""
					break
				}
				if _, ok := flatSnapshotVersion(request.prefix, item.Key); ok {
					if !options.listBefore.IsZero() && !item.LastModified.IsZero() && item.LastModified.After(options.listBefore) {
						continue
					}
					page.items = append(page.items, item)
				}
			}
			if err != nil || reachedSharded || page.next == "" || len(page.items) > max(1, options.KeepSnapshots) {
				break
			}
			after = page.next
		}
	} else {
		page.items, page.next, err = listObjectPage(listCtx, s.Objects, request.prefix, request.after, request.limit)
		if err == nil && !options.listBefore.IsZero() && len(page.items) > 0 {
			filtered := page.items[:0]
			for _, item := range page.items {
				if item.LastModified.IsZero() || !item.LastModified.After(options.listBefore) {
					filtered = append(filtered, item)
				}
			}
			clear(page.items[len(filtered):])
			page.items = filtered
		}
	}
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
