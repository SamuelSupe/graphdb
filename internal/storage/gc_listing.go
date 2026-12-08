package storage

import (
	"context"
	"errors"
	"fmt"
	"path"
	"strings"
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

// A candidate scan can reuse old directory names and exclude later writes.
// Reachability checks must see catalogs published after that scan began.
func (o GCOptions) candidateListingContext(ctx context.Context) context.Context {
	if !o.listBefore.IsZero() {
		ctx = context.WithValue(ctx, fileListBeforeKey{}, o.listBefore)
	}
	if o.candidateEnumeration != nil {
		return context.WithValue(ctx, gcEnumerationKey{}, o.candidateEnumeration)
	}
	if o.candidateDirectories != nil {
		return context.WithValue(ctx, fileListDirectoriesKey{}, o.candidateDirectories)
	}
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
	// the mutation lock. Restore/purge must not replace the directory mid-page.
	release, err := s.lockGCReadViews(ctx, tenantID)
	if err != nil {
		return err
	}
	defer release()
	var indexListing *gcIndexListing
	if options.orderedIndex && request.prefix == s.parquetVersionRootPrefix(tenantID) {
		catalog, catalogErr := s.GetIndexCatalog(ctx, tenantID)
		if catalogErr != nil && !errors.Is(catalogErr, ErrNotFound) {
			// Deliver catalog failure through the index cleanup phase, which
			// records it while still allowing independent retention to continue.
			options.listings[request.prefix] = gcListing{after: request.after, limit: request.limit, err: catalogErr}
			span.SetAttributes(attribute.Bool("graphdb.gc.list.catalog_unavailable", true))
			return nil
		}
		if errors.Is(catalogErr, ErrNotFound) {
			// No catalog can authorize index reclamation. In particular, never
			// feed an ordered cursor into the generic lexical listing fallback.
			options.listings[request.prefix] = gcListing{after: request.after, limit: request.limit}
			span.SetAttributes(attribute.Bool("graphdb.gc.list.catalog_missing", true))
			return nil
		}
		indexListing = &gcIndexListing{prefix: request.prefix, scope: path.Join(s.Prefix, "tenants"), beforeVersion: catalog.Version, dryRun: options.DryRun}
		// Only this candidate listing receives the private ordering/budget
		// marker. Reachability scans must keep their complete, lexical API.
		ctx = context.WithValue(ctx, gcIndexListingKey{}, indexListing)
	}
	page := gcListing{after: request.after, limit: request.limit}
	listCtx := options.candidateListingContext(ctx)
	if request.prefix == s.snapshotPrefix(tenantID) {
		// Retention needs enough real snapshot anchors to make progress. Other
		// files in a page do not count towards the retention lookahead.
		after := request.after
		for {
			var items []ObjectInfo
			items, page.next, err = listObjectPage(listCtx, s.Objects, request.prefix, after, request.limit)
			reachedSharded := false
			for _, item := range items {
				if strings.HasPrefix(item.Key, request.prefix+"sharded/") {
					page.items = append(page.items, item)
					reachedSharded = true
					break
				}
				if _, ok := snapshotIdentityFromKey(item.Key); ok {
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
	}
	if err != nil {
		return err
	}
	if indexListing != nil && !indexListing.invoked {
		return fmt.Errorf("%w: object store did not forward ordered index GC listing", ErrInvalidArgument)
	}
	options.listings[request.prefix] = page
	span.SetAttributes(
		attribute.Int("graphdb.gc.list.candidates", len(page.items)),
		attribute.Bool("graphdb.gc.list.has_more", page.next != ""),
	)
	if indexListing != nil {
		span.SetAttributes(
			attribute.Bool("graphdb.gc.list.ordered_versions", true),
			attribute.Int64("graphdb.gc.list.before_version", indexListing.beforeVersion),
			attribute.Int("graphdb.gc.list.directory_steps", indexListing.steps),
			attribute.Int("graphdb.gc.list.directories", indexListing.directories),
			attribute.Int("graphdb.gc.list.deleted_directories", indexListing.removed),
			attribute.Int("graphdb.gc.list.skipped_versions", indexListing.skippedVersions),
			attribute.Int("graphdb.gc.list.busy_directories", indexListing.busyDirectories),
		)
	}
	return nil
}
