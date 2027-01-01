package storage

import (
	"context"
	"sort"
)

type objectPageLister interface {
	ListPage(ctx context.Context, prefix string, after string, limit int) ([]ObjectInfo, string, error)
}

// listObjectPage preserves read admission and metrics while callers stop
// after one bounded directory page. Stores without native paging use a
// sorted compatibility fallback.
func listObjectPage(ctx context.Context, objects ObjectStore, prefix string, after string, limit int) (items []ObjectInfo, next string, err error) {
	err = withListPage(ctx, objects, prefix, func(ctx context.Context, inner ObjectStore) error {
		var readErr error
		items, next, readErr = readObjectPage(ctx, inner, prefix, after, limit)
		return readErr
	})
	return
}

// An absence proof or a GC watermark requires an unfiltered page. Callers
// must abandon the shortcut or fail closed on an incomplete response.
func listProofPage(ctx context.Context, objects ObjectStore, prefix, after string, limit int) (items []ObjectInfo, next string, err error) {
	err = withListPage(ctx, objects, prefix, func(ctx context.Context, inner ObjectStore) error {
		var readErr error
		if lister, ok := inner.(StrictPageLister); ok {
			items, next, readErr = lister.ListProofPage(ctx, prefix, after, limit)
		} else {
			items, next, readErr = readObjectPage(ctx, inner, prefix, after, limit)
		}
		return readErr
	})
	return
}

func withListPage(ctx context.Context, objects ObjectStore, prefix string, read func(context.Context, ObjectStore) error) error {
	switch store := objects.(type) {
	case *WriterObjectCache:
		return withListPage(ctx, store.Inner, prefix, read)
	case *MeteredObjectStore:
		ctx, done := store.start(ctx, "list_page", prefix, -1)
		err := withListPage(ctx, store.Inner, prefix, read)
		done(err)
		return err
	case *ReadProtectedObjectStore:
		release, err := store.acquireRead(ctx)
		if err != nil {
			return err
		}
		defer release()
		return withListPage(ctx, store.Inner, prefix, read)
	case *DelayedReadObjectStore:
		if err := store.wait(ctx); err != nil {
			return err
		}
		return withListPage(ctx, store.Inner, prefix, read)
	case *ImmutableCacheObjectStore:
		return withListPage(ctx, store.Inner, prefix, read)
	}
	return read(ctx, objects)
}

func readObjectPage(ctx context.Context, objects ObjectStore, prefix, after string, limit int) ([]ObjectInfo, string, error) {
	if paged, ok := objects.(objectPageLister); ok && limit > 0 {
		return paged.ListPage(ctx, prefix, after, limit)
	}
	items, err := objects.List(ctx, prefix)
	if err != nil {
		return nil, "", err
	}
	sort.Slice(items, func(i, j int) bool { return items[i].Key < items[j].Key })
	start := sort.Search(len(items), func(i int) bool { return items[i].Key > after })
	items = items[start:]
	if limit <= 0 || len(items) <= limit {
		return items, "", nil
	}
	page := append([]ObjectInfo(nil), items[:limit]...)
	return page, page[len(page)-1].Key, nil
}
