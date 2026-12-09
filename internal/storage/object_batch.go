package storage

import (
	"context"
	"errors"
	"strings"
)

type objectBatchDeleter interface {
	DeleteBatch(ctx context.Context, keys []string) error
}

func (s *TenantStore) runFileWriteJobs(ctx context.Context, count int, fn func(context.Context, int) error) error {
	if count <= 0 {
		return objectContextErr(ctx)
	}
	return runIndexWriteJobs(ctx, min(indexWriteConcurrency, count), func(ctx context.Context, worker int) error {
		for index := worker; index < count; index += min(indexWriteConcurrency, count) {
			err := func() error {
				if s.maintenance != nil && s.maintenance.encodes != nil {
					if !acquireTaskSlot(ctx, s.maintenance.encodes) {
						return ctx.Err()
					}
					defer releaseTaskSlot(s.maintenance.encodes)
				}
				return fn(ctx, index)
			}()
			if err != nil {
				return err
			}
		}
		return nil
	})
}

func deleteObjectBatch(ctx context.Context, objects ObjectStore, keys []string) error {
	if len(keys) == 0 {
		return nil
	}
	switch store := objects.(type) {
	case *WriterObjectCache:
		err := deleteObjectBatch(store.withMutationContext(ctx), store.Inner, keys)
		for _, key := range keys {
			store.invalidateKey(key)
		}
		return err
	case *MeteredObjectStore:
		ctx, done := store.start(ctx, "delete_batch", keys[0], -1)
		err := deleteObjectBatch(ctx, store.Inner, keys)
		done(err)
		return err
	case *ReadProtectedObjectStore:
		return deleteObjectBatch(ctx, store.Inner, keys)
	case *DelayedReadObjectStore:
		return deleteObjectBatch(ctx, store.Inner, keys)
	}
	if batcher, ok := objects.(objectBatchDeleter); ok {
		return batcher.DeleteBatch(ctx, keys)
	}
	var result error
	for _, key := range keys {
		if err := objects.Delete(ctx, key); err != nil && !errors.Is(err, ErrNotFound) {
			result = errors.Join(result, err)
		}
	}
	return result
}

var inodeKinds = [...]string{
	"other", "index_field", "index_entity_page", "index_edge", "index_catalog", "index_other",
	"snapshot", "commit", "ingest", "task", "control",
}

func inodeObjectKind(key string) int {
	key = logicalParquetObjectKey(key)
	switch {
	case strings.Contains(key, "/indexes/"):
		switch {
		case strings.Contains(key, "/fields/"):
			return 1
		case strings.Contains(key, "/entities/pages/"):
			return 2
		case strings.Contains(key, "/edges/") || strings.Contains(key, "/adjacency/") || strings.Contains(key, "/reverse/"):
			return 3
		case strings.Contains(key, "/catalogs/") || strings.HasSuffix(key, "/catalog.parquet") || strings.HasSuffix(key, "/catalog.json"):
			return 4
		default:
			return 5
		}
	case strings.Contains(key, "/snapshots/"):
		return 6
	case strings.Contains(key, "/commits/"):
		return 7
	case strings.Contains(key, "/ingest/") || strings.Contains(key, "/idempotency/"):
		return 8
	case strings.Contains(key, "/tasks/"):
		return 9
	case strings.Contains(key, "/control/") || strings.Contains(key, "/config/") ||
		strings.HasSuffix(key, "/manifest.parquet") || strings.HasSuffix(key, "/metadata.parquet") || strings.HasSuffix(key, "/_registry.parquet"):
		return 10
	default:
		return 0
	}
}
