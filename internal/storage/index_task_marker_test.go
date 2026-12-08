package storage

import (
	"context"
	"errors"
	"testing"
)

type racingIndexMarkerStore struct {
	ObjectStore
	key      string
	onRead   func(context.Context) error
	conflict bool
}

func (s *racingIndexMarkerStore) GetWithMeta(ctx context.Context, key string) ([]byte, ObjectMeta, error) {
	data, meta, err := s.ObjectStore.GetWithMeta(ctx, key)
	if key == s.key && s.onRead != nil && err == nil {
		fn := s.onRead
		s.onRead = nil
		if err := fn(ctx); err != nil {
			return nil, ObjectMeta{}, err
		}
	}
	return data, meta, err
}

func (s *racingIndexMarkerStore) DeleteConditional(ctx context.Context, key string, cond PutCondition) error {
	if key == s.key && s.conflict {
		return ErrConflict
	}
	return s.ObjectStore.DeleteConditional(ctx, key, cond)
}

func TestIndexMarkerCleanupHandlesConcurrentChanges(t *testing.T) {
	for _, action := range []string{"deleted", "same_task", "replacement", "persistent_conflict"} {
		t.Run(action, func(t *testing.T) {
			ctx := context.Background()
			objects := &racingIndexMarkerStore{ObjectStore: NewMemoryStore()}
			store := NewTenantStore(objects, "test")
			store.MaxRetries = 2
			task := seedOrphanIndexTask(t, store)
			objects.key = store.indexRebuildRunningTaskKey(task.TenantID)
			objects.onRead = func(ctx context.Context) error {
				if action == "deleted" {
					return objects.ObjectStore.Delete(ctx, objects.key)
				}
				updated := task
				updated.Phase = "done"
				if action == "replacement" {
					updated.ID = "new-task"
				}
				data, err := marshalParquetIndexTask(ctx, updated)
				if err != nil {
					return err
				}
				return objects.ObjectStore.Put(ctx, objects.key, data)
			}
			objects.conflict = action == "persistent_conflict"
			err := store.clearIndexRebuildRunningMarker(ctx, task.TenantID, task.ID)
			if action == "persistent_conflict" {
				if !errors.Is(err, ErrConflict) {
					t.Fatalf("error = %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			marker, err := store.getIndexRebuildRunningMarker(ctx, task.TenantID)
			if action == "replacement" {
				if err != nil || marker.ID != "new-task" {
					t.Fatalf("replacement lost: %#v %v", marker, err)
				}
			} else if !errors.Is(err, ErrNotFound) {
				t.Fatalf("marker remains: %#v %v", marker, err)
			}
		})
	}
}
