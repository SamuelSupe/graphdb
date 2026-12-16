package storage

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestReaderHeartbeatScanDoesNotDeleteFreshCachedReader(t *testing.T) {
	ctx := context.Background()
	objects := NewMemoryStore()
	store := NewTenantStore(
		NewWriterObjectCache(objects, WriterObjectCacheConfig{
			MaxBytes:    1 << 20,
			MaxKeys:     100,
			NegativeTTL: time.Hour,
		}),
		"test",
	)
	key := store.readerHeartbeatKey("tenant-a", "reader-a")
	old := ReaderHeartbeat{
		ReaderID:       "reader-a",
		TenantID:       "tenant-a",
		VisibleVersion: 1,
		LastSeenAt:     time.Now().UTC().Add(-time.Hour),
	}
	putReaderHeartbeatFixture(t, ctx, objects, key, old)
	if _, err := store.ListReaderHeartbeatsWithOptions(
		ctx,
		"tenant-a",
		ReaderHeartbeatListOptions{
			Limit:         10,
			ScanLimit:     10,
			DeleteExpired: false,
		},
	); err != nil {
		t.Fatalf("prime reader heartbeat cache: %v", err)
	}

	fresh := old
	fresh.VisibleVersion = 2
	fresh.LastSeenAt = time.Now().UTC()
	putReaderHeartbeatFixture(t, ctx, objects, key, fresh)
	listed, err := store.ListReaderHeartbeatsWithOptions(
		ctx,
		"tenant-a",
		ReaderHeartbeatListOptions{
			MaxAge:        time.Minute,
			Limit:         10,
			ScanLimit:     10,
			DeleteExpired: true,
		},
	)
	if err != nil {
		t.Fatalf("list fresh reader heartbeat: %v", err)
	}
	if len(listed) != 1 || listed[0].VisibleVersion != 2 {
		t.Fatalf("listed heartbeats = %#v", listed)
	}
	if _, err := objects.Get(ctx, key); errors.Is(err, ErrNotFound) {
		t.Fatal("fresh reader heartbeat was deleted")
	} else if err != nil {
		t.Fatalf("get fresh reader heartbeat: %v", err)
	}
}

func putReaderHeartbeatFixture(
	t *testing.T,
	ctx context.Context,
	objects ObjectStore,
	key string,
	heartbeat ReaderHeartbeat,
) {
	t.Helper()
	data, err := marshalParquetReaderHeartbeat(ctx, heartbeat)
	if err != nil {
		t.Fatalf("marshal reader heartbeat: %v", err)
	}
	if err := objects.Put(ctx, key, data); err != nil {
		t.Fatalf("put reader heartbeat: %v", err)
	}
}

type heartbeatRenewingStore struct {
	*countingObjectStore
	renew func(string)
}

func (s *heartbeatRenewingStore) DeleteConditional(ctx context.Context, key string, condition PutCondition) error {
	if s.renew != nil {
		s.renew(key)
	}
	return s.ObjectStore.DeleteConditional(ctx, key, condition)
}

func TestS3ReaderHeartbeatRefreshesMembershipAndChangedETags(t *testing.T) {
	ctx := t.Context()
	const tenant = "tenant-a"
	objects := NewMemoryStore()
	files := &heartbeatRenewingStore{countingObjectStore: newCountingObjectStore(objects)}
	cache := NewWriterObjectCache(files, WriterObjectCacheConfig{MaxBytes: 4 << 20, MaxKeys: 1024, NegativeTTL: time.Minute})
	store := NewTenantStore(cache, "test")
	store.s3IndexOptimizations = true
	old := ReaderHeartbeat{TenantID: tenant, ReaderID: "a", VisibleVersion: 42, LastSeenAt: time.Now().UTC()}
	key := store.readerHeartbeatKey(tenant, "a")
	putReaderHeartbeatFixture(t, ctx, objects, key, old)
	check := func(version int64, count, gets int) {
		t.Helper()
		files.reset()
		wm, err := store.computeGCReaderWatermark(ctx, tenant, GCOptions{ReaderMaxAge: time.Minute})
		if err != nil || wm.version != version || wm.readers != count || files.listCalls != 1 || files.getWithMetaCalls != gets {
			t.Fatalf("watermark %+v err=%v lists=%d gets=%d, want v%d readers=%d gets=%d", wm, err, files.listCalls, files.getWithMetaCalls, version, count, gets)
		}
	}
	check(42, 1, 1)
	check(42, 1, 0)
	old.VisibleVersion = 33
	putReaderHeartbeatFixture(t, ctx, objects, key, old)
	check(33, 1, 1)
	other := old
	other.ReaderID, other.VisibleVersion = "b", 19
	putReaderHeartbeatFixture(t, ctx, objects, store.readerHeartbeatKey(tenant, "b"), other)
	check(19, 2, 1)
	old.LastSeenAt = time.Now().UTC().Add(-time.Hour)
	putReaderHeartbeatFixture(t, ctx, objects, key, old)
	files.renew = func(changed string) {
		if key != changed {
			t.Fatalf("unexpected delete %s", changed)
		}
		old.VisibleVersion, old.LastSeenAt = 7, time.Now().UTC()
		putReaderHeartbeatFixture(t, ctx, objects, key, old)
	}
	check(7, 2, 2)
	check(7, 2, 0)
	if err := objects.Delete(ctx, key); err != nil {
		t.Fatal(err)
	}
	check(19, 1, 0)
}
