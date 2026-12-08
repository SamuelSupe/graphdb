package storage

import (
	"context"
	"errors"
	"reflect"
	"testing"
)

type indexCandidateFenceFailureStore struct {
	ObjectStore
	key string
	err error
}

type indexCandidatePurgeFailureStore struct {
	ObjectStore
	key string
	err error
}

func (s *indexCandidatePurgeFailureStore) PutConditional(ctx context.Context, key string, data []byte, condition PutCondition) (ObjectMeta, error) {
	if key == s.key {
		return ObjectMeta{}, s.err
	}
	return s.ObjectStore.PutConditional(ctx, key, data, condition)
}

func (s *indexCandidateFenceFailureStore) GetWithMeta(ctx context.Context, key string) ([]byte, ObjectMeta, error) {
	if key == s.key {
		return nil, ObjectMeta{}, s.err
	}
	return s.ObjectStore.GetWithMeta(ctx, key)
}

func drainRecoveredIndexCandidates(t *testing.T, ctx context.Context, store *TenantStore) int {
	t.Helper()
	pending, _ := store.indexGCCandidates.stats("tenant-a")
	deleted := 0
	// A healthy retry can yield after one object under race instrumentation.
	// Check eventual progress rather than requiring a whole batch in 50ms.
	for remaining := pending; remaining >= 0; remaining-- {
		report, err := store.RunIndexCandidateGC(ctx, "tenant-a", GCOptions{})
		if err != nil {
			t.Fatalf("candidate recovery failed: %+v %v", report, err)
		}
		deleted += report.Checkpoint.Deleted
		if report.Pending == 0 {
			return deleted
		}
		if report.Pending >= pending {
			t.Fatalf("recovered candidate drain did not advance: %+v", report)
		}
		pending = report.Pending
	}
	t.Fatal("recovered candidates did not drain")
	return deleted
}

func TestIndexCandidateGCFenceFailurePreservesContextAndRetry(t *testing.T) {
	for _, failure := range []error{ErrLeaseHeld, context.Canceled, errors.New("writer lease I/O failure")} {
		t.Run(failure.Error(), func(t *testing.T) {
			ctx, store, objects, previous := indexCandidateFixture(t)
			current := indexCandidateHeartbeat(t, ctx, store, 2)
			keys := indexCandidateReplacedKeys(t, store, previous, current)
			pending, _ := store.indexGCCandidates.stats("tenant-a")
			store.deleteCachedWriterLease("tenant-a")
			store.Objects = &indexCandidateFenceFailureStore{ObjectStore: objects, key: store.writerLeaseKey("tenant-a"), err: failure}
			report, err := store.RunIndexCandidateGC(ctx, "tenant-a", GCOptions{})
			if !errors.Is(err, failure) || report.Pending != pending || report.Checkpoint.Completed || report.Checkpoint.Deleted != 0 {
				t.Fatalf("fence failure lost its error or retry: report=%+v err=%v", report, err)
			}
			for _, key := range keys {
				if _, err := objects.Get(ctx, key); err != nil {
					t.Fatalf("failed admission changed candidate %s: %v", key, err)
				}
			}
			store.Objects = objects
			if deleted := drainRecoveredIndexCandidates(t, ctx, store); deleted < len(keys) {
				t.Fatalf("candidate retry missed old objects after lease recovery: deleted=%d want=%d", deleted, len(keys))
			}
		})
	}
}

func TestIndexCandidateGCPurgeDropsOnlyItsHintsAndRejectsStaleBatch(t *testing.T) {
	ctx, store, _, previous := indexCandidateFixture(t)
	current := indexCandidateHeartbeat(t, ctx, store, 2)
	keys := indexCandidateReplacedKeys(t, store, previous, current)
	store.indexGCCandidates.add("tenant-b", "other-tenant-hint")
	other := store.indexGCCandidates.batch("tenant-b", 128)
	before := store.indexGCCandidates.batch("tenant-a", 128)
	if _, err := store.PurgeTenant(ctx, "tenant-a", false); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("active tenant purge was not rejected: %v", err)
	}
	if got := store.indexGCCandidates.batch("tenant-a", 128); !reflect.DeepEqual(got, before) {
		t.Fatal("rejected purge discarded valid candidates")
	}
	if _, err := store.PurgeTenant(ctx, "tenant-a", true); err != nil {
		t.Fatal(err)
	}
	if got := store.PendingIndexGCTenants(); !reflect.DeepEqual(got, []string{"tenant-b"}) {
		t.Fatalf("purge retained stale hints or removed another tenant: %v", got)
	}
	// A delayed publication notification or an already dispatched tenant can
	// still reach this entry after purge. It must return the lifecycle error,
	// release those hints, and finish observation using a valid context.
	store.indexGCCandidates.add("tenant-a", keys[0])
	plan, err := store.RunIndexCandidateGC(ctx, "tenant-a", GCOptions{DryRun: true})
	if !errors.Is(err, ErrTenantDeleted) || plan.Pending != 1 || plan.Checkpoint.Deleted != 0 {
		t.Fatalf("dry-run changed the stale hint: report=%+v err=%v", plan, err)
	}
	report, err := store.RunIndexCandidateGC(ctx, "tenant-a", GCOptions{})
	if !errors.Is(err, ErrTenantDeleted) || report.Pending != 0 || report.Checkpoint.Deleted != 0 {
		t.Fatalf("stale purge batch was not retired safely: report=%+v err=%v", report, err)
	}
	if got := store.indexGCCandidates.batch("tenant-b", 128); !reflect.DeepEqual(got, other) {
		t.Fatalf("purged tenant affected another queue: got=%+v want=%+v", got, other)
	}
	if store.indexGCCandidates.count != len(other) || store.indexGCCandidates.bytes != other[0].bytes {
		t.Fatalf("purge leaked queue capacity: count=%d bytes=%d", store.indexGCCandidates.count, store.indexGCCandidates.bytes)
	}
	// A recreated tenant must accept new hints; old acknowledgements cannot
	// erase them even when an object key is reused after restore/recreation.
	store.indexGCCandidates.add("tenant-a", keys[0])
	old := store.indexGCCandidates.batch("tenant-a", 1)[0]
	if _, err := store.PurgeTenant(ctx, "tenant-a", true); err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreateTenant(ctx, "tenant-a", TenantCreateOptions{}); err != nil {
		t.Fatal(err)
	}
	store.indexGCCandidates.add("tenant-a", keys[0])
	store.indexGCCandidates.finish("tenant-a", old, true)
	if pending, _ := store.indexGCCandidates.stats("tenant-a"); pending != 1 {
		t.Fatal("old purge acknowledgement removed a recreated tenant's hint")
	}
}

func TestIndexCandidateGCPurgeMarkerFailurePreservesHints(t *testing.T) {
	ctx, store, objects, _ := indexCandidateFixture(t)
	indexCandidateHeartbeat(t, ctx, store, 2)
	before := store.indexGCCandidates.batch("tenant-a", 128)
	failure := errors.New("purge marker write failed")
	store.Objects = &indexCandidatePurgeFailureStore{ObjectStore: objects, key: store.tenantPurgeTombstoneKey("tenant-a"), err: failure}
	if _, err := store.PurgeTenant(ctx, "tenant-a", true); !errors.Is(err, failure) {
		t.Fatalf("purge marker failure was hidden: %v", err)
	}
	if got := store.indexGCCandidates.batch("tenant-a", 128); !reflect.DeepEqual(got, before) {
		t.Fatal("failed purge marker discarded valid candidates")
	}
	store.Objects = objects
	if deleted := drainRecoveredIndexCandidates(t, ctx, store); deleted == 0 {
		t.Fatal("live tenant did not reclaim its candidates after failed purge")
	}
}
