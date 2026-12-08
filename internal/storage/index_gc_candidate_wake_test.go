package storage

import (
	"errors"
	"testing"
	"time"
)

func drainIndexCandidateWake(wake <-chan struct{}) {
	for {
		select {
		case <-wake:
		default:
			return
		}
	}
}

func TestIndexCandidateGCReadViewReleaseWakesOnlySatisfiedBarrier(t *testing.T) {
	ctx, store, objects, previous := indexCandidateFixture(t)
	release, err := store.PinReadView(ctx, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	current := indexCandidateHeartbeat(t, ctx, store, 2)
	liveKeys := indexCandidatePublishedKeys(t, ctx, store, current)
	keys := indexCandidateReplacedKeys(t, store, previous, current)
	objects.denyList.Store(true)
	now := time.Now()
	clock := func() time.Time { return now }
	blocked, err := store.runIndexCandidateGC(ctx, "tenant-a", GCOptions{MaxDeletes: 128}, clock)
	if err != nil || blocked.Pending < len(keys) || blocked.Ready || blocked.Checkpoint.DeferredReadViews == 0 {
		t.Fatalf("older reader did not defer candidates: report=%+v err=%v", blocked, err)
	}
	wake := store.IndexCandidateGCWake()
	drainIndexCandidateWake(wake)

	// A reader that began after retirement is outside the recorded barrier.
	// Its release must not wake a scan while the actual blocker is still held.
	releaseNew, err := store.PinReadView(ctx, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	releaseNew()
	select {
	case <-wake:
		t.Fatal("newer reader release woke candidates still pinned by an older reader")
	default:
	}
	if state := store.indexGCCandidates.workState("tenant-a", now); state.Ready {
		t.Fatalf("newer reader release bypassed the old reader barrier: %+v", state)
	}
	for _, key := range keys {
		if _, err := objects.Get(ctx, key); err != nil {
			t.Fatalf("deferred object %q disappeared: %v", key, err)
		}
	}

	// Keep another newer reader active. Releasing the actual blocker must
	// immediately wake GC without waiting for the timer or this newer reader.
	releaseNewest, err := store.PinReadView(ctx, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	defer releaseNewest()
	release()
	select {
	case <-wake:
	default:
		t.Fatal("last blocking reader release did not wake deferred candidates")
	}
	if state := store.indexGCCandidates.workState("tenant-a", now); !state.Ready {
		t.Fatalf("satisfied read barrier remained in backoff: %+v", state)
	}
	// Until GC consumes the wake, unrelated readers may continue to come
	// and go. A barrier already satisfied must not emit another notification.
	releaseLater, err := store.PinReadView(ctx, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	releaseLater()
	select {
	case <-wake:
		t.Fatal("unrelated reader release repeated an already satisfied barrier wake")
	default:
	}
	// PinReadView releases are idempotent, including their scheduler signal.
	release()
	select {
	case <-wake:
		t.Fatal("repeated read-view release emitted another wake")
	default:
	}
	report, err := store.runIndexCandidateGC(ctx, "tenant-a", GCOptions{MaxDeletes: 128}, clock)
	if err != nil || report.Pending != 0 || report.Checkpoint.Deleted < len(keys) {
		t.Fatalf("satisfied barrier did not resume cleanup: report=%+v err=%v", report, err)
	}
	for key := range liveKeys {
		if _, err := objects.Get(ctx, key); err != nil {
			t.Fatalf("reader wake caused live object %q to be removed: %v", key, err)
		}
	}
	if objects.listCalls.Load() != 0 {
		t.Fatal("read-view wake fell back to a historical directory scan")
	}
}

func TestIndexCandidateGCCatalogAdvanceWithoutNewCandidatesWakesVersionRetry(t *testing.T) {
	ctx, store, objects, previous := indexCandidateFixture(t)
	// An unreferenced same-version key may come from range compaction. Even
	// an absent object remains a deferred hint until the version fence moves.
	key := store.parquetEntityPageVersionKey("tenant-a", previous.Version, "retired")
	store.indexGCCandidates.add("tenant-a", key)
	now := time.Now()
	clock := func() time.Time { return now }
	blocked, err := store.runIndexCandidateGC(ctx, "tenant-a", GCOptions{MaxDeletes: 128}, clock)
	if err != nil || blocked.Pending != 1 || blocked.Ready || blocked.Checkpoint.DeferredFiles != 1 {
		t.Fatalf("same-version hint did not wait for publication: report=%+v err=%v", blocked, err)
	}
	wake := store.IndexCandidateGCWake()
	drainIndexCandidateWake(wake)

	// A publication at the same version cannot relax the version fence.
	store.enqueueObsoleteIndexObjects(ctx, "tenant-a", previous, previous)
	if state := store.indexGCCandidates.workState("tenant-a", now); state.Ready {
		t.Fatalf("same-version publication bypassed version fence: %+v", state)
	}
	drainIndexCandidateWake(wake)
	catalog, meta, err := store.getIndexCatalogWithMeta(ctx, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	current := catalog
	current.Version++
	if _, err := store.putIndexCatalogWithMeta(ctx, "tenant-a", current, meta); err != nil {
		t.Fatal(err)
	}
	liveKeys := indexCandidatePublishedKeys(t, ctx, store, current)
	// Model the post-CAS notification shared by catalog publication paths.
	// Every physical reference is retained, so this call adds no new hints.
	store.enqueueObsoleteIndexObjects(ctx, "tenant-a", catalog, current)
	select {
	case <-wake:
	default:
		t.Fatal("catalog advance with no new obsolete keys did not wake GC")
	}
	state := store.indexGCCandidates.workState("tenant-a", now)
	if pending, _ := store.indexGCCandidates.stats("tenant-a"); pending != 1 || !state.Ready {
		t.Fatalf("publication did not wake the existing candidate alone: pending=%d state=%+v", pending, state)
	}
	objects.denyList.Store(true)
	report, err := store.runIndexCandidateGC(ctx, "tenant-a", GCOptions{MaxDeletes: 128}, clock)
	if err != nil || report.Pending != 0 || report.Checkpoint.Deleted != 0 {
		t.Fatalf("published version did not retire the absent hint: report=%+v err=%v", report, err)
	}
	if _, err := objects.Get(ctx, key); !errors.Is(err, ErrNotFound) {
		t.Fatalf("fixture unexpectedly contains retired key: %v", err)
	}
	for key := range liveKeys {
		if _, err := objects.Get(ctx, key); err != nil {
			t.Fatalf("publication wake removed live object %q: %v", key, err)
		}
	}
	if objects.listCalls.Load() != 0 {
		t.Fatal("publication wake fell back to a historical directory scan")
	}
}
