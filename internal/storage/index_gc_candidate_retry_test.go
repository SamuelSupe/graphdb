package storage

import (
	"fmt"
	"testing"
	"time"
)

func TestIndexCandidateGCDeferredBatchDoesNotBlockUnvisitedTail(t *testing.T) {
	ctx, store, objects, _ := indexCandidateFixture(t)
	current := indexCandidateHeartbeat(t, ctx, store, 2)
	store.indexGCCandidates.discardTenant("tenant-a")
	objects.denyList.Store(true)
	for i := 0; i < indexGCCandidateBatchSize; i++ {
		// Current-version objects cannot be collected yet, even if missing.
		store.indexGCCandidates.add("tenant-a", store.parquetEntityPageVersionKey("tenant-a", current.Version, fmt.Sprintf("future-%d", i)))
	}
	for i := 0; i < 7; i++ {
		store.indexGCCandidates.add("tenant-a", store.parquetEntityPageVersionKey("tenant-a", current.Version-1, fmt.Sprintf("missing-%d", i)))
	}
	now := time.Now()
	clock := func() time.Time { return now }
	var report IndexCandidateGCReport
	// Freeze the scheduling clock: no retry deadline can expire. Processing
	// must still reach the ready tail behind an entirely deferred batch.
	for attempts := 0; attempts < indexGCCandidateBatchSize+7; attempts++ {
		var err error
		report, err = store.runIndexCandidateGC(ctx, "tenant-a", GCOptions{}, clock)
		if err != nil {
			t.Fatal(err)
		}
		if !report.Ready {
			break
		}
	}
	if report.Pending != indexGCCandidateBatchSize || report.Deferred != indexGCCandidateBatchSize || report.Ready || report.NextRetryAt.IsZero() {
		t.Fatalf("deferred prefix stalled tail or lost future objects: %+v", report)
	}
	quiet, err := store.runIndexCandidateGC(ctx, "tenant-a", GCOptions{}, clock)
	if err != nil || quiet.Checkpoint.VisitedObjects != 0 {
		t.Fatalf("unexpired deferrals were rescanned: %+v %v", quiet, err)
	}
	if objects.listCalls.Load() != 0 {
		t.Fatal("candidate retry enumerated directories")
	}
}

func TestIndexCandidateGCDryRunDoesNotApplyRetryBackoff(t *testing.T) {
	ctx, store, objects, _ := indexCandidateFixture(t)
	current := indexCandidateHeartbeat(t, ctx, store, 2)
	store.indexGCCandidates.discardTenant("tenant-a")
	key := store.parquetEntityPageVersionKey("tenant-a", current.Version, "future-dry-run")
	store.indexGCCandidates.add("tenant-a", key)
	objects.denyList.Store(true)
	now := time.Now()
	clock := func() time.Time { return now }
	before := store.indexGCCandidates.workState("tenant-a", now)
	for i := 0; i < 2; i++ {
		report, err := store.runIndexCandidateGC(ctx, "tenant-a", GCOptions{DryRun: true}, clock)
		if err != nil || report.Checkpoint.VisitedObjects != 1 || report.Checkpoint.DeferredFiles != 1 {
			t.Fatalf("dry run changed eligibility: %+v %v", report, err)
		}
	}
	after := store.indexGCCandidates.workState("tenant-a", now)
	if before != after {
		t.Fatalf("dry run changed queue scheduling: before=%+v after=%+v", before, after)
	}
}

func TestIndexCandidateGCReadReleaseBeforeRetryRecordedIsNotLost(t *testing.T) {
	ctx, store, _, _ := indexCandidateFixture(t)
	store.indexGCCandidates.discardTenant("tenant-a")
	release, err := store.PinReadView(ctx, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	q := &store.indexGCCandidates
	key := store.parquetEntityPageVersionKey("tenant-a", 0, "released-before-finish")
	q.add("tenant-a", key)
	now := time.Now()
	candidate := q.batchAt("tenant-a", 1, now)[0]
	view := store.gcView("tenant-a")
	block, epoch := view.deletionBlock(key)
	if block != gcDeletionReadView {
		t.Fatalf("reader did not establish the expected barrier: %v", block)
	}
	barrier := &GCReadViewBarrier{runtime: view.runtime, gate: view.gate, epoch: epoch}
	// No deferred entry exists at release time, so its hook cannot send a
	// useful wake. Recording the attempt must check that barrier again.
	release()
	q.finishRetry("tenant-a", candidate, indexGCRetryReadView, barrier, 0, now)
	if state := q.workState("tenant-a", now); !state.Ready || state.Deferred != 0 {
		t.Fatalf("old attempt overwrote the completed read barrier: %+v", state)
	}
}
