package storage

import (
	"fmt"
	"reflect"
	"testing"
	"time"
)

func TestIndexCandidateQueueDeferredDoesNotBlockReadyTail(t *testing.T) {
	var q indexGCCandidateQueue
	now := time.Unix(1000, 0)
	for i := 0; i < indexGCCandidateBatchSize; i++ {
		q.add("tenant", fmt.Sprintf("blocked-%03d", i))
	}
	for _, c := range q.batchAt("tenant", indexGCCandidateBatchSize, now) {
		q.finishRetry("tenant", c, indexGCRetryVersion, nil, 8, now)
	}
	q.add("tenant", "ready-tail")
	batch := q.batchAt("tenant", indexGCCandidateBatchSize, now)
	if len(batch) != 1 || batch[0].key != "ready-tail" {
		t.Fatalf("deferred head blocked fresh tail: %+v", batch)
	}
	state := q.workState("tenant", now)
	if !state.Ready || state.Pending != 129 || state.Deferred != 128 || !state.NextRetryAt.Equal(now.Add(2*time.Second)) {
		t.Fatalf("unexpected work state: %+v", state)
	}
	q.finish("tenant", batch[0], true)
	if q.workState("tenant", now).Ready || len(q.batchAt("tenant", 128, now)) != 0 {
		t.Fatal("cooling candidates were selected before their deadline")
	}
	if !q.workState("tenant", now.Add(2*time.Second)).Ready {
		t.Fatal("deadline did not make waiting candidates ready")
	}
}

func TestIndexCandidateQueueFairDueRetriesAndFreshItems(t *testing.T) {
	var q indexGCCandidateQueue
	now := time.Unix(1000, 0)
	for i := 0; i < 6; i++ {
		q.add("tenant", fmt.Sprintf("retry-%d", i))
	}
	for _, c := range q.batchAt("tenant", 6, now) {
		q.finishRetry("tenant", c, indexGCRetryRecheck, nil, 0, now)
	}
	for i := 0; i < 6; i++ {
		q.add("tenant", fmt.Sprintf("fresh-%d", i))
	}
	for i := 0; i < 12; i++ {
		batch := q.batchAt("tenant", 1, now.Add(2*time.Second))
		if len(batch) != 1 {
			t.Fatalf("lost a ready hint at %d", i)
		}
		want := fmt.Sprintf("retry-%d", i/2)
		if i%2 != 0 {
			want = fmt.Sprintf("fresh-%d", i/2)
		}
		if batch[0].key != want {
			t.Fatalf("unfair selection at %d: got %q want %q", i, batch[0].key, want)
		}
		q.finish("tenant", batch[0], true)
	}
}

func TestIndexCandidateQueueErrorsBackOffAndDoNotBlock(t *testing.T) {
	var q indexGCCandidateQueue
	now := time.Unix(1000, 0)
	q.add("tenant", "bad")
	q.add("tenant", "good")
	bad := q.batchAt("tenant", 1, now)[0]
	q.finishRetry("tenant", bad, indexGCRetryError, nil, 0, now)
	if batch := q.batchAt("tenant", 1, now); len(batch) != 1 || batch[0].key != "good" {
		t.Fatalf("error at head blocked healthy candidate: %+v", batch)
	} else {
		q.finish("tenant", batch[0], true)
	}
	for _, delay := range []time.Duration{5, 10, 20, 40, 60, 60} {
		state := q.workState("tenant", now)
		if state.Ready || !state.NextRetryAt.Equal(now.Add(delay*time.Second)) {
			t.Fatalf("backoff wanted %ds at %s: %+v", delay, now, state)
		}
		// A new publication or release cannot defeat an actual I/O backoff.
		q.published("tenant", 9999)
		q.readViewsReleased("tenant")
		q.add("tenant", "bad")
		q.finish("tenant", bad, true)
		if q.workState("tenant", now).Ready {
			t.Fatal("event/duplicate bypassed an error cooldown")
		}
		now = state.NextRetryAt
		batch := q.batchAt("tenant", 1, now)
		if len(batch) != 1 {
			t.Fatal("error retry missing at deadline")
		}
		bad = batch[0]
		q.finishRetry("tenant", bad, indexGCRetryError, nil, 0, now)
	}
}

func TestIndexCandidateQueueRetryDeadlineOrder(t *testing.T) {
	var q indexGCCandidateQueue
	now := time.Unix(1000, 0)
	q.add("tenant", "first-enqueued-late-retry")
	q.add("tenant", "second-enqueued-early-retry")
	batch := q.batchAt("tenant", 2, now)
	q.finishRetry("tenant", batch[0], indexGCRetryError, nil, 0, now)
	q.finishRetry("tenant", batch[1], indexGCRetryRecheck, nil, 0, now)
	batch = q.batchAt("tenant", 2, now.Add(6*time.Second))
	if len(batch) != 2 || batch[0].key != "second-enqueued-early-retry" {
		t.Fatalf("retry order ignored deadline: %+v", batch)
	}
}

func TestIndexCandidateQueuePublicationRacingFinish(t *testing.T) {
	for _, reason := range []indexGCRetryReason{indexGCRetryRootChanged, indexGCRetryVersion} {
		t.Run(fmt.Sprint(reason), func(t *testing.T) {
			var q indexGCCandidateQueue
			now := time.Unix(1000, 0)
			q.add("tenant", "key")
			candidate := q.batchAt("tenant", 1, now)[0]
			q.published("tenant", 11)
			q.finishRetry("tenant", candidate, reason, nil, 10, now)
			if !q.workState("tenant", now).Ready {
				t.Fatal("finish lost publication arriving during validation")
			}
		})
	}
	t.Run("version_requires_advance", func(t *testing.T) {
		var q indexGCCandidateQueue
		now := time.Unix(1000, 0)
		q.add("tenant", "future")
		candidate := q.batchAt("tenant", 1, now)[0]
		q.published("tenant", 10)
		q.finishRetry("tenant", candidate, indexGCRetryVersion, nil, 10, now)
		if q.workState("tenant", now).Ready {
			t.Fatal("same version bypassed current/future-version wait")
		}
		q.published("tenant", 11)
		if !q.workState("tenant", now).Ready {
			t.Fatal("version advancement did not wake waiter")
		}
	})
}

func TestIndexCandidateQueueDuplicateWakesAndRejectsStaleFinish(t *testing.T) {
	var q indexGCCandidateQueue
	now := time.Unix(1000, 0)
	q.add("tenant", "key")
	old := q.batchAt("tenant", 1, now)[0]
	q.finishRetry("tenant", old, indexGCRetryRecheck, nil, 0, now)
	q.add("tenant", "key")
	q.finish("tenant", old, true)
	q.finishRetry("tenant", old, indexGCRetryRecheck, nil, 0, now)
	batch := q.batchAt("tenant", 1, now)
	if len(batch) != 1 || batch[0].serial == old.serial || !q.workState("tenant", now).Ready {
		t.Fatalf("stale acknowledgement swallowed refreshed hint: %+v", batch)
	}
}

func TestIndexCandidateQueueBatchPreservesRetryEventOrder(t *testing.T) {
	var q indexGCCandidateQueue
	now := time.Unix(1000, 0)
	for i := 0; i < 20; i++ {
		q.add("tenant", fmt.Sprintf("key-%02d", i))
	}
	for i, c := range q.batchAt("tenant", 20, now) {
		// Reverse retry deadlines relative to insertion/event order.
		q.finishRetry("tenant", c, indexGCRetryRootChanged, nil, 0, now.Add(time.Duration(20-i)*time.Millisecond))
	}
	q.published("tenant", 1)
	before := queueEventOrder(q.tenants["tenant"])
	first := q.batchAt("tenant", 10, now.Add(3*time.Second))
	for i := 0; i < 5; i++ {
		if next := q.batchAt("tenant", 10, now.Add(3*time.Second)); !reflect.DeepEqual(first, next) {
			t.Fatalf("read-only batch changed selection: first=%+v next=%+v", first, next)
		}
	}
	if after := queueEventOrder(q.tenants["tenant"]); !reflect.DeepEqual(before, after) {
		t.Fatalf("batch changed event order: before=%v after=%v", before, after)
	}
}

func queueEventOrder(t *indexGCTenantQueue) []string {
	var result []string
	for e := t.rootWait.Front(); e != nil; e = e.Next() {
		result = append(result, e.Value.(*indexGCCandidateEntry).candidate.key)
	}
	return result
}

func TestIndexCandidateQueueReleasesRetainedCapacity(t *testing.T) {
	var q indexGCCandidateQueue
	now := time.Unix(1000, 0)
	for i := 0; i < 2048; i++ {
		q.add("tenant", fmt.Sprint(i))
	}
	for _, c := range q.batchAt("tenant", 2048, now) {
		q.finishRetry("tenant", c, indexGCRetryVersion, nil, 1, now)
	}
	batch := q.batchAt("tenant", 2048, now.Add(3*time.Second))
	for _, c := range batch[:len(batch)-1] {
		q.finish("tenant", c, true)
	}
	tenant := q.tenants["tenant"]
	if tenant.keyCapacity > 64 || cap(tenant.deadlines) > 64 || cap(tenant.versions) > 64 {
		t.Fatalf("mostly empty tenant retained large indexes: keys=%d deadline=%d versions=%d", tenant.keyCapacity, cap(tenant.deadlines), cap(tenant.versions))
	}
	q.discardTenant("tenant")
	if q.count != 0 || q.bytes != 0 || len(q.tenants) != 0 {
		t.Fatalf("discard leaked capacity: count=%d bytes=%d", q.count, q.bytes)
	}
	q.add("tenant", "new-key")
	q.finish("tenant", batch[len(batch)-1], true)
	if pending, _ := q.stats("tenant"); pending != 1 {
		t.Fatal("old completion acknowledged recreated tenant")
	}
}

func BenchmarkIndexCandidateQueueDeferredSelection(b *testing.B) {
	for _, size := range []int{128, maxIndexGCCandidatesPerTenant} {
		b.Run(fmt.Sprintf("deferred_%d", size), func(b *testing.B) {
			var q indexGCCandidateQueue
			now := time.Unix(1000, 0)
			for i := 0; i < size; i++ {
				q.add("tenant", fmt.Sprint(i))
			}
			for _, c := range q.batchAt("tenant", size, now) {
				q.finishRetry("tenant", c, indexGCRetryVersion, nil, 100, now)
			}
			q.add("tenant", "fresh")
			// At the per-tenant cap a new hint may be dropped; remove one old
			// item before adding the measured ready tail.
			if size == maxIndexGCCandidatesPerTenant {
				old := q.batchAt("tenant", 1, now.Add(3*time.Second))[0]
				q.finish("tenant", old, true)
				q.add("tenant", "fresh")
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				state := q.workState("tenant", now)
				batch := q.batchAt("tenant", indexGCCandidateBatchSize, now)
				if !state.Ready || len(batch) != 1 {
					b.Fatal("ready tail missing")
				}
			}
		})
	}
}

func TestIndexCandidateQueueDuplicateDuringErrorRetryPreservesBackoff(t *testing.T) {
	var q indexGCCandidateQueue
	now := time.Unix(1000, 0)
	q.add("tenant", "key")
	q.finishRetry("tenant", q.batchAt("tenant", 1, now)[0], indexGCRetryError, nil, 0, now)
	now = now.Add(5 * time.Second)
	old := q.batchAt("tenant", 1, now)[0]
	q.add("tenant", "key")
	q.finishRetry("tenant", old, indexGCRetryError, nil, 0, now)
	q.finish("tenant", old, true)
	state := q.workState("tenant", now)
	if state.Pending != 1 || state.Ready || !state.NextRetryAt.Equal(now.Add(10*time.Second)) {
		t.Fatalf("duplicate cancelled due error's next backoff: %+v", state)
	}
	q.discardTenant("tenant")
	q.add("tenant", "key")
	fresh := q.batchAt("tenant", 1, now)[0]
	q.finishRetry("tenant", fresh, indexGCRetryError, nil, 0, now)
	before := q.workState("tenant", now)
	q.finishRetry("tenant", old, indexGCRetryError, nil, 0, now.Add(time.Minute))
	if after := q.workState("tenant", now); !reflect.DeepEqual(after, before) {
		t.Fatalf("old error completion changed recreated entry: before=%+v after=%+v", before, after)
	}
}

func TestIndexCandidateQueueDuplicateDuringFirstErrorStillBacksOff(t *testing.T) {
	var q indexGCCandidateQueue
	now := time.Unix(1000, 0)
	q.add("tenant", "key")
	old := q.batchAt("tenant", 1, now)[0]
	q.add("tenant", "key")
	q.finishRetry("tenant", old, indexGCRetryError, nil, 0, now)
	q.finish("tenant", old, true)
	state := q.workState("tenant", now)
	if state.Pending != 1 || state.Ready || !state.NextRetryAt.Equal(now.Add(5*time.Second)) {
		t.Fatalf("duplicate suppressed first error backoff: %+v", state)
	}
	q.add("tenant", "key")
	q.finishRetry("tenant", old, indexGCRetryError, nil, 0, now.Add(time.Second))
	if after := q.workState("tenant", now); !reflect.DeepEqual(after, state) {
		t.Fatalf("stale error overwrote newer future cooldown: before=%+v after=%+v", state, after)
	}
}
