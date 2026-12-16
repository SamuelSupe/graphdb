package storage

import (
	"container/heap"
	"container/list"
	"context"
	"strings"
	"time"
)

type indexGCRetryReason uint8

const (
	indexGCRetryRecheck indexGCRetryReason = iota
	indexGCRetryReadView
	indexGCRetryRootChanged
	indexGCRetryVersion
	indexGCRetryError
)

// A batch is a value snapshot, not a claim. An interrupted/dry-run pass leaves
// unvisited hints available, and serial prevents stale acknowledgements after
// another publication or tenant purge/recreation.
type indexGCCandidate struct {
	key                   string
	objectSize            int64
	serial                uint64
	incarnation           uint64
	bytes                 int
	retiredAt             time.Time
	publicationGeneration uint64
	readGeneration        uint64
	retry                 bool
}

type indexGCCandidateEntry struct {
	candidate      indexGCCandidate
	ready          *list.Element
	event          *list.Element
	retryAt        time.Time
	reason         indexGCRetryReason
	delay          time.Duration
	blockedVersion int64
	generation     uint64
	deadlineIndex  int
	versionIndex   int
}

type indexGCTenantQueue struct {
	bytes                 int
	keys                  map[string]*indexGCCandidateEntry
	keyCapacity           int
	ready                 list.List
	deadlines             indexGCDeadlineHeap
	versions              indexGCVersionHeap
	readWait              list.List
	rootWait              list.List
	readBarrier           *GCReadViewBarrier
	readGeneration        uint64
	publicationGeneration uint64
	publishedVersion      int64
	preferRetry           bool
	graceWake             time.Time
}

// IndexCandidateGCTenantState includes sleeping tenants so the scheduler can
// retain its bounded per-tenant error state while waiting for a deadline/event.
// Snapshot order is unspecified; the dispatcher orders tenants after unlocking.
type IndexCandidateGCTenantState struct {
	TenantID    string
	Pending     int
	Ready       bool
	Deferred    int
	NextRetryAt time.Time
}

func (q *indexGCCandidateQueue) signalLocked() {
	select {
	case q.wake <- struct{}{}:
	default:
	}
}

func (q *indexGCCandidateQueue) add(tenant, key string) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.addLocked(tenant, key, 0, 0)
}

func (q *indexGCCandidateQueue) addLocked(tenant, key string, grace time.Duration, objectSize int64) {
	q.initLocked()
	t := q.tenants[tenant]
	q.serial++
	if t != nil {
		if entry := t.keys[key]; entry != nil {
			// An error is still an error after a new publication: preserve its
			// backoff, but invalidate any older acknowledgement of this hint.
			entry.candidate.serial = q.serial
			entry.candidate.objectSize = objectSize
			if entry.candidate.retiredAt.IsZero() {
				entry.candidate.retiredAt = time.Now().UTC()
			}
			if entry.ready == nil && entry.reason == indexGCRetryError {
				heap.Fix(&t.deadlines, entry.deadlineIndex)
				return
			}
			if grace > 0 {
				// A repeated retirement is a new lower bound on eligibility.
				entry.candidate.retiredAt = time.Now().UTC()
				t.detach(entry)
				t.waitForGrace(entry, entry.candidate.retiredAt.Add(grace))
			} else {
				t.makeReady(entry)
				entry.delay = 0
			}
			q.signalLocked()
			return
		}
	}
	// Include map/list nodes, both heap slots, per-tenant indexes (including
	// singleton tenants), and retry/event metadata. This
	// deliberately overestimates retained overhead instead of just key bytes.
	cost := len(tenant) + len(key) + 1024
	if q.count >= maxIndexGCCandidates || q.bytes+cost > maxIndexGCCandidateBytes ||
		(t != nil && len(t.keys) >= maxIndexGCCandidatesPerTenant) {
		q.dropped++
		return
	}
	if t == nil {
		t = &indexGCTenantQueue{keys: make(map[string]*indexGCCandidateEntry)}
		q.tenants[strings.Clone(tenant)] = t
	}
	e := &indexGCCandidateEntry{
		candidate:     indexGCCandidate{key: strings.Clone(key), objectSize: objectSize, serial: q.serial, incarnation: q.serial, bytes: cost, retiredAt: time.Now().UTC()},
		deadlineIndex: -1, versionIndex: -1,
	}
	t.keys[e.candidate.key] = e
	t.keyCapacity = max(t.keyCapacity, len(t.keys))
	if grace > 0 {
		t.waitForGrace(e, e.candidate.retiredAt.Add(grace))
	} else {
		e.ready = t.ready.PushBack(e)
	}
	q.count++
	t.bytes += cost
	q.bytes += cost
	q.signalLocked()
}

// A deadline is only a scheduling hint. Re-read current roots, reader
// watermarks, object metadata and retirement state before every deletion.
func (t *indexGCTenantQueue) waitForGrace(e *indexGCCandidateEntry, until time.Time) {
	// Adjacent S3 publications tend to expire a few milliseconds apart.
	// Coalesce their checks without ever moving a deadline earlier. A
	// tenant-local window avoids synchronized bursts across tenants.
	if window := min(10*time.Second, until.Sub(e.candidate.retiredAt)/4); window > 0 {
		latest := until.Add(window)
		if t.graceWake.Before(until) || t.graceWake.After(latest) {
			t.graceWake = latest
		}
		until = t.graceWake
	}
	e.reason, e.delay, e.retryAt = indexGCRetryRecheck, 0, until
	t.attachDeferred(e)
}

func (q *indexGCCandidateQueue) deferUntil(tenant string, candidate indexGCCandidate, until time.Time) {
	q.mu.Lock()
	defer q.mu.Unlock()
	t, e := q.matchLocked(tenant, candidate)
	if e == nil {
		return
	}
	t.preferRetry = !candidate.retry
	t.detach(e)
	t.waitForGrace(e, until)
}

func (s *TenantStore) PendingIndexGCWork(now time.Time) []IndexCandidateGCTenantState {
	if !s.indexCandidateGCEnabled(context.Background()) {
		return nil
	}
	q := &s.indexGCCandidates
	q.mu.Lock()
	states := make([]IndexCandidateGCTenantState, 0, len(q.tenants))
	for tenant, t := range q.tenants {
		states = append(states, t.workState(tenant, now))
	}
	q.mu.Unlock()
	return states
}

func (q *indexGCCandidateQueue) workState(tenant string, now time.Time) IndexCandidateGCTenantState {
	q.mu.Lock()
	defer q.mu.Unlock()
	if t := q.tenants[tenant]; t != nil {
		return t.workState(tenant, now)
	}
	return IndexCandidateGCTenantState{TenantID: tenant}
}

func (t *indexGCTenantQueue) workState(tenant string, now time.Time) IndexCandidateGCTenantState {
	s := IndexCandidateGCTenantState{TenantID: tenant, Pending: len(t.keys), Deferred: len(t.deadlines)}
	s.Ready = t.ready.Len() > 0 || t.eligibleRetry(now) != nil
	if len(t.deadlines) > 0 {
		s.NextRetryAt = t.deadlines[0].retryAt
	}
	return s
}

func (q *indexGCCandidateQueue) batch(tenant string, limit int) []indexGCCandidate {
	return q.batchAt(tenant, limit, time.Now())
}

func (q *indexGCCandidateQueue) batchAt(tenant string, limit int, now time.Time) []indexGCCandidate {
	q.mu.Lock()
	defer q.mu.Unlock()
	t := q.tenants[tenant]
	if t == nil || limit <= 0 {
		return nil
	}
	limit = min(limit, len(t.keys))
	capacity := limit
	if t.eligibleRetry(now) == nil {
		capacity = min(capacity, t.ready.Len())
		if capacity == 0 {
			return nil
		}
	}
	items := make([]indexGCCandidate, 0, capacity)
	// Temporarily detach selected retries, then restore their indexes. No
	// queue ownership/order is consumed until finish: dry runs and budget
	// exits remain safe. Work is O(batch size * log(queue size)), not O(queue).
	type selection struct {
		entry     *indexGCCandidateEntry
		nextEvent *indexGCCandidateEntry
	}
	var selected []selection
	ready := t.ready.Front()
	preferRetry := t.preferRetry
	for len(items) < limit {
		retry := t.eligibleRetry(now)
		var entry *indexGCCandidateEntry
		if retry != nil && (preferRetry || ready == nil) {
			entry = retry
			if selected == nil {
				selected = make([]selection, 0, min(limit, len(t.deadlines)))
			}
			selection := selection{entry: entry}
			if entry.event != nil && entry.event.Next() != nil {
				selection.nextEvent = entry.event.Next().Value.(*indexGCCandidateEntry)
			}
			t.detachDeferred(entry)
			selected = append(selected, selection)
		} else if ready != nil {
			entry = ready.Value.(*indexGCCandidateEntry)
			ready = ready.Next()
		} else {
			break
		}
		candidate := entry.candidate
		candidate.publicationGeneration = t.publicationGeneration
		candidate.readGeneration = t.readGeneration
		candidate.retry = entry.ready == nil
		items = append(items, candidate)
		preferRetry = !candidate.retry
	}
	// Restore in reverse removal order so event-list heads/generation order
	// are identical even when selected retries came from different indexes.
	for i := len(selected) - 1; i >= 0; i-- {
		selection := selected[i]
		t.attachDeferred(selection.entry)
		if selection.nextEvent != nil {
			if selection.entry.reason == indexGCRetryReadView {
				t.readWait.MoveBefore(selection.entry.event, selection.nextEvent.event)
			} else {
				t.rootWait.MoveBefore(selection.entry.event, selection.nextEvent.event)
			}
		}
	}
	return items
}

func (q *indexGCCandidateQueue) finish(tenant string, candidate indexGCCandidate, remove bool) {
	if !remove {
		q.finishRetry(tenant, candidate, indexGCRetryRecheck, nil, 0, time.Now())
		return
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	t, entry := q.matchLocked(tenant, candidate)
	if entry == nil {
		return
	}
	t.preferRetry = !candidate.retry
	t.detach(entry)
	t.trimHeaps()
	delete(t.keys, candidate.key)
	t.trimKeys()
	q.count--
	t.bytes -= entry.candidate.bytes
	q.bytes -= entry.candidate.bytes
	if len(t.keys) == 0 {
		delete(q.tenants, tenant)
	}
}

func (q *indexGCCandidateQueue) matchLocked(tenant string, candidate indexGCCandidate) (*indexGCTenantQueue, *indexGCCandidateEntry) {
	t := q.tenants[tenant]
	if t == nil {
		return nil, nil
	}
	e := t.keys[candidate.key]
	if e == nil || e.candidate.serial != candidate.serial {
		return t, nil
	}
	return t, e
}

func (q *indexGCCandidateQueue) finishRetry(tenant string, candidate indexGCCandidate, reason indexGCRetryReason, barrier *GCReadViewBarrier, blockedVersion int64, now time.Time) {
	q.mu.Lock()
	defer q.mu.Unlock()
	t, e := q.matchLocked(tenant, candidate)
	if e == nil && reason == indexGCRetryError && t != nil {
		// Publication can refresh the serial during any failing attempt.
		// Preserve the new hint but still cool down this known I/O failure,
		// otherwise high-rate duplicates could suppress every backoff. Do
		// not replace an already newer error deadline or cross purge/recreate.
		if newer := t.keys[candidate.key]; newer != nil &&
			newer.candidate.incarnation == candidate.incarnation &&
			!(newer.ready == nil && newer.reason == indexGCRetryError && newer.retryAt.After(now)) {
			e = newer
		}
	}
	if e == nil {
		return
	}
	t.preferRetry = !candidate.retry
	// A wake observed during validation must not be overwritten by the
	// result of that older attempt. File validation will run again normally.
	eventDuringRun := reason == indexGCRetryRootChanged && candidate.publicationGeneration != t.publicationGeneration ||
		reason == indexGCRetryVersion && candidate.publicationGeneration != t.publicationGeneration && t.publishedVersion > blockedVersion ||
		reason == indexGCRetryReadView && (candidate.readGeneration != t.readGeneration || barrier != nil && !barrier.Pending())
	if eventDuringRun {
		t.makeReady(e)
		t.trimHeaps()
		q.signalLocked()
		return
	}
	delay := e.delay
	if e.reason != reason || delay == 0 {
		delay = 2 * time.Second
		if reason == indexGCRetryError {
			delay = 5 * time.Second
		}
	} else {
		delay *= 2
	}
	maximum := 30 * time.Second
	if reason == indexGCRetryError {
		maximum = time.Minute
	}
	t.detach(e)
	e.reason, e.delay, e.retryAt = reason, min(delay, maximum), now.Add(min(delay, maximum))
	e.blockedVersion = blockedVersion
	switch reason {
	case indexGCRetryReadView:
		e.generation = t.readGeneration
		t.readBarrier = t.readBarrier.Merge(barrier)
	case indexGCRetryRootChanged:
		e.generation = t.publicationGeneration
	}
	t.attachDeferred(e)
}

// Publication/read-release hooks do constant queue work. The background batch
// lazily selects eligible entries via indexed heads; a foreground publisher
// never walks thousands of deferred hints while holding this mutex.
func (q *indexGCCandidateQueue) published(tenant string, version int64) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.publishedLocked(tenant, version)
}

func (q *indexGCCandidateQueue) publishedLocked(tenant string, version int64) {
	if t := q.tenants[tenant]; t != nil {
		t.publicationGeneration++
		t.publishedVersion = max(t.publishedVersion, version)
		if t.rootWait.Len() > 0 || len(t.versions) > 0 && t.versions[0].blockedVersion < t.publishedVersion {
			q.signalLocked()
		}
	}
}

func (q *indexGCCandidateQueue) readViewsReleased(tenant string) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if t := q.tenants[tenant]; t != nil && t.readWait.Len() > 0 && t.readBarrier != nil && !t.readBarrier.Pending() {
		t.readGeneration++
		t.readBarrier = nil
		q.signalLocked()
	}
}

func (q *indexGCCandidateQueue) discardTenant(tenant string) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if t := q.tenants[tenant]; t != nil {
		q.bytes -= t.bytes
		q.count -= len(t.keys)
		delete(q.tenants, tenant)
	}
}

func (t *indexGCTenantQueue) makeReady(e *indexGCCandidateEntry) {
	if e.ready != nil {
		return
	}
	t.detachDeferred(e)
	e.ready = t.ready.PushBack(e)
}

func (t *indexGCTenantQueue) detach(e *indexGCCandidateEntry) {
	if e.ready != nil {
		t.ready.Remove(e.ready)
		e.ready = nil
	} else {
		t.detachDeferred(e)
	}
}

func (t *indexGCTenantQueue) detachDeferred(e *indexGCCandidateEntry) {
	if e.deadlineIndex >= 0 {
		heap.Remove(&t.deadlines, e.deadlineIndex)
	}
	if e.versionIndex >= 0 {
		heap.Remove(&t.versions, e.versionIndex)
	}
	if e.event != nil {
		if e.reason == indexGCRetryReadView {
			t.readWait.Remove(e.event)
		} else {
			t.rootWait.Remove(e.event)
		}
		e.event = nil
	}
}

func (t *indexGCTenantQueue) attachDeferred(e *indexGCCandidateEntry) {
	heap.Push(&t.deadlines, e)
	switch e.reason {
	case indexGCRetryReadView:
		e.event = t.readWait.PushBack(e)
	case indexGCRetryRootChanged:
		e.event = t.rootWait.PushBack(e)
	case indexGCRetryVersion:
		heap.Push(&t.versions, e)
	}
}

func (t *indexGCTenantQueue) eligibleRetry(now time.Time) *indexGCCandidateEntry {
	var chosen *indexGCCandidateEntry
	consider := func(e *indexGCCandidateEntry) {
		if chosen == nil || indexGCRetryBefore(e, chosen) {
			chosen = e
		}
	}
	if len(t.deadlines) > 0 && !t.deadlines[0].retryAt.After(now) {
		consider(t.deadlines[0])
	}
	if first := t.readWait.Front(); first != nil {
		if e := first.Value.(*indexGCCandidateEntry); e.generation < t.readGeneration {
			consider(e)
		}
	}
	if first := t.rootWait.Front(); first != nil {
		if e := first.Value.(*indexGCCandidateEntry); e.generation < t.publicationGeneration {
			consider(e)
		}
	}
	if len(t.versions) > 0 && t.versions[0].blockedVersion < t.publishedVersion {
		consider(t.versions[0])
	}
	return chosen
}

func indexGCRetryBefore(a, b *indexGCCandidateEntry) bool {
	if a.retryAt.Equal(b.retryAt) {
		return a.candidate.serial < b.candidate.serial
	}
	return a.retryAt.Before(b.retryAt)
}

type indexGCDeadlineHeap []*indexGCCandidateEntry

func (h indexGCDeadlineHeap) Len() int           { return len(h) }
func (h indexGCDeadlineHeap) Less(i, j int) bool { return indexGCRetryBefore(h[i], h[j]) }
func (h indexGCDeadlineHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].deadlineIndex, h[j].deadlineIndex = i, j
}
func (h *indexGCDeadlineHeap) Push(x any) {
	e := x.(*indexGCCandidateEntry)
	e.deadlineIndex = len(*h)
	*h = append(*h, e)
}
func (h *indexGCDeadlineHeap) Pop() any {
	last := len(*h) - 1
	e := (*h)[last]
	(*h)[last] = nil
	*h = (*h)[:last]
	e.deadlineIndex = -1
	return e
}

type indexGCVersionHeap []*indexGCCandidateEntry

func (h indexGCVersionHeap) Len() int { return len(h) }
func (h indexGCVersionHeap) Less(i, j int) bool {
	if h[i].blockedVersion == h[j].blockedVersion {
		return indexGCRetryBefore(h[i], h[j])
	}
	return h[i].blockedVersion < h[j].blockedVersion
}
func (h indexGCVersionHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].versionIndex, h[j].versionIndex = i, j
}
func (h *indexGCVersionHeap) Push(x any) {
	e := x.(*indexGCCandidateEntry)
	e.versionIndex = len(*h)
	*h = append(*h, e)
}
func (h *indexGCVersionHeap) Pop() any {
	last := len(*h) - 1
	e := (*h)[last]
	(*h)[last] = nil
	*h = (*h)[:last]
	e.versionIndex = -1
	return e
}

// Shrink only on background completion. Foreground adds/events never copy an
// entire tenant queue, and empty/mostly empty heaps cannot retain capacity
// accumulated by a formerly large tenant indefinitely.
func (t *indexGCTenantQueue) trimHeaps() {
	if len(t.deadlines) == 0 {
		t.deadlines = nil
	} else if cap(t.deadlines) > 64 && len(t.deadlines) < cap(t.deadlines)/4 {
		h := make(indexGCDeadlineHeap, len(t.deadlines), len(t.deadlines)*2)
		copy(h, t.deadlines)
		t.deadlines = h
	}
	if len(t.versions) == 0 {
		t.versions = nil
	} else if cap(t.versions) > 64 && len(t.versions) < cap(t.versions)/4 {
		h := make(indexGCVersionHeap, len(t.versions), len(t.versions)*2)
		copy(h, t.versions)
		t.versions = h
	}
	if t.readWait.Len() == 0 {
		t.readBarrier = nil
	}
}

func (t *indexGCTenantQueue) trimKeys() {
	if t.keyCapacity > 64 && len(t.keys) < t.keyCapacity/4 {
		keys := make(map[string]*indexGCCandidateEntry, len(t.keys))
		for key, entry := range t.keys {
			keys[key] = entry
		}
		t.keys = keys
		t.keyCapacity = len(keys)
	}
}
