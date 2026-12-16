package storage

import (
	"container/heap"
	"time"
)

type ingestTenantFlush struct {
	tenantID string
	items    []*ingestPending
}

type ingestWorkerCompletion struct {
	tenantID string
	maxLSN   uint64
	retry    []*ingestPending
}

type ingestForceRequest struct {
	tenantID   string
	throughLSN uint64
	recovered  bool
	pending    *ingestPending // a wait=committed request skips batching only
}

// A burst with concurrent admission should begin publishing before the
// pressure window closes. A trailing partial group can then drain promptly.
const walBurstRequests = 12

type ingestTenantQueue struct {
	burst          bool
	joinUntil      time.Time
	waitUntil      time.Time
	tenantID       string
	items          []*ingestPending
	bytes          int64
	deadline       time.Time
	retryAt        time.Time
	index          int
	retryNotBefore time.Time
}

// Keep the first ready time while workers are busy. Resetting it on every
// admission can starve a continuously full queue behind newer tenants.
func (q *ingestTenantQueue) expedite(now time.Time) {
	q.joinUntil, q.waitUntil = time.Time{}, time.Time{}
	if now.Before(q.deadline) {
		q.deadline = now
	}
	q.deadline = maxDeadline(q.deadline, maxDeadline(q.retryAt, q.retryNotBefore))
}

// Synchronous waits skip the batching timer. Preserve only the short
// handoff for acceptances already in progress on this tenant. If there
// are none, nextQueue dispatches immediately.
func (q *ingestTenantQueue) expediteWait(now time.Time) {
	until := q.waitUntil
	q.expedite(now)
	q.waitUntil = until
}

type ingestDeadlineHeap []*ingestTenantQueue

func (h ingestDeadlineHeap) Len() int { return len(h) }

func (h ingestDeadlineHeap) Less(i, j int) bool { return h[i].deadline.Before(h[j].deadline) }

func (h ingestDeadlineHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index = i
	h[j].index = j
}

func (h *ingestDeadlineHeap) Push(value any) {
	queue := value.(*ingestTenantQueue)
	queue.index = len(*h)
	*h = append(*h, queue)
}

func (h *ingestDeadlineHeap) Pop() any {
	old := *h
	last := len(old) - 1
	queue := old[last]
	old[last] = nil
	queue.index = -1
	*h = old[:last]
	return queue
}

func (s *IngestService) schedule(recovered ...*ingestPending) {
	defer close(s.schedulerOK)
	defer close(s.readyCh)
	queues := map[string]*ingestTenantQueue{}
	burstRequests := walBurstRequests
	var joinWindow time.Duration
	// A small, latency-oriented window often contains just a handful of
	// concurrent writers. Start a full admission window without waiting
	// another object-store round trip. Keep long bulk intervals unchanged.
	s3 := s.wal != nil && s.wal.s3IngestOptimizations
	if s3 && s.config.FlushInterval <= time.Second {
		burstRequests = 4
		if s.config.AdaptiveFlush {
			joinWindow = min(3*s.config.FlushInterval, 350*time.Millisecond)
		}
	}
	// Presence serializes each tenant. The value carries burst mode through
	// overlapping partial groups until the tenant has no follow-up queue.
	busy := map[string]bool{}
	forceThrough := map[string]uint64{}
	forceRetry := map[string]bool{}
	awaitingAdmission := map[uint64]*ingestPending{}
	nextAcceptedSequence := uint64(1)
	deadlines := ingestDeadlineHeap{}
	heap.Init(&deadlines)
	timer := time.NewTimer(time.Hour)
	if !timer.Stop() {
		<-timer.C
	}
	draining := false
	shutdownCh := s.shutdownCh
	pushOrFix := func(queue *ingestTenantQueue) {
		if _, active := busy[queue.tenantID]; active {
			return
		}
		if queue.index < 0 {
			heap.Push(&deadlines, queue)
		} else {
			heap.Fix(&deadlines, queue.index)
		}
	}
	enqueue := func(pending *ingestPending) {
		tenantID := pending.envelope.TenantID
		queue := queues[tenantID]
		if queue == nil {
			interval := s.config.FlushInterval
			if busy[tenantID] {
				interval = min(interval, 50*time.Millisecond)
			}
			queue = &ingestTenantQueue{
				burst:    busy[tenantID],
				tenantID: tenantID,
				deadline: pending.localAcceptedAt().Add(interval),
				index:    -1,
			}
			if draining || pending.envelope.Request.FullSync {
				queue.deadline = time.Now()
			} else if s3 && s.config.AdaptiveFlush && pending.acceptedSequence > 0 {
				now := time.Now()
				queue.waitUntil = now.Add(min(interval, 50*time.Millisecond))
				if joinWindow > 0 {
					queue.joinUntil = now.Add(joinWindow)
					// A slow acceptance may already have consumed the interval.
					// Give peers released by this PUT a chance to enter admission.
					queue.deadline = maxDeadline(queue.deadline, now.Add(min(interval/4, 15*time.Millisecond)))
				}
			}
			queues[tenantID] = queue
			pushOrFix(queue)
		}
		queue.items = append(queue.items, pending)
		queue.bytes += pending.bytes
		fullBurst := s.config.AdaptiveFlush && len(queue.items) >= burstRequests
		queue.burst = queue.burst || fullBurst
		if fullBurst ||
			len(queue.items) >= s.config.FlushMaxRequests ||
			queue.bytes >= s.config.FlushMaxBytes ||
			pending.envelope.Request.FullSync ||
			(pending.acceptedLSN <= forceThrough[tenantID] && queue.items[0].retryAttempts == 0) {
			queue.expedite(time.Now())
			pushOrFix(queue)
		} else if pending.flushRequested {
			queue.expediteWait(time.Now())
			pushOrFix(queue)
		}
	}
	admit := func(pending *ingestPending) {
		if pending.acceptedSequence == 0 {
			// Recovered records were already sorted by their persisted LSN.
			enqueue(pending)
			return
		}
		// WAL append responses can resume their callers in a different order.
		// This process-local sequence excludes prepared and terminal records.
		awaitingAdmission[pending.acceptedSequence] = pending
		for awaitingAdmission[nextAcceptedSequence] != nil {
			next := awaitingAdmission[nextAcceptedSequence]
			delete(awaitingAdmission, nextAcceptedSequence)
			nextAcceptedSequence++
			if !next.skipSequence {
				enqueue(next)
			}
		}
	}

	// Install the entire recovered cohort before dispatching an expired queue.
	// A prepared batch must not be split while its durable plan is replayed.
	for _, pending := range recovered {
		admit(pending)
	}
	recovered = nil

	resetTimer := func() <-chan time.Time {
		if deadlines.Len() == 0 {
			return nil
		}
		delay := time.Until(deadlines[0].deadline)
		if delay < 0 {
			delay = 0
		}
		timer.Reset(delay)
		return timer.C
	}
	stopTimer := func() {
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
	}
	nextQueue := func(now time.Time) *ingestTenantQueue {
		for deadlines.Len() > 0 && !deadlines[0].deadline.After(now) {
			q := deadlines[0]
			// A slow PUT can consume the whole interval before admission.
			// Briefly wait only for an already in-flight peer of this tenant.
			// No new writer can extend the original cohort deadline.
			until := maxDeadline(q.joinUntil, q.waitUntil)
			if !draining && now.Before(until) && s.hasJoiningAcceptance(q.tenantID, len(q.items)) {
				q.deadline = now.Add(5 * time.Millisecond)
				if q.deadline.After(until) {
					q.deadline = until
				}
				heap.Fix(&deadlines, 0)
				continue
			}
			return q
		}
		return nil
	}

	for {
		// Collect already accepted work before dispatching an expired queue.
		// A bounded drain keeps completion, force and shutdown handling live.
		for range min(len(s.enqueueCh), max(1, s.config.FlushMaxRequests)) {
			select {
			case pending := <-s.enqueueCh:
				admit(pending)
			case <-s.runCtx.Done():
				return
			}
		}
		queue := nextQueue(time.Now())
		var readyCh chan ingestTenantFlush
		var flush ingestTenantFlush
		var dispatchedBytes int64
		if queue != nil {
			readyCh = s.readyCh
			items := queue.items
			if s3 && len(items) > 1 {
				s.mu.RLock()
				if end := s.nextFlushGroupSize(items); end < len(items) {
					// A retry may append to the worker's slice. Keep the
					// undispatched suffix exclusively owned by the scheduler.
					items = items[:end:end]
					for _, item := range items {
						dispatchedBytes += item.bytes
					}
				}
				s.mu.RUnlock()
			}
			flush = ingestTenantFlush{tenantID: queue.tenantID, items: items}
		}
		if draining && len(queues) == 0 && len(busy) == 0 && len(s.enqueueCh) == 0 && len(awaitingAdmission) == 0 {
			return
		}
		stopTimer()
		var timerCh <-chan time.Time
		if queue == nil {
			timerCh = resetTimer()
		}
		select {
		case readyCh <- flush:
			// Keep completion handling live when the worker queue is full.
			heap.Pop(&deadlines)
			if len(flush.items) == len(queue.items) {
				delete(queues, queue.tenantID)
			} else {
				// Give already-ready tenants a turn before publishing another
				// group. Completion will prepend any retries to this suffix.
				queue.items = queue.items[len(flush.items):]
				queue.bytes -= dispatchedBytes
				queue.deadline = time.Now()
				queue.joinUntil, queue.waitUntil = time.Time{}, time.Time{}
				queue.retryAt, queue.retryNotBefore = time.Time{}, time.Time{}
			}
			busy[queue.tenantID] = queue.burst
		case pending := <-s.enqueueCh:
			admit(pending)
		case force := <-s.forceCh:
			if force.pending != nil {
				force.pending.flushRequested = true
				if queue := queues[force.tenantID]; queue != nil && queue.items[0].acceptedLSN <= force.throughLSN {
					queue.expediteWait(time.Now())
					pushOrFix(queue)
				}
				continue
			}
			forceThrough[force.tenantID] = max(forceThrough[force.tenantID], force.throughLSN)
			if _, active := busy[force.tenantID]; active && (force.recovered || !s.commitTailBlocked(force.tenantID)) {
				forceRetry[force.tenantID] = true
			}
			if queue := queues[force.tenantID]; queue != nil {
				if force.recovered {
					queue.retryNotBefore = time.Time{}
				}
				queue.retryAt = time.Time{}
				queue.expedite(time.Now())
				pushOrFix(queue)
			}
		case completion := <-s.completeCh:
			delete(busy, completion.tenantID)
			forced := forceRetry[completion.tenantID]
			delete(forceRetry, completion.tenantID)
			if len(completion.retry) > 0 {
				retryDeadline := time.Now().Add(s.ingestRetryDelay(completion.retry[0]))
				queue := queues[completion.tenantID]
				if queue == nil {
					queue = &ingestTenantQueue{
						tenantID: completion.tenantID,
						deadline: retryDeadline,
						index:    -1,
					}
					queues[completion.tenantID] = queue
				} else {
					queue.deadline = retryDeadline
				}
				queue.joinUntil, queue.waitUntil = time.Time{}, time.Time{}
				if _, blocked := findBackpressureReason(completion.retry[0].err, backpressureReasonCommitTailTooLong); blocked && !forced {
					queue.retryNotBefore = retryDeadline
				}
				queue.items = append(append([]*ingestPending(nil), completion.retry...), queue.items...)
				for _, pending := range completion.retry {
					queue.bytes += pending.bytes
				}
				// A force received during this flush must survive a failed attempt,
				// but only bypass backoff once so persistent faults cannot spin.
				if forced {
					queue.retryNotBefore = time.Time{}
					queue.deadline = time.Now()
				} else {
					queue.retryAt = retryDeadline
				}
				pushOrFix(queue)
			} else if queue := queues[completion.tenantID]; queue != nil {
				if forced || draining {
					queue.retryAt = time.Time{}
					queue.expedite(time.Now())
				} else if !queue.joinUntil.IsZero() && queue.deadline.Before(time.Now()) {
					// A partial follow-up waited behind its predecessor. Avoid
					// permanently splitting a closed group of concurrent clients
					// into two alternating, smaller publications after a slow PUT.
					now := time.Now()
					queue.joinUntil = now.Add(joinWindow)
					queue.deadline = now.Add(min(s.config.FlushInterval/2, 40*time.Millisecond))
				}
				pushOrFix(queue)
			} else {
				if through, ok := forceThrough[completion.tenantID]; ok && completion.maxLSN >= through {
					delete(forceThrough, completion.tenantID)
				}
			}
		case <-timerCh:
		case <-shutdownCh:
			draining = true
			shutdownCh = nil
			now := time.Now()
			for _, queue := range queues {
				queue.deadline = now
			}
			heap.Init(&deadlines)
		case <-s.runCtx.Done():
			return
		}
	}
}

func (s *IngestService) hasJoiningAcceptance(tenantID string, queued int) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.loadByTenant[tenantID].pending > queued {
		return true
	}
	for _, flight := range s.accepting {
		if flight.tenantID == tenantID {
			return true
		}
	}
	return false
}

func (s *IngestService) runWorker() {
	defer s.workers.Done()
	for flush := range s.readyCh {
		var maxLSN uint64
		for _, item := range flush.items {
			if item.acceptedLSN > maxLSN {
				maxLSN = item.acceptedLSN
			}
		}
		retry := s.flushTenant(flush.items)
		select {
		case s.completeCh <- ingestWorkerCompletion{tenantID: flush.tenantID, maxLSN: maxLSN, retry: retry}:
		case <-s.runCtx.Done():
			return
		}
	}
}
