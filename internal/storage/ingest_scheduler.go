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
	tenantID       string
	items          []*ingestPending
	bytes          int64
	deadline       time.Time
	retryAt        time.Time
	index          int
	retryNotBefore time.Time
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
	queue.index = -1
	*h = old[:last]
	return queue
}

func (s *IngestService) schedule(recovered ...*ingestPending) {
	defer close(s.schedulerOK)
	defer close(s.readyCh)
	queues := map[string]*ingestTenantQueue{}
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
				deadline: pending.envelope.AcceptedAt.Add(interval),
				index:    -1,
			}
			if draining || pending.envelope.Request.FullSync {
				queue.deadline = time.Now()
			}
			queues[tenantID] = queue
			pushOrFix(queue)
		}
		queue.items = append(queue.items, pending)
		queue.bytes += pending.bytes
		fullBurst := s.config.AdaptiveFlush && len(queue.items) >= walBurstRequests
		queue.burst = queue.burst || fullBurst
		if fullBurst ||
			len(queue.items) >= s.config.FlushMaxRequests ||
			queue.bytes >= s.config.FlushMaxBytes ||
			pending.envelope.Request.FullSync ||
			pending.flushRequested ||
			(pending.acceptedLSN <= forceThrough[tenantID] && queue.items[0].retryAttempts == 0) {
			queue.deadline = maxDeadline(time.Now(), queue.retryNotBefore)
			if queue.deadline.Before(queue.retryAt) {
				queue.deadline = queue.retryAt
			}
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
		if deadlines.Len() == 0 || deadlines[0].deadline.After(now) {
			return nil
		}
		return deadlines[0]
	}

	for _, pending := range recovered {
		admit(pending)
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
		if queue != nil {
			readyCh = s.readyCh
			flush = ingestTenantFlush{tenantID: queue.tenantID, items: queue.items}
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
			delete(queues, queue.tenantID)
			busy[queue.tenantID] = queue.burst
		case pending := <-s.enqueueCh:
			admit(pending)
		case force := <-s.forceCh:
			if force.pending != nil {
				force.pending.flushRequested = true
				if queue := queues[force.tenantID]; queue != nil && queue.items[0].acceptedLSN <= force.throughLSN {
					now := time.Now()
					if queue.deadline.After(now) && !queue.retryAt.After(now) && !queue.retryNotBefore.After(now) {
						queue.deadline = now
						pushOrFix(queue)
					}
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
				queue.deadline = maxDeadline(time.Now(), queue.retryNotBefore)
				queue.retryAt = time.Time{}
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
				if forced {
					queue.deadline = time.Now()
					queue.retryAt = time.Time{}
				} else if draining {
					queue.deadline = time.Now()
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
