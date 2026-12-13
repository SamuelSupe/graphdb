package storage

import (
	"sync"
	"time"
)

const (
	MaintenanceCommitTail = "commit_tail"
	MaintenanceIndexGap   = "index_gap"
	maxMaintenanceHints   = 256
)

// MaintenanceHint is a best-effort wakeup, not durable work. The periodic
// manifest/index scan remains authoritative after overflow or restart.
type MaintenanceHint struct {
	TenantID string
	Reason   string
	QueuedAt time.Time
}

type maintenanceHintQueue struct {
	priorityBurst int
	mu            sync.Mutex
	wake          chan struct{}
	pending       []MaintenanceHint
	active        map[[2]string]bool
}

func (q *maintenanceHintQueue) initLocked() {
	if q.wake == nil {
		q.wake = make(chan struct{}, 1)
		q.active = make(map[[2]string]bool)
	}
}

func (s *TenantStore) RequestMaintenance(tenantID, reason string) {
	if tenantID == "" || (reason != MaintenanceCommitTail && reason != MaintenanceIndexGap) {
		return
	}
	q := &s.maintenanceHints
	q.mu.Lock()
	defer q.mu.Unlock()
	q.initLocked()
	key := [2]string{tenantID, reason}
	if q.active[key] {
		return
	}
	if len(q.active) >= maxMaintenanceHints && reason == MaintenanceCommitTail {
		// Pending index work must not crowd out a newly blocked WAL tenant.
		for i := len(q.pending) - 1; i >= 0; i-- {
			if queued := q.pending[i]; queued.Reason == MaintenanceIndexGap {
				delete(q.active, [2]string{queued.TenantID, queued.Reason})
				q.pending = append(q.pending[:i], q.pending[i+1:]...)
				break
			}
		}
	}
	if len(q.active) >= maxMaintenanceHints {
		return
	}
	q.active[key] = true
	q.pending = append(q.pending, MaintenanceHint{TenantID: tenantID, Reason: reason, QueuedAt: time.Now()})
	select {
	case q.wake <- struct{}{}:
	default:
	}
}

func (s *TenantStore) MaintenanceWake() <-chan struct{} {
	q := &s.maintenanceHints
	q.mu.Lock()
	defer q.mu.Unlock()
	q.initLocked()
	return q.wake
}

func (s *TenantStore) TakeMaintenanceHint() (MaintenanceHint, bool) {
	q := &s.maintenanceHints
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.pending) == 0 {
		return MaintenanceHint{}, false
	}
	index := 0
	// Prefer blocked writers but grant the oldest request a turn after
	// eight consecutive priority dispatches.
	if q.priorityBurst < 8 {
		for i, hint := range q.pending {
			if hint.Reason == MaintenanceCommitTail {
				index = i
				break
			}
		}
	}
	if index == 0 {
		q.priorityBurst = 0
	} else {
		q.priorityBurst++
	}
	hint := q.pending[index]
	q.pending = append(q.pending[:index], q.pending[index+1:]...)
	return hint, true
}

func (s *TenantStore) CompleteMaintenanceHint(hint MaintenanceHint) {
	q := &s.maintenanceHints
	q.mu.Lock()
	defer q.mu.Unlock()
	delete(q.active, [2]string{hint.TenantID, hint.Reason})
}
