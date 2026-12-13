package storage

import (
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	defaultCostTrackerMaxTenants    = 4096
	defaultLeaseThrashWindow        = 60 * time.Second
	defaultLeaseThrashHandoverLimit = 5
	costTrackerSystemBucket         = "_system"
	costTrackerHandoverRingSize     = 64
)

// TenantCostAndLeaseStats captures per-tenant object-storage API cost counters,
// data volume, and writer-lease contention/handover thrashing metrics.
type TenantCostAndLeaseStats struct {
	WriteGroups       map[string]ObjectWriteStats `json:"write_groups,omitempty"`
	TenantID          string                      `json:"tenant_id"`
	GetOps            uint64                      `json:"get_ops"`
	PutOps            uint64                      `json:"put_ops"`
	DeleteOps         uint64                      `json:"delete_ops"`
	ListOps           uint64                      `json:"list_ops"`
	HeadOps           uint64                      `json:"head_ops"`
	RangeGetOps       uint64                      `json:"range_get_ops"`
	TotalAPIOps       uint64                      `json:"total_api_ops"`
	BytesRead         uint64                      `json:"bytes_read"`
	BytesWritten      uint64                      `json:"bytes_written"`
	LeaseAcquires     uint64                      `json:"lease_acquires"`
	LeaseHandovers    uint64                      `json:"lease_handovers"`
	LeaseConflicts    uint64                      `json:"lease_conflicts"`
	RecentHandovers60 int                         `json:"recent_handovers_60s"`
	ThrashingDetected bool                        `json:"thrashing_detected"`
	LastLeaseOwner    string                      `json:"last_lease_owner,omitempty"`
}

// CostAndLeaseReport aggregates per-tenant S3 cost attribution, writer-lease
// thrashing alerts, unified block-cache hit rates, and write-cache pressure.
type CostAndLeaseReport struct {
	GeneratedAt      time.Time                 `json:"generated_at"`
	Totals           TenantCostAndLeaseStats   `json:"totals"`
	Tenants          []TenantCostAndLeaseStats `json:"tenants"`
	ThrashingTenants []string                  `json:"thrashing_tenants,omitempty"`
	BlockCache       *ImmutableBlockCacheStats `json:"block_cache,omitempty"`
	WriteCache       WriteCacheStats           `json:"write_cache"`
}

// ObjectWriteStats counts logical PUT attempts and successful payload bytes.
// Shared WAL objects are accounted to the system bucket.
type ObjectWriteStats struct {
	Puts  uint64 `json:"puts"`
	Bytes uint64 `json:"bytes"`
}

var writeGroups = [...]string{"wal", "commit", "receipt", "index", "snapshot", "other"}

func objectWriteGroup(key string) int {
	switch {
	case strings.Contains(key, "/wal/writers/") || strings.HasPrefix(key, "wal/writers/"):
		return 0
	case strings.Contains(key, "/commits/") || strings.HasSuffix(key, "/manifest.parquet"):
		return 1
	case strings.Contains(key, "/ingest/") || strings.Contains(key, "/idempotency/"):
		return 2
	case strings.Contains(key, "/indexes/") || strings.Contains(key, "/reverse-index/"):
		return 3
	case strings.Contains(key, "/snapshots/"):
		return 4
	default:
		return 5
	}
}

type tenantCostEntry struct {
	writes         [len(writeGroups)]struct{ puts, bytes atomic.Uint64 }
	getOps         atomic.Uint64
	putOps         atomic.Uint64
	deleteOps      atomic.Uint64
	listOps        atomic.Uint64
	headOps        atomic.Uint64
	rangeGetOps    atomic.Uint64
	bytesRead      atomic.Uint64
	bytesWritten   atomic.Uint64
	leaseAcquires  atomic.Uint64
	leaseHandovers atomic.Uint64
	leaseConflicts atomic.Uint64

	leaseMu       sync.Mutex
	lastOwner     string
	lastEpoch     int64
	handoverRing  [costTrackerHandoverRingSize]int64
	handoverHead  int
	handoverCount int
}

// TenantCostTracker maintains lock-free, zero-allocation per-tenant S3 API cost
// attribution and bounded sliding-window writer-lease thrashing detection.
type TenantCostTracker struct {
	// readMap holds an immutable copy-on-write snapshot map so the hot
	// RecordObjectOp path never acquires any mutex or boxes map keys.
	readMap      atomic.Pointer[map[string]*tenantCostEntry]
	createMu     sync.Mutex
	systemUsed   atomic.Bool
	systemEntry  tenantCostEntry
	maxTenants   int
	thrashWindow time.Duration
	thrashLimit  int
}

func NewTenantCostTracker() *TenantCostTracker {
	t := &TenantCostTracker{
		maxTenants:   defaultCostTrackerMaxTenants,
		thrashWindow: defaultLeaseThrashWindow,
		thrashLimit:  defaultLeaseThrashHandoverLimit,
	}
	empty := make(map[string]*tenantCostEntry)
	t.readMap.Store(&empty)
	return t
}

func (t *TenantCostTracker) entry(tenantID string) *tenantCostEntry {
	if tenantID == "" || tenantID == costTrackerSystemBucket {
		t.systemUsed.Store(true)
		return &t.systemEntry
	}
	if m := t.readMap.Load(); m != nil {
		if e, ok := (*m)[tenantID]; ok {
			return e
		}
	}
	t.createMu.Lock()
	defer t.createMu.Unlock()
	old := t.readMap.Load()
	if old != nil {
		if e, ok := (*old)[tenantID]; ok {
			return e
		}
		if len(*old) >= t.maxTenants {
			// Bound cardinality strictly by routing overflow into _system bucket.
			t.systemUsed.Store(true)
			return &t.systemEntry
		}
	}
	nextLen := 1
	if old != nil {
		nextLen = len(*old) + 1
	}
	next := make(map[string]*tenantCostEntry, nextLen)
	if old != nil {
		for k, v := range *old {
			next[k] = v
		}
	}
	e := &tenantCostEntry{}
	next[tenantID] = e
	t.readMap.Store(&next)
	return e
}

func (t *TenantCostTracker) RecordObjectOp(operation, key string, bytesRead, bytesWritten int64) {
	if t == nil {
		return
	}
	e := t.entry(objectKeyTenant(key))
	switch operation {
	case "get", "get_with_meta":
		e.getOps.Add(1)
	case "put", "put_conditional":
		e.putOps.Add(1)
		group := &e.writes[objectWriteGroup(key)]
		group.puts.Add(1)
		if bytesWritten > 0 {
			group.bytes.Add(uint64(bytesWritten))
		}
	case "delete", "delete_conditional", "delete_batch":
		e.deleteOps.Add(1)
	case "list", "list_page":
		e.listOps.Add(1)
	case "head":
		e.headOps.Add(1)
	case "read_file":
		e.rangeGetOps.Add(1)
	}
	if bytesRead > 0 {
		e.bytesRead.Add(uint64(bytesRead))
	}
	if bytesWritten > 0 {
		e.bytesWritten.Add(uint64(bytesWritten))
	}
}

func (e *tenantCostEntry) appendHandoverLocked(now time.Time) {
	e.handoverRing[e.handoverHead] = now.UnixNano()
	e.handoverHead = (e.handoverHead + 1) % costTrackerHandoverRingSize
	if e.handoverCount < costTrackerHandoverRingSize {
		e.handoverCount++
	}
}

func (e *tenantCostEntry) countRecentHandoversLocked(now time.Time, window time.Duration) int {
	cutoff := now.Add(-window).UnixNano()
	n := 0
	for i := 0; i < e.handoverCount; i++ {
		if e.handoverRing[i] >= cutoff {
			n++
		}
	}
	return n
}

func (t *TenantCostTracker) RecordLeaseAcquire(tenantID, prevOwner, newOwner string, now time.Time) {
	t.RecordLeaseAcquireWithEpoch(tenantID, prevOwner, newOwner, 0, now)
}

func (t *TenantCostTracker) RecordLeaseAcquireWithEpoch(tenantID, prevOwner, newOwner string, epoch int64, now time.Time) {
	if t == nil || tenantID == "" {
		return
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	e := t.entry(tenantID)
	e.leaseAcquires.Add(1)
	e.leaseMu.Lock()
	effectivePrev := prevOwner
	if effectivePrev == "" {
		effectivePrev = e.lastOwner
	}
	handover := false
	if effectivePrev != "" && newOwner != "" && effectivePrev != newOwner {
		handover = true
	} else if epoch > 0 && e.lastEpoch > 0 && epoch > e.lastEpoch+1 {
		// An epoch jump > 1 for the same writer proves another writer acquired
		// and held at least one intervening fence epoch in coordinated mode.
		handover = true
	}
	if handover {
		e.leaseHandovers.Add(1)
		e.appendHandoverLocked(now)
	}
	if newOwner != "" {
		e.lastOwner = newOwner
	}
	if epoch > e.lastEpoch {
		e.lastEpoch = epoch
	}
	e.leaseMu.Unlock()
}

// RecordObservedLeaseOwner records an active external lease owner discovered
// during ErrLeaseHeld conflict handling so subsequent local acquisition in
// coordinated mode accurately detects ownership handovers and thrashing.
func (t *TenantCostTracker) RecordObservedLeaseOwner(tenantID, ownerID string, epoch int64) {
	if t == nil || tenantID == "" || ownerID == "" {
		return
	}
	e := t.entry(tenantID)
	e.leaseMu.Lock()
	if epoch == 0 || epoch >= e.lastEpoch {
		e.lastOwner = ownerID
		if epoch > e.lastEpoch {
			e.lastEpoch = epoch
		}
	}
	e.leaseMu.Unlock()
}

func (t *TenantCostTracker) RecordLeaseConflict(tenantID string) {
	if t == nil || tenantID == "" {
		return
	}
	t.entry(tenantID).leaseConflicts.Add(1)
}

func (t *TenantCostTracker) snapshotEntry(tid string, e *tenantCostEntry, now time.Time) (TenantCostAndLeaseStats, bool) {
	e.leaseMu.Lock()
	recent := e.countRecentHandoversLocked(now, t.thrashWindow)
	lastOwner := e.lastOwner
	e.leaseMu.Unlock()

	getOps := e.getOps.Load()
	putOps := e.putOps.Load()
	deleteOps := e.deleteOps.Load()
	listOps := e.listOps.Load()
	headOps := e.headOps.Load()
	rangeGetOps := e.rangeGetOps.Load()
	totalOps := getOps + putOps + deleteOps + listOps + headOps + rangeGetOps
	isThrashing := recent >= t.thrashLimit
	var groups map[string]ObjectWriteStats
	for i, name := range writeGroups {
		w := &e.writes[i]
		if n := w.puts.Load(); n > 0 {
			if groups == nil {
				groups = make(map[string]ObjectWriteStats)
			}
			groups[name] = ObjectWriteStats{Puts: n, Bytes: w.bytes.Load()}
		}
	}
	return TenantCostAndLeaseStats{
		WriteGroups:       groups,
		TenantID:          tid,
		GetOps:            getOps,
		PutOps:            putOps,
		DeleteOps:         deleteOps,
		ListOps:           listOps,
		HeadOps:           headOps,
		RangeGetOps:       rangeGetOps,
		TotalAPIOps:       totalOps,
		BytesRead:         e.bytesRead.Load(),
		BytesWritten:      e.bytesWritten.Load(),
		LeaseAcquires:     e.leaseAcquires.Load(),
		LeaseHandovers:    e.leaseHandovers.Load(),
		LeaseConflicts:    e.leaseConflicts.Load(),
		RecentHandovers60: recent,
		ThrashingDetected: isThrashing,
		LastLeaseOwner:    lastOwner,
	}, isThrashing
}

func (t *TenantCostTracker) Snapshot(now time.Time) ([]TenantCostAndLeaseStats, TenantCostAndLeaseStats, []string) {
	if t == nil {
		return nil, TenantCostAndLeaseStats{TenantID: "_total"}, nil
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	m := t.readMap.Load()
	capHint := 0
	if m != nil {
		capHint = len(*m)
	}
	if t.systemUsed.Load() {
		capHint++
	}
	list := make([]TenantCostAndLeaseStats, 0, capHint)
	totals := TenantCostAndLeaseStats{TenantID: "_total"}
	var thrashing []string
	accumulate := func(tid string, e *tenantCostEntry) {
		st, isThrashing := t.snapshotEntry(tid, e, now)
		list = append(list, st)
		for name, delta := range st.WriteGroups {
			if totals.WriteGroups == nil {
				totals.WriteGroups = make(map[string]ObjectWriteStats)
			}
			sum := totals.WriteGroups[name]
			sum.Puts += delta.Puts
			sum.Bytes += delta.Bytes
			totals.WriteGroups[name] = sum
		}
		totals.GetOps += st.GetOps
		totals.PutOps += st.PutOps
		totals.DeleteOps += st.DeleteOps
		totals.ListOps += st.ListOps
		totals.HeadOps += st.HeadOps
		totals.RangeGetOps += st.RangeGetOps
		totals.TotalAPIOps += st.TotalAPIOps
		totals.BytesRead += st.BytesRead
		totals.BytesWritten += st.BytesWritten
		totals.LeaseAcquires += st.LeaseAcquires
		totals.LeaseHandovers += st.LeaseHandovers
		totals.LeaseConflicts += st.LeaseConflicts
		totals.RecentHandovers60 += st.RecentHandovers60
		if isThrashing {
			thrashing = append(thrashing, tid)
		}
	}
	if m != nil {
		for tid, e := range *m {
			accumulate(tid, e)
		}
	}
	if t.systemUsed.Load() {
		accumulate(costTrackerSystemBucket, &t.systemEntry)
	}

	sort.Slice(list, func(i, j int) bool {
		if list[i].TotalAPIOps != list[j].TotalAPIOps {
			return list[i].TotalAPIOps > list[j].TotalAPIOps
		}
		if list[i].LeaseConflicts != list[j].LeaseConflicts {
			return list[i].LeaseConflicts > list[j].LeaseConflicts
		}
		return list[i].TenantID < list[j].TenantID
	})
	sort.Strings(thrashing)
	totals.ThrashingDetected = len(thrashing) > 0
	return list, totals, thrashing
}

func (s *TenantStore) recordLeaseAcquire(tenantID, prevOwner, newOwner string, epoch int64) {
	if s != nil && s.costTracker != nil {
		s.costTracker.RecordLeaseAcquireWithEpoch(tenantID, prevOwner, newOwner, epoch, time.Now().UTC())
	}
}

func (s *TenantStore) recordObservedLeaseOwner(tenantID, ownerID string, epoch int64) {
	if s != nil && s.costTracker != nil {
		s.costTracker.RecordObservedLeaseOwner(tenantID, ownerID, epoch)
	}
}

func (s *TenantStore) recordLeaseConflict(tenantID string) {
	if s != nil && s.costTracker != nil {
		s.costTracker.RecordLeaseConflict(tenantID)
	}
}

// CostAndLeaseReport returns per-tenant S3 API cost attribution, writer-lease
// handover/thrashing state, block-cache hit statistics, and write-cache stats.
func (s *TenantStore) CostAndLeaseReport() CostAndLeaseReport {
	now := time.Now().UTC()
	tracker := s.costTracker
	if tracker == nil {
		if m := FindMeteredObjectStore(s.Objects); m != nil {
			tracker = m.CostTracker
		}
	}
	tenants, totals, thrashing := tracker.Snapshot(now)
	report := CostAndLeaseReport{
		GeneratedAt:      now,
		Totals:           totals,
		Tenants:          tenants,
		ThrashingTenants: thrashing,
		WriteCache:       s.WriteCacheStats(),
	}
	if bc := FindImmutableBlockCache(s.Objects); bc != nil {
		st := bc.Stats()
		report.BlockCache = &st
	}
	return report
}
