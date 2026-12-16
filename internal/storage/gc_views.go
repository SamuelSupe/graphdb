package storage

import (
	"context"
	"errors"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/coord/engine"
)

type gcViewKey struct{}

var errGCViewPinned = errors.New("gc file is pinned by a read view")

// GCReadViewBarrier is a process-local scheduling hint, never permission to
// delete an object. Once these old readers finish, GC still reloads all roots.
type GCReadViewBarrier struct {
	runtime *viewRuntime
	gate    *localViewGate
	epoch   uint64
}

func (b *GCReadViewBarrier) Pending() bool {
	if b == nil || b.runtime == nil || b.gate == nil {
		return false
	}
	b.runtime.mu.Lock()
	defer b.runtime.mu.Unlock()
	for active := range b.gate.active {
		if active <= b.epoch {
			return true
		}
	}
	return false
}

func (b *GCReadViewBarrier) Merge(other *GCReadViewBarrier) *GCReadViewBarrier {
	if b == nil {
		return other
	}
	if other == nil {
		return b
	}
	if b.gate != other.gate || b.runtime != other.runtime {
		return nil
	}
	if other.epoch < b.epoch {
		return other
	}
	return b
}

type gcDeletionBlock uint8

const (
	gcDeletionAllowed gcDeletionBlock = iota
	gcDeletionReadView
	gcDeletionRootChanged
)

type gcView struct {
	runtime        *viewRuntime
	gate           *localViewGate
	rootGeneration uint64
}

func (v *gcView) canDelete(key string) bool {
	blocked, _ := v.deletionBlock(key)
	return blocked == gcDeletionAllowed
}

func (v *gcView) deletionBlock(key string) (gcDeletionBlock, uint64) {
	if v == nil || v.runtime == nil || v.gate == nil {
		return gcDeletionAllowed, 0
	}
	r := v.runtime
	r.mu.Lock()
	defer r.mu.Unlock()
	g := v.gate
	if g.rootGeneration != v.rootGeneration {
		return gcDeletionRootChanged, 0
	}
	epoch, exists := g.retired[key]
	if !exists {
		epoch = g.clock
	}
	for active := range g.active {
		if active <= epoch {
			if !exists && len(g.retired) < 16384 {
				if g.retired == nil {
					g.retired = make(map[string]uint64)
				}
				g.retired[key] = epoch
			}
			return gcDeletionReadView, epoch
		}
	}
	return gcDeletionAllowed, 0
}

func (v *gcView) stale() bool {
	if v == nil || v.runtime == nil || v.gate == nil {
		return false
	}
	r := v.runtime
	r.mu.Lock()
	stale := v.gate.rootGeneration != v.rootGeneration
	r.mu.Unlock()
	return stale
}

func (s *TenantStore) gcView(tenant string) *gcView {
	r := s.ensureViewRuntime()
	r.mu.Lock()
	defer r.mu.Unlock()
	g := r.views[s.tenantObjectPrefix(tenant)]
	if g == nil {
		return nil
	}
	return &gcView{runtime: r, gate: g, rootGeneration: g.rootGeneration}
}

func (s *TenantStore) protectCatalogObjects(tenant string, catalog IndexCatalog) {
	r := s.ensureViewRuntime()
	r.mu.Lock()
	defer r.mu.Unlock()
	g := r.views[s.tenantObjectPrefix(tenant)]
	if g == nil || len(g.retired) == 0 {
		return
	}
	for _, shard := range catalog.EdgeShards {
		if shard.AdjacencyRoot == nil {
			continue
		}
		for key := range g.retired {
			if isAdjacencyObjectKey(key) {
				delete(g.retired, key)
			}
		}
		break
	}
	for _, index := range catalog.Indexes {
		for _, object := range index.Objects {
			delete(g.retired, object.Key)
		}
	}
	for _, page := range catalog.EntityPages {
		for _, object := range page.Objects {
			delete(g.retired, object.Key)
		}
	}
	for _, shard := range catalog.EdgeShards {
		for _, object := range shard.Objects {
			delete(g.retired, object.Key)
		}
	}
}

// gcObjectWithinGracePeriod defers deletion of newly written/retired objects
// on shared object storage so stateless remote readers that opened an immutable
// page or snapshot right before a root flip never encounter transient 404s.
func gcObjectWithinGracePeriod(lastModified time.Time, now time.Time, grace time.Duration) bool {
	if grace <= 0 || lastModified.IsZero() {
		return false
	}
	if lastModified.After(now) {
		return true
	}
	return now.Sub(lastModified) < grace
}

const maxGCRetiredTrackedKeys = 65536

// gcObjectWithinRetirementGrace gates object deletion on BOTH creation time
// (LastModified) and true retirement observation time (first time GC observed
// the object unreferenced). This prevents long-lived (>grace) snapshots,
// commits, or index pages from being deleted immediately upon supersession
// while stateless remote readers are still reading them.
func (s *TenantStore) gcObjectWithinRetirementGrace(key string, lastModified time.Time, now time.Time, grace time.Duration, dryRun bool) bool {
	return !s.gcRetirementDeadline(key, lastModified, now, grace, dryRun).IsZero()
}

func (s *TenantStore) gcRetirementDeadline(key string, lastModified, now time.Time, grace time.Duration, dryRun bool) time.Time {
	if grace <= 0 {
		return time.Time{}
	}
	s.lockMu.Lock()
	defer s.lockMu.Unlock()
	if s.gcRetiredAt == nil {
		s.gcRetiredAt = make(map[string]time.Time)
	}
	firstUnref, seen := s.gcRetiredAt[key]
	if !seen {
		if !dryRun {
			if len(s.gcRetiredAt) >= maxGCRetiredTrackedKeys {
				// Forgetting an observation only restarts that key's grace
				// period. Never scan the full table with the store lock held
				// when a large sweep finds an entire window of fresh keys.
				for k := range s.gcRetiredAt {
					delete(s.gcRetiredAt, k)
					break
				}
			}
			s.gcRetiredAt[key] = now
		}
		firstUnref = now
	}
	if lastModified.After(firstUnref) {
		firstUnref = lastModified
	}
	if deadline := firstUnref.Add(grace); deadline.After(now) {
		return deadline
	}
	return time.Time{}
}

func (s *TenantStore) clearReferencedRetirements(live map[string]struct{}) {
	s.lockMu.Lock()
	defer s.lockMu.Unlock()
	for key := range live {
		delete(s.gcRetiredAt, key)
	}
}

func (s *TenantStore) clearGCRetiredKey(key string) {
	if key == "" {
		return
	}
	s.lockMu.Lock()
	delete(s.gcRetiredAt, key)
	s.lockMu.Unlock()
}

func (s *TenantStore) clearGCRetiredPrefix(prefix string) {
	if prefix == "" {
		return
	}
	s.lockMu.Lock()
	for k := range s.gcRetiredAt {
		if strings.HasPrefix(k, prefix) {
			delete(s.gcRetiredAt, k)
		}
	}
	s.lockMu.Unlock()
}

type gcReaderWatermark struct {
	active           bool
	version          int64
	snapshotFloor    int64
	hasSnapshotFloor bool
	readers          int
	ignored          int
}

// computeGCReaderWatermark scans active remote reader heartbeats so GC never
// reclaims snapshots, commits, or index files still needed by lagging remote
// stateless readers. Fails closed on incomplete heartbeat scans.
func (s *TenantStore) computeGCReaderWatermark(ctx context.Context, tenantID string, options GCOptions) (gcReaderWatermark, error) {
	maxAge := options.ReaderMaxAge
	if maxAge <= 0 {
		maxAge = readerHeartbeatDefaultMaxAge
	}
	scanLimit := options.ReaderScanLimit
	if scanLimit <= 0 {
		scanLimit = readerHeartbeatScanLimit
	}
	heartbeats, err := s.ListReaderHeartbeatsWithOptions(ctx, tenantID, ReaderHeartbeatListOptions{
		MaxAge:        maxAge,
		Limit:         readerHeartbeatListLimit,
		ScanLimit:     scanLimit,
		DeleteExpired: !options.DryRun,
	})
	if err != nil {
		return gcReaderWatermark{}, err
	}
	now := time.Now().UTC()
	var wm gcReaderWatermark
	for _, hb := range heartbeats {
		if maxAge > 0 && !hb.LastSeenAt.IsZero() && now.Sub(hb.LastSeenAt) > maxAge {
			continue
		}
		v := hb.VisibleVersion
		if hb.SnapshotVersion > 0 && (v <= 0 || hb.SnapshotVersion < v) {
			v = hb.SnapshotVersion
		}
		// Do NOT filter out !hb.Consistent: production reader heartbeats set
		// Consistent = (VersionLag == 0), so every lagging remote reader publishes
		// Consistent=false and MUST still be protected by the watermark (P0-R7-18).
		if v <= 0 {
			wm.ignored++
			continue
		}
		wm.readers++
		if !wm.active || v < wm.version {
			wm.active = true
			wm.version = v
		}
		if !wm.hasSnapshotFloor || hb.SnapshotVersion < wm.snapshotFloor {
			wm.hasSnapshotFloor = true
			wm.snapshotFloor = hb.SnapshotVersion
		}
	}
	return wm, nil
}

// parseControlArchiveName parses "r<20-digit-rev>-<put|del>-<hash>.bin".
func parseControlArchiveName(base string) (rev uint64, deleted bool, ok bool) {
	if !strings.HasPrefix(base, "r") || !strings.HasSuffix(base, ".bin") {
		return 0, false, false
	}
	parts := strings.SplitN(strings.TrimPrefix(base, "r"), "-", 3)
	if len(parts) != 3 {
		return 0, false, false
	}
	parsedRev, err := strconv.ParseUint(parts[0], 10, 64)
	if err != nil {
		return 0, false, false
	}
	switch parts[1] {
	case "del":
		return parsedRev, true, true
	case "put":
		return parsedRev, false, true
	default:
		return 0, false, false
	}
}

// parseS3CoordSnapshotRev parses BOTH real engine.BackupSnapshotToS3 filenames
// ("<20-digit-rev>-<timestamp>.snap.gz") and legacy ("snap-<rev>.snap.gz") (P0-R7-20).
func parseS3CoordSnapshotRev(base string) (uint64, bool) {
	if !strings.HasSuffix(base, ".snap.gz") {
		return 0, false
	}
	stem := strings.TrimSuffix(base, ".snap.gz")
	if strings.HasPrefix(stem, "snap-") {
		rev, err := strconv.ParseUint(strings.TrimPrefix(stem, "snap-"), 10, 64)
		return rev, err == nil
	}
	revStr, _, _ := strings.Cut(stem, "-")
	rev, err := strconv.ParseUint(revStr, 10, 64)
	return rev, err == nil
}

// latestCoordSnapshotRev returns the highest coordinator S3 snapshot revision
// present under <prefix>/coord/snapshots/ (0 if none exist).
func latestCoordSnapshotRev(ctx context.Context, blobs ObjectStore, prefix string) uint64 {
	if blobs == nil {
		return 0
	}
	items, err := blobs.List(ctx, engine.S3SnapshotPrefix(prefix))
	if err != nil {
		return 0
	}
	var maxRev uint64
	for _, item := range items {
		if rev, ok := parseS3CoordSnapshotRev(path.Base(item.Key)); ok && rev > maxRev {
			maxRev = rev
		}
	}
	return maxRev
}
