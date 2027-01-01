package engine

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/coord"
)

const (
	StorageLocal                = "local"
	StorageMemory               = "memory"
	defaultSnapshotWALThreshold = 64 << 20
	defaultS3SnapshotRetention  = 10
	watchRingSize               = 4096
	defaultWatchChannelBuffer   = 256
	defaultSweepInterval        = 5 * time.Second
	ephemeralRevMask            = coord.MaxDurableRevision + 1
)

type BlobBackupStore interface {
	Put(ctx context.Context, key string, data []byte) error
	Get(ctx context.Context, key string) ([]byte, error)
	List(ctx context.Context, prefix string) ([]BlobBackupInfo, error)
}
type BlobBackupDeleter interface {
	Delete(ctx context.Context, key string) error
}
type BlobBackupInfo struct {
	Key          string
	Size         int64
	LastModified time.Time
}

type Config struct {
	Storage                      string
	DataDir                      string
	FsyncInterval                time.Duration
	DisableFsyncInterval         bool
	DisableBackgroundLoop        bool
	DisableS3AutoLifecycle       bool // skip S3 auto-restore in Open and auto-backup in Close (managed by Raft leader)
	SnapshotWALBytes             int64
	SweepInterval                time.Duration
	WatchRingSize                int
	WatchChannelBuffer           int
	MaxSnapshotDecompressedBytes int64
	BackupStore                  BlobBackupStore
	BackupPrefix                 string
	SnapshotInterval             time.Duration
	SnapshotRetentionCount       int
	Clock                        func() time.Time
	Logger                       func(event string, fields map[string]any)
}

type watchSubscriber struct {
	id         uint64
	prefix     string
	leaderOnly bool
	lastRev    uint64
	ch         chan coord.WatchEvent
	done       chan struct{}
	closed     atomic.Bool
}

func (s *watchSubscriber) close() {
	if s.closed.CompareAndSwap(false, true) {
		close(s.done)
		close(s.ch)
	}
}

func (s *watchSubscriber) enqueue(ev coord.WatchEvent) bool {
	// The ring and byKey may share a value. Never expose that slice to subscribers.
	ev.Entry = cloneEntry(ev.Entry)
	select {
	case s.ch <- ev:
		s.lastRev = max(s.lastRev, ev.Revision)
		return true
	default:
		return false
	}
}

type cmdKind uint8

const (
	cmdCAS cmdKind = iota + 1
	cmdDelete
	cmdDeleteExpired
	cmdAcquireLease
	cmdRenewLease
	cmdReleaseLease
	cmdEnsureMinEpoch
	cmdCompactPrepare
)

type commitReq struct {
	ctx              context.Context
	kind             cmdKind
	key, ns, owner   string
	ownerEndpoint    string
	token, genToken  string
	value            []byte
	ttl              time.Duration
	cond             coord.CASCondition
	epoch            int64
	outEntry         coord.Entry
	outLease         coord.Lease
	outDeleted       bool
	outRev           uint64
	compactSealedSeq uint64
	compactSnap      snapshotPayload
	err              error
}

type commitBatch struct {
	reqs []*commitReq
	done chan struct{}
}

// Engine is the linearizable, single-writer batched coordinator state machine.
type Engine struct {
	cfg Config
	now func() time.Time

	mu                sync.RWMutex
	closed            bool
	revision          uint64
	byKey             map[string]coord.Entry
	ephemeral         map[string]coord.Entry
	ephemeralRev      uint64
	sortedKeys        []string
	keysDirty         bool
	leases            map[string]coord.Lease
	maxEpochs         map[string]int64
	watchRing         []coord.WatchEvent
	watchHead         int
	watchCount        int
	watchCompactedRev uint64
	nextWatcherID     uint64
	watchers          map[uint64]*watchSubscriber

	dirLock      *dirLock
	compactMu    sync.Mutex
	wal          *walLog
	inboxMu      sync.Mutex
	inboxClosed  bool
	pendingBatch *commitBatch
	inboxCh      chan struct{}
	commitDone   chan struct{}

	casTotal, casConflicts, casLatencyNanos atomic.Uint64
	fsyncTotal, fsyncNanos, lastBackupRev   atomic.Uint64

	bgCancel context.CancelFunc
	bgWG     sync.WaitGroup
}

func Open(cfg Config) (*Engine, error) {
	mode := strings.ToLower(strings.TrimSpace(cfg.Storage))
	if mode == "" {
		mode = StorageLocal
	}
	if mode != StorageLocal && mode != StorageMemory {
		return nil, fmt.Errorf("coord: unsupported storage mode %q", cfg.Storage)
	}
	cfg.Storage = mode
	if mode == StorageLocal && strings.TrimSpace(cfg.DataDir) == "" {
		return nil, fmt.Errorf("coord: DataDir is required for local storage mode")
	}
	if cfg.SnapshotWALBytes <= 0 {
		cfg.SnapshotWALBytes = defaultSnapshotWALThreshold
	}
	if cfg.SweepInterval <= 0 {
		cfg.SweepInterval = defaultSweepInterval
	}
	if cfg.WatchRingSize <= 0 {
		cfg.WatchRingSize = watchRingSize
	}
	if cfg.WatchChannelBuffer <= 0 {
		cfg.WatchChannelBuffer = defaultWatchChannelBuffer
	}
	if cfg.MaxSnapshotDecompressedBytes <= 0 {
		cfg.MaxSnapshotDecompressedBytes = maxSnapshotDecompressedBytes
	}
	if cfg.Clock == nil {
		cfg.Clock = func() time.Time { return time.Now().UTC() }
	}
	e := &Engine{
		cfg: cfg, now: cfg.Clock,
		byKey: map[string]coord.Entry{}, ephemeral: map[string]coord.Entry{},
		leases: map[string]coord.Lease{}, maxEpochs: map[string]int64{},
		watchRing: make([]coord.WatchEvent, cfg.WatchRingSize),
		watchers:  map[uint64]*watchSubscriber{}, inboxCh: make(chan struct{}, 1),
	}
	if mode == StorageLocal {
		if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil {
			return nil, err
		}
		lock, err := acquireDirLock(filepath.Join(cfg.DataDir, "LOCK"))
		if err != nil {
			return nil, err
		}
		e.dirLock = lock
		if err := e.recoverLocal(); err != nil {
			_ = lock.Close()
			return nil, err
		}
		wal, err := openWAL(cfg.DataDir, func(d time.Duration) {
			e.fsyncTotal.Add(1)
			e.fsyncNanos.Add(uint64(max(int64(0), int64(d))))
		})
		if err != nil {
			_ = lock.Close()
			return nil, err
		}
		e.wal, e.commitDone = wal, make(chan struct{})
		go e.commitLoop()
	} else if cfg.BackupStore != nil && !cfg.DisableS3AutoLifecycle {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		rev, err := e.restoreLatestS3Snapshot(ctx)
		cancel()
		if err != nil {
			return nil, err
		}
		e.lastBackupRev.Store(rev)
	}
	if !cfg.DisableBackgroundLoop {
		bgCtx, cancel := context.WithCancel(context.Background())
		e.bgCancel = cancel
		e.bgWG.Add(1)
		go e.backgroundLoop(bgCtx)
	}
	return e, nil
}

func cloneEntry(in coord.Entry) coord.Entry {
	if in.Value != nil {
		in.Value = append([]byte(nil), in.Value...)
	}
	return in
}

// validateCASCondLocked validates CASCondition + RequireFence against (exists, existingRev).
func (e *Engine) validateCASCondLocked(c coord.CASCondition, exists bool, existingRev uint64, countNotFoundAsConflict bool, leaseFn func(string) (coord.Lease, bool), now time.Time) error {
	if c.MustNotExist && (c.MustExist || c.ExpectedRevision > 0) {
		e.casConflicts.Add(1)
		return coord.ErrCASConflict
	}
	if fc := c.RequireFence; fc != nil {
		cur, ok := leaseFn(fc.Namespace)
		if !ok || !cur.Active(now) || cur.OwnerID != fc.OwnerID || cur.FenceToken != fc.FenceToken || cur.FenceEpoch != fc.FenceEpoch {
			e.casConflicts.Add(1)
			return coord.ErrLeaseFenced
		}
	}
	if c.MustNotExist && exists {
		e.casConflicts.Add(1)
		return coord.ErrKeyExists
	}
	if c.MustExist && !exists {
		if countNotFoundAsConflict {
			e.casConflicts.Add(1)
		}
		return coord.ErrNotFound
	}
	if c.ExpectedRevision > 0 && (!exists || existingRev != c.ExpectedRevision) {
		e.casConflicts.Add(1)
		return coord.ErrCASConflict
	}
	return nil
}

func (e *Engine) Get(ctx context.Context, key string) (coord.Entry, error) {
	if err := ctx.Err(); err != nil {
		return coord.Entry{}, err
	}
	now := e.now()
	e.mu.RLock()
	defer e.mu.RUnlock()
	if e.closed {
		return coord.Entry{}, coord.ErrUnavailable
	}
	if entry, ok := e.byKey[key]; ok && !entry.Expired(now) {
		return cloneEntry(entry), nil
	}
	if eph, ok := e.ephemeral[key]; ok && !eph.Expired(now) {
		return cloneEntry(eph), nil
	}
	return coord.Entry{}, coord.ErrNotFound
}

func (e *Engine) ListPrefix(ctx context.Context, prefix, after string, limit int) ([]coord.Entry, string, error) {
	if err := ctx.Err(); err != nil {
		return nil, "", err
	}
	now := e.now()
	e.mu.RLock()
	dirty, closed := e.keysDirty, e.closed
	e.mu.RUnlock()
	if closed {
		return nil, "", coord.ErrUnavailable
	}
	if dirty {
		e.mu.Lock()
		if !e.closed && e.keysDirty {
			e.sortedKeys = e.sortedKeys[:0]
			for k := range e.byKey {
				e.sortedKeys = append(e.sortedKeys, k)
			}
			slices.Sort(e.sortedKeys)
			e.keysDirty = false
		}
		e.mu.Unlock()
	}
	e.mu.RLock()
	defer e.mu.RUnlock()
	if e.closed {
		return nil, "", coord.ErrUnavailable
	}
	keys := e.sortedKeys
	if e.keysDirty {
		keys = make([]string, 0, len(e.byKey))
		for k := range e.byKey {
			if (prefix == "" || strings.HasPrefix(k, prefix)) && (after == "" || k > after) {
				keys = append(keys, k)
			}
		}
		slices.Sort(keys)
	}
	di, _ := slices.BinarySearch(keys, max(prefix, after))
	var ephKeys []string
	for k, entry := range e.ephemeral {
		if (prefix == "" || strings.HasPrefix(k, prefix)) && (after == "" || k > after) && !entry.Expired(now) {
			ephKeys = append(ephKeys, k)
		}
	}
	if len(ephKeys) > 1 {
		slices.Sort(ephKeys)
	}
	var items []coord.Entry
	hasMore := false
	for ei := 0; ; {
		var dk string
		var dEntry coord.Entry
		hasD := false
		for di < len(keys) {
			k := keys[di]
			if prefix != "" && !strings.HasPrefix(k, prefix) {
				di = len(keys)
				break
			}
			if after != "" && k <= after {
				di++
				continue
			}
			if entry, ok := e.byKey[k]; ok && !entry.Expired(now) {
				dk, dEntry, hasD = k, entry, true
				break
			}
			di++
		}
		hasE := ei < len(ephKeys)
		if !hasD && !hasE {
			break
		}
		if limit > 0 && len(items) >= limit {
			hasMore = true
			break
		}
		if hasD && (!hasE || dk <= ephKeys[ei]) {
			items = append(items, cloneEntry(dEntry))
			if hasE && dk == ephKeys[ei] {
				ei++
			}
			di++
		} else {
			items = append(items, cloneEntry(e.ephemeral[ephKeys[ei]]))
			ei++
		}
	}
	next := ""
	if hasMore && len(items) > 0 {
		next = items[len(items)-1].Key
	}
	return items, next, nil
}

func (e *Engine) CompareAndSwap(ctx context.Context, key string, value []byte, ttl time.Duration, cond coord.CASCondition) (coord.Entry, error) {
	if err := ctx.Err(); err != nil {
		return coord.Entry{}, err
	}
	if key == "" {
		return coord.Entry{}, fmt.Errorf("coord: key must not be empty")
	}
	now := e.now()
	var (
		out coord.Entry
		err error
	)
	if cond.Ephemeral {
		out, err = e.mutateEphemeral(key, value, ttl, cond, false, now)
	} else if e.wal == nil {
		e.mu.Lock()
		if e.closed {
			e.mu.Unlock()
			return coord.Entry{}, coord.ErrUnavailable
		}
		req := commitReq{kind: cmdCAS, key: key, value: value, ttl: ttl, cond: cond}
		ov := batchOverlay{engine: e, rev: e.revision, singleOp: true}
		if rec, mutated := e.stageReq(&ov, &req, now); mutated {
			e.applyRecordLocked(rec, true)
		}
		out, err = req.outEntry, req.err
		e.mu.Unlock()
	} else {
		req := commitReq{ctx: ctx, kind: cmdCAS, key: key, value: value, ttl: ttl, cond: cond}
		err = e.submit(ctx, &req)
		out = req.outEntry
	}
	e.casTotal.Add(1)
	if elapsed := time.Since(now); elapsed > 0 {
		e.casLatencyNanos.Add(uint64(elapsed))
	}
	return out, err
}

func (e *Engine) DeleteIf(ctx context.Context, key string, cond coord.CASCondition) error {
	_, _, err := e.DeleteIfWithRev(ctx, key, cond)
	return err
}

func (e *Engine) DeleteIfWithRev(ctx context.Context, key string, cond coord.CASCondition) (bool, uint64, error) {
	if err := ctx.Err(); err != nil {
		return false, 0, err
	}
	if key == "" {
		return false, 0, coord.ErrNotFound
	}
	if handled, err := e.tryDeleteEphemeral(key, cond, e.now()); handled {
		return false, 0, err
	}
	req := commitReq{ctx: ctx, kind: cmdDelete, key: key, cond: cond}
	err := e.submit(ctx, &req)
	return req.outDeleted, req.outRev, err
}

func (e *Engine) mutateEphemeral(key string, value []byte, ttl time.Duration, cond coord.CASCondition, isDelete bool, now time.Time) (coord.Entry, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return coord.Entry{}, coord.ErrUnavailable
	}
	existing, exists := e.ephemeral[key]
	if exists && existing.Expired(now) {
		delete(e.ephemeral, key)
		exists = false
	}
	leaseFn := func(ns string) (coord.Lease, bool) { l, ok := e.leases[ns]; return l, ok }
	if err := e.validateCASCondLocked(cond, exists, existing.Revision, !isDelete, leaseFn, now); err != nil {
		return coord.Entry{}, err
	}
	if isDelete {
		if exists {
			delete(e.ephemeral, key)
		}
		return coord.Entry{}, nil
	}
	if e.ephemeralRev >= coord.MaxDurableRevision {
		return coord.Entry{}, fmt.Errorf("coord: ephemeral revision exhausted")
	}
	e.ephemeralRev++
	createdAt := now
	if exists && !existing.CreatedAt.IsZero() {
		createdAt = existing.CreatedAt
	}
	var expiresAt time.Time
	if ttl > 0 {
		expiresAt = now.Add(ttl)
	}
	entry := coord.Entry{
		Key: key, Value: append([]byte(nil), value...), Revision: ephemeralRevMask | e.ephemeralRev,
		CreatedAt: createdAt, UpdatedAt: now, ExpiresAt: expiresAt,
	}
	e.ephemeral[key] = entry
	return cloneEntry(entry), nil
}

func (e *Engine) tryDeleteEphemeral(key string, cond coord.CASCondition, now time.Time) (bool, error) {
	if cond.Ephemeral {
		_, err := e.mutateEphemeral(key, nil, 0, cond, true, now)
		return true, err
	}
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return true, coord.ErrUnavailable
	}
	dur, hasDur := e.byKey[key]
	inDurable := hasDur && !dur.Expired(now)
	eph, hasEph := e.ephemeral[key]
	if hasEph && eph.Expired(now) {
		delete(e.ephemeral, key)
		hasEph = false
	}
	if inDurable || !hasEph {
		e.mu.Unlock()
		return false, nil
	}
	leaseFn := func(ns string) (coord.Lease, bool) { l, ok := e.leases[ns]; return l, ok }
	if err := e.validateCASCondLocked(cond, hasEph, eph.Revision, false, leaseFn, now); err != nil {
		e.mu.Unlock()
		return true, err
	}
	delete(e.ephemeral, key)
	e.mu.Unlock()
	return true, nil
}

func (e *Engine) AcquireLease(ctx context.Context, ns, owner string, ttl time.Duration) (coord.Lease, error) {
	if ns == "" || owner == "" || ttl <= 0 {
		return coord.Lease{}, fmt.Errorf("coord: lease namespace, ownerID, and ttl > 0 are required")
	}
	req := commitReq{ctx: ctx, kind: cmdAcquireLease, ns: ns, owner: owner, ownerEndpoint: coord.LeaseOwnerEndpointFromContext(ctx), ttl: ttl}
	err := e.submit(ctx, &req)
	return req.outLease, err
}

func (e *Engine) RenewLease(ctx context.Context, ns, owner, tok string, epoch int64, ttl time.Duration) (coord.Lease, error) {
	if ns == "" || owner == "" || tok == "" || epoch <= 0 {
		return coord.Lease{}, coord.ErrLeaseFenced
	}
	if ttl <= 0 {
		return coord.Lease{}, fmt.Errorf("coord: lease ttl must be > 0")
	}
	req := commitReq{ctx: ctx, kind: cmdRenewLease, ns: ns, owner: owner, ownerEndpoint: coord.LeaseOwnerEndpointFromContext(ctx), token: tok, epoch: epoch, ttl: ttl}
	err := e.submit(ctx, &req)
	return req.outLease, err
}

func (e *Engine) ReleaseLease(ctx context.Context, ns, owner, tok string, epoch int64) error {
	if ns == "" || owner == "" || tok == "" || epoch <= 0 {
		return coord.ErrLeaseFenced
	}
	return e.submit(ctx, &commitReq{ctx: ctx, kind: cmdReleaseLease, ns: ns, owner: owner, token: tok, epoch: epoch})
}

func (e *Engine) EnsureMinEpoch(ctx context.Context, ns string, minEpoch int64) error {
	if ns == "" || minEpoch <= 0 {
		return nil
	}
	return e.submit(ctx, &commitReq{ctx: ctx, kind: cmdEnsureMinEpoch, ns: ns, epoch: minEpoch})
}

func (e *Engine) GetLease(ctx context.Context, ns string) (coord.Lease, error) {
	if err := ctx.Err(); err != nil {
		return coord.Lease{}, err
	}
	e.mu.RLock()
	defer e.mu.RUnlock()
	if e.closed {
		return coord.Lease{}, coord.ErrUnavailable
	}
	l, ok := e.leases[ns]
	if !ok {
		return coord.Lease{}, coord.ErrNotFound
	}
	return l, nil
}

func (e *Engine) ListLeases(ctx context.Context, prefix string) ([]coord.Lease, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	e.mu.RLock()
	defer e.mu.RUnlock()
	if e.closed {
		return nil, coord.ErrUnavailable
	}
	out := make([]coord.Lease, 0, len(e.leases))
	for ns, l := range e.leases {
		if prefix == "" || strings.HasPrefix(ns, prefix) {
			out = append(out, l)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Namespace < out[j].Namespace })
	return out, nil
}

func (e *Engine) Stats(ctx context.Context) (coord.Stats, error) {
	if err := ctx.Err(); err != nil {
		return coord.Stats{}, err
	}
	now := e.now()
	e.mu.RLock()
	defer e.mu.RUnlock()
	if e.closed {
		return coord.Stats{}, coord.ErrUnavailable
	}
	active := 0
	for _, l := range e.leases {
		if l.Active(now) {
			active++
		}
	}
	return coord.Stats{
		Revision: e.revision, KeyCount: len(e.byKey), ActiveLeases: active,
		TrackedEpochs: len(e.maxEpochs), ActiveWatchers: len(e.watchers),
		CASTotal: e.casTotal.Load(), CASConflicts: e.casConflicts.Load(),
		FsyncTotal: e.fsyncTotal.Load(), StorageMode: e.cfg.Storage,
	}, nil
}

func (e *Engine) LatencyMetrics() (uint64, float64, uint64, float64) {
	return e.casTotal.Load(), float64(e.casLatencyNanos.Load()) / float64(time.Second),
		e.fsyncTotal.Load(), float64(e.fsyncNanos.Load()) / float64(time.Second)
}

func (e *Engine) submit(ctx context.Context, req *commitReq) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if e.wal == nil {
		e.mu.Lock()
		if e.closed {
			e.mu.Unlock()
			return coord.ErrUnavailable
		}
		ov := batchOverlay{engine: e, rev: e.revision, singleOp: true}
		if rec, mutated := e.stageReq(&ov, req, e.now()); mutated {
			e.applyRecordLocked(rec, true)
		}
		e.mu.Unlock()
		return req.err
	}
	e.inboxMu.Lock()
	if e.inboxClosed {
		e.inboxMu.Unlock()
		return coord.ErrUnavailable
	}
	if ctx.Err() != nil {
		e.inboxMu.Unlock()
		return ctx.Err()
	}
	if e.pendingBatch == nil {
		e.pendingBatch = &commitBatch{done: make(chan struct{})}
	}
	b := e.pendingBatch
	b.reqs = append(b.reqs, req)
	first := len(b.reqs) == 1
	e.inboxMu.Unlock()
	if first {
		select {
		case e.inboxCh <- struct{}{}:
		default:
		}
	}
	<-b.done
	return req.err
}

func (e *Engine) commitLoop() {
	defer close(e.commitDone)
	var walBuf []byte
	var records []walRecord
	var committed []*commitReq
	ov := batchOverlay{engine: e, entries: map[string]*coord.Entry{}, leases: map[string]coord.Lease{}, maxEpochs: map[string]int64{}}
	for {
		e.inboxMu.Lock()
		b := e.pendingBatch
		if b == nil {
			if e.inboxClosed {
				e.inboxMu.Unlock()
				return
			}
			e.inboxMu.Unlock()
			<-e.inboxCh
			continue
		}
		e.pendingBatch = nil
		e.inboxMu.Unlock()

		var staged []*commitReq
		walBuf, records, committed, staged = walBuf[:0], records[:0], committed[:0], staged[:0]
		now := e.now()
		ov.reset(e.revision, len(b.reqs) == 1)
		for _, req := range b.reqs {
			if req.ctx.Err() != nil {
				req.err = req.ctx.Err()
				continue
			}
			if req.kind == cmdCompactPrepare {
				if len(walBuf) > 0 {
					e.flushAndApply(walBuf, records, committed, staged)
					walBuf, records, committed, staged = walBuf[:0], records[:0], committed[:0], staged[:0]
					ov.reset(e.revision, false)
				}
				sealed, err := e.wal.RotateOnly()
				if err != nil {
					req.err = err
					continue
				}
				e.mu.RLock()
				req.compactSnap = e.captureSnapshotLocked(e.now(), true)
				e.mu.RUnlock()
				req.compactSealedSeq = sealed
				continue
			}
			prevRev := ov.rev
			var (
				prevEntry    *coord.Entry
				hadPrevEntry bool
				prevLease    coord.Lease
				hadPrevLease bool
				prevMaxEp    int64
				hadPrevMaxEp bool
			)
			if !ov.singleOp {
				if req.key != "" {
					prevEntry, hadPrevEntry = ov.entries[req.key]
				}
				if req.ns != "" {
					prevLease, hadPrevLease = ov.leases[req.ns]
					prevMaxEp, hadPrevMaxEp = ov.maxEpochs[req.ns]
				}
			}
			rec, mutated := e.stageReq(&ov, req, now)
			if !mutated {
				// Track requests evaluated against the speculative batch overlay so
				// a subsequent WAL WriteBatch failure cannot leave them with phantom
				// success/conflict outcomes derived from rolled-back mutations.
				if len(committed) > 0 {
					staged = append(staged, req)
				}
				continue
			}
			var err error
			if walBuf, err = appendWALFrame(walBuf, rec); err != nil {
				// Revert staged overlay mutations so subsequent requests in this batch
				// never observe a failed/oversized frame.
				ov.rev = prevRev
				if !ov.singleOp {
					if req.key != "" {
						if hadPrevEntry {
							ov.entries[req.key] = prevEntry
						} else {
							delete(ov.entries, req.key)
						}
					}
					if req.ns != "" {
						if hadPrevLease {
							ov.leases[req.ns] = prevLease
						} else {
							delete(ov.leases, req.ns)
						}
						if hadPrevMaxEp {
							ov.maxEpochs[req.ns] = prevMaxEp
						} else {
							delete(ov.maxEpochs, req.ns)
						}
					}
				}
				req.err = err
				continue
			}
			records = append(records, rec)
			committed = append(committed, req)
		}
		if len(walBuf) > 0 {
			e.flushAndApply(walBuf, records, committed, staged)
		}
		close(b.done)
	}
}

func (e *Engine) flushAndApply(walBuf []byte, records []walRecord, reqs []*commitReq, nonMutated []*commitReq) {
	if err := e.wal.WriteBatch(walBuf); err != nil {
		for _, req := range reqs {
			req.err = err
		}
		for _, req := range nonMutated {
			req.err = err
		}
		return
	}
	e.mu.Lock()
	for _, rec := range records {
		e.applyRecordLocked(rec, true)
	}
	e.mu.Unlock()
}

type batchOverlay struct {
	engine    *Engine
	rev       uint64
	singleOp  bool
	entries   map[string]*coord.Entry
	leases    map[string]coord.Lease
	maxEpochs map[string]int64
}

func (ov *batchOverlay) reset(rev uint64, single bool) {
	ov.rev, ov.singleOp = rev, single
	clear(ov.entries)
	clear(ov.leases)
	clear(ov.maxEpochs)
}

func (ov *batchOverlay) getEntry(key string, now time.Time) (coord.Entry, bool) {
	if !ov.singleOp {
		if ptr, ok := ov.entries[key]; ok {
			if ptr == nil || ptr.Expired(now) {
				return coord.Entry{}, false
			}
			return *ptr, true
		}
	}
	e, ok := ov.engine.byKey[key]
	return e, ok && !e.Expired(now)
}

func (ov *batchOverlay) getLease(ns string) (coord.Lease, bool) {
	if !ov.singleOp {
		if l, ok := ov.leases[ns]; ok {
			return l, true
		}
	}
	l, ok := ov.engine.leases[ns]
	return l, ok
}

func (ov *batchOverlay) getMaxEpoch(ns string) int64 {
	if !ov.singleOp {
		if ep, ok := ov.maxEpochs[ns]; ok {
			return ep
		}
	}
	return ov.engine.maxEpochs[ns]
}

func (ov *batchOverlay) advance(req *commitReq) bool {
	if ov.rev >= coord.MaxDurableRevision {
		req.err = fmt.Errorf("coord: durable revision exhausted")
		return false
	}
	ov.rev++
	return true
}

func (ov *batchOverlay) stageLease(req *commitReq, l coord.Lease, maxEp int64) (walRecord, bool) {
	if !ov.advance(req) {
		return walRecord{}, false
	}
	if req.kind == cmdAcquireLease || req.kind == cmdRenewLease {
		req.outLease = l
	}
	if !ov.singleOp {
		ov.leases[l.Namespace], ov.maxEpochs[l.Namespace] = l, maxEp
	}
	return walRecord{Type: walOpLease, Revision: ov.rev, Lease: l, MaxEpoch: maxEp}, true
}

// The on-disk zero denotes an unset time, and the high bit of lease
// UpdatedAt is reserved. Validate before advancing the speculative revision.
func validCoordTime(t time.Time) bool {
	if t.IsZero() {
		return true
	}
	ns := t.UnixNano()
	return ns != 0 && time.Unix(0, ns).Equal(t)
}

func (e *Engine) stageReq(ov *batchOverlay, req *commitReq, now time.Time) (walRecord, bool) {
	if now.IsZero() || !validCoordTime(now) || (req.ttl > 0 && !validCoordTime(now.Add(req.ttl))) {
		req.err = fmt.Errorf("coord: timestamp or expiration is outside the durable time range")
		return walRecord{}, false
	}
	switch req.kind {
	case cmdAcquireLease, cmdRenewLease, cmdReleaseLease, cmdEnsureMinEpoch:
		if now.UnixNano() <= 0 || ((req.kind == cmdReleaseLease || req.kind == cmdEnsureMinEpoch) && now.UnixNano() == 1) {
			req.err = fmt.Errorf("coord: lease time is outside the durable time range")
			return walRecord{}, false
		}
	}
	switch req.kind {
	case cmdCAS, cmdDelete:
		existing, exists := ov.getEntry(req.key, now)
		if err := e.validateCASCondLocked(req.cond, exists, existing.Revision, req.kind == cmdCAS, ov.getLease, now); err != nil {
			req.err = err
			return walRecord{}, false
		}
		if req.kind == cmdDelete {
			if !exists {
				return walRecord{}, false
			}
			if !ov.advance(req) {
				return walRecord{}, false
			}
			if !ov.singleOp {
				ov.entries[req.key] = nil
			}
			req.outDeleted, req.outRev = true, ov.rev
			return walRecord{Type: walOpDelete, Revision: ov.rev, Key: req.key, Updated: now}, true
		}
		if !ov.advance(req) {
			return walRecord{}, false
		}
		createdAt := now
		if exists && !existing.CreatedAt.IsZero() {
			createdAt = existing.CreatedAt
		}
		var expiresAt time.Time
		if req.ttl > 0 {
			expiresAt = now.Add(req.ttl)
		}
		entry := coord.Entry{Key: req.key, Value: append([]byte(nil), req.value...), Revision: ov.rev, CreatedAt: createdAt, UpdatedAt: now, ExpiresAt: expiresAt}
		if !ov.singleOp {
			cp := entry
			ov.entries[req.key] = &cp
		}
		req.outEntry = cloneEntry(entry)
		return walRecord{Type: walOpPut, Revision: ov.rev, Entry: entry}, true

	case cmdDeleteExpired:
		raw, exists := e.byKey[req.key]
		if !ov.singleOp {
			if ptr, ok := ov.entries[req.key]; ok {
				if ptr == nil {
					return walRecord{}, false
				}
				raw, exists = *ptr, true
			}
		}
		if !exists || !raw.Expired(now) {
			return walRecord{}, false
		}
		if !ov.advance(req) {
			return walRecord{}, false
		}
		if !ov.singleOp {
			ov.entries[req.key] = nil
		}
		return walRecord{Type: walOpDelete, Revision: ov.rev, Key: req.key, Updated: now}, true

	case cmdAcquireLease:
		cur, hasCur := ov.getLease(req.ns)
		maxEp := ov.getMaxEpoch(req.ns)
		if hasCur && cur.Active(now) && cur.OwnerID != req.owner {
			req.err = fmt.Errorf("%w: namespace %q held by %q until %s", coord.ErrLeaseHeld, req.ns, cur.OwnerID, cur.ExpiresAt.Format(time.RFC3339))
			return walRecord{}, false
		}
		next := cur
		if hasCur && cur.Active(now) && cur.OwnerID == req.owner {
			next.UpdatedAt, next.ExpiresAt = now, now.Add(req.ttl)
			if req.ownerEndpoint != "" {
				next.OwnerEndpoint = req.ownerEndpoint
			}
			maxEp = max(maxEp, next.FenceEpoch)
		} else {
			tok := req.genToken
			if tok == "" {
				var err error
				if tok, err = newLeaseToken(); err != nil {
					req.err = err
					return walRecord{}, false
				}
			}
			var err error
			maxEp, err = coord.AdvanceEpoch(max(maxEp, cur.FenceEpoch), 1)
			if err != nil {
				req.err = err
				return walRecord{}, false
			}
			next = coord.Lease{Namespace: req.ns, OwnerID: req.owner, OwnerEndpoint: req.ownerEndpoint, FenceToken: tok, FenceEpoch: maxEp, ExpiresAt: now.Add(req.ttl), UpdatedAt: now}
		}
		return ov.stageLease(req, next, maxEp)

	case cmdRenewLease:
		cur, ok := ov.getLease(req.ns)
		if !ok || !cur.Active(now) || cur.OwnerID != req.owner || cur.FenceToken != req.token || cur.FenceEpoch != req.epoch {
			req.err = coord.ErrLeaseFenced
			return walRecord{}, false
		}
		cur.UpdatedAt, cur.ExpiresAt = now, now.Add(req.ttl)
		if req.ownerEndpoint != "" {
			cur.OwnerEndpoint = req.ownerEndpoint
		}
		return ov.stageLease(req, cur, max(ov.getMaxEpoch(req.ns), cur.FenceEpoch))

	case cmdReleaseLease:
		cur, ok := ov.getLease(req.ns)
		if !ok {
			return walRecord{}, false
		}
		if cur.OwnerID != req.owner || cur.FenceToken != req.token || cur.FenceEpoch != req.epoch {
			req.err = coord.ErrLeaseFenced
			return walRecord{}, false
		}
		retired := coord.Lease{Namespace: req.ns, FenceToken: cur.FenceToken, FenceEpoch: cur.FenceEpoch, ExpiresAt: now.Add(-time.Nanosecond), UpdatedAt: now}
		return ov.stageLease(req, retired, max(ov.getMaxEpoch(req.ns), cur.FenceEpoch))

	case cmdEnsureMinEpoch:
		cur, hasCur := ov.getLease(req.ns)
		maxEp := ov.getMaxEpoch(req.ns)
		if maxEp >= req.epoch && (!hasCur || cur.FenceEpoch >= req.epoch) {
			return walRecord{}, false
		}
		newMax := max(maxEp, req.epoch)
		updated := coord.Lease{Namespace: req.ns, FenceEpoch: newMax, ExpiresAt: now.Add(-time.Nanosecond), UpdatedAt: now}
		if hasCur && cur.FenceEpoch >= newMax {
			updated = cur
		}
		return ov.stageLease(req, updated, newMax)
	}
	return walRecord{}, false
}

func (e *Engine) applyRecordLocked(rec walRecord, emitWatch bool) {
	e.revision = rec.Revision
	switch rec.Type {
	case walOpPut:
		if _, exists := e.byKey[rec.Entry.Key]; !exists {
			e.keysDirty = true
		}
		e.byKey[rec.Entry.Key] = rec.Entry
		e.publishWatchLocked(coord.WatchEvent{Type: coord.WatchEventPut, Entry: rec.Entry, Revision: rec.Revision}, emitWatch)
	case walOpDelete:
		if _, exists := e.byKey[rec.Key]; exists {
			delete(e.byKey, rec.Key)
			e.keysDirty = true
		}
		e.publishWatchLocked(coord.WatchEvent{Type: coord.WatchEventDelete, Entry: coord.Entry{Key: rec.Key, Revision: rec.Revision, UpdatedAt: rec.Updated}, Revision: rec.Revision}, emitWatch)
	case walOpLease:
		ns := rec.Lease.Namespace
		e.leases[ns] = rec.Lease
		e.maxEpochs[ns] = max(e.maxEpochs[ns], max(rec.MaxEpoch, rec.Lease.FenceEpoch))
	}
}

func (e *Engine) applyWALRecordOnRecover(rec walRecord) error {
	if rec.Revision != e.revision+1 || rec.Revision > coord.MaxDurableRevision {
		return fmt.Errorf("%w: expected revision %d, got %d", ErrWALCorrupt, e.revision+1, rec.Revision)
	}
	if rec.Type == walOpPut {
		rec.Entry = cloneEntry(rec.Entry)
	}
	e.applyRecordLocked(rec, false)
	return nil
}

func (e *Engine) captureSnapshotLocked(now time.Time, filterExpired bool) snapshotPayload {
	p := snapshotPayload{
		Revision: e.revision, CreatedAt: now,
		Entries:   make([]coord.Entry, 0, len(e.byKey)),
		Leases:    maps.Clone(e.leases),
		MaxEpochs: maps.Clone(e.maxEpochs),
	}
	for _, entry := range e.byKey {
		if !filterExpired || !entry.Expired(now) {
			// Published values are immutable. Retain them through encoding without
			// copying the entire store under the lock before the snapshot size check.
			p.Entries = append(p.Entries, entry)
		}
	}
	return p
}

// loadSnapshotPayload restores the snapshot verbatim without local wall-clock
// filtering so Raft replicas stay deterministic across clock skew.
func (e *Engine) loadSnapshotPayload(p snapshotPayload) {
	e.byKey = make(map[string]coord.Entry, len(p.Entries))
	e.leases = make(map[string]coord.Lease, len(p.Leases))
	e.maxEpochs = make(map[string]int64, len(p.MaxEpochs))
	e.revision, e.keysDirty = p.Revision, true
	e.watchHead, e.watchCount, e.watchCompactedRev = 0, 0, p.Revision
	for _, entry := range p.Entries {
		e.byKey[entry.Key] = cloneEntry(entry)
	}
	for ns, l := range p.Leases {
		e.leases[ns] = l
		e.maxEpochs[ns] = max(e.maxEpochs[ns], l.FenceEpoch)
	}
	for ns, ep := range p.MaxEpochs {
		e.maxEpochs[ns] = max(e.maxEpochs[ns], ep)
	}
}

func (e *Engine) Watch(ctx context.Context, prefix string, sinceRevision uint64) (<-chan coord.WatchEvent, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	sub := &watchSubscriber{
		prefix:     prefix,
		leaderOnly: !coord.AllowFollowerWatchFromContext(ctx),
		lastRev:    sinceRevision,
		ch:         make(chan coord.WatchEvent, e.watchChannelBuffer()),
		done:       make(chan struct{}),
	}
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return nil, coord.ErrUnavailable
	}
	if sinceRevision > 0 && sinceRevision < e.watchCompactedRev {
		e.mu.Unlock()
		return nil, fmt.Errorf("%w: requested since=%d < compacted=%d", coord.ErrWatchCompacted, sinceRevision, e.watchCompactedRev)
	}
	e.nextWatcherID++
	sub.id = e.nextWatcherID
	ringLen := len(e.watchRing)
	for i := 0; sinceRevision > 0 && i < e.watchCount && ringLen > 0; i++ {
		ev := e.watchRing[(e.watchHead+i)%ringLen]
		if ev.Revision <= sinceRevision || (prefix != "" && !strings.HasPrefix(ev.Entry.Key, prefix)) {
			continue
		}
		if !sub.enqueue(ev) {
			e.mu.Unlock()
			sub.close()
			return sub.ch, nil
		}
	}
	e.watchers[sub.id] = sub
	e.mu.Unlock()
	go func() {
		select {
		case <-ctx.Done():
			e.mu.Lock()
			delete(e.watchers, sub.id)
			sub.close()
			e.mu.Unlock()
		case <-sub.done:
		}
	}()
	return sub.ch, nil
}

func (e *Engine) watchChannelBuffer() int {
	if e.cfg.WatchChannelBuffer > 0 {
		return e.cfg.WatchChannelBuffer
	}
	return defaultWatchChannelBuffer
}

func (e *Engine) maxSnapshotBytes() int64 {
	if e.cfg.MaxSnapshotDecompressedBytes > 0 {
		return e.cfg.MaxSnapshotDecompressedBytes
	}
	return maxSnapshotDecompressedBytes
}

func (e *Engine) publishWatchLocked(ev coord.WatchEvent, notifyWatchers bool) {
	ringLen := len(e.watchRing)
	if ringLen == 0 {
		e.watchRing = make([]coord.WatchEvent, watchRingSize)
		ringLen = watchRingSize
	}
	if e.watchCount < ringLen {
		e.watchRing[(e.watchHead+e.watchCount)%ringLen] = ev
		e.watchCount++
	} else {
		e.watchCompactedRev = max(e.watchCompactedRev, e.watchRing[e.watchHead].Revision)
		e.watchRing[e.watchHead] = ev
		e.watchHead = (e.watchHead + 1) % ringLen
	}
	if !notifyWatchers {
		// If any live watchers remain registered while applying in follower mode
		// (e.g. async step-down CloseAllWatchers hasn't executed yet), close them
		// immediately under e.mu so no watcher can silently skip an applied revision
		// if this node regains leadership later.
		if len(e.watchers) > 0 {
			for id, sub := range e.watchers {
				delete(e.watchers, id)
				sub.close()
			}
		}
		return
	}
	for id, sub := range e.watchers {
		if sub.prefix != "" && !strings.HasPrefix(ev.Entry.Key, sub.prefix) {
			continue
		}
		if ev.Revision > 0 && ev.Revision <= sub.lastRev {
			continue
		}
		if sub.closed.Load() {
			delete(e.watchers, id)
			continue
		}
		if !sub.enqueue(ev) {
			delete(e.watchers, id)
			sub.close()
		}
	}
}

func (e *Engine) backgroundLoop(ctx context.Context) {
	defer e.bgWG.Done()
	sweepTicker := time.NewTicker(e.cfg.SweepInterval)
	defer sweepTicker.Stop()
	var backupCh <-chan time.Time
	if e.cfg.BackupStore != nil && e.cfg.SnapshotInterval > 0 {
		bt := time.NewTicker(e.cfg.SnapshotInterval)
		backupCh = bt.C
		defer bt.Stop()
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-sweepTicker.C:
			now := e.now()
			e.SweepEphemeral(now)
			for _, k := range e.ExpiredKeys(now, 256) {
				_ = e.submit(ctx, &commitReq{ctx: ctx, kind: cmdDeleteExpired, key: k})
			}
			if e.wal != nil && e.wal.Size() >= e.cfg.SnapshotWALBytes {
				_ = e.CompactLocal(ctx)
			}
		case <-backupCh:
			_ = e.BackupSnapshotToS3(ctx)
		}
	}
}

func (e *Engine) Close() error {
	if e == nil {
		return nil
	}
	if e.bgCancel != nil {
		e.bgCancel()
		e.bgWG.Wait()
	}
	if e.cfg.BackupStore != nil && !e.cfg.DisableS3AutoLifecycle {
		bctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = e.BackupSnapshotToS3(bctx)
		cancel()
	}
	if e.wal != nil {
		e.inboxMu.Lock()
		already := e.inboxClosed
		e.inboxClosed = true
		e.inboxMu.Unlock()
		if !already {
			select {
			case e.inboxCh <- struct{}{}:
			default:
			}
			<-e.commitDone
		}
	}
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return nil
	}
	e.closed = true
	e.closeWatchersLocked()
	e.mu.Unlock()
	var errs []error
	if e.wal != nil {
		errs = append(errs, e.wal.Close())
	}
	if e.dirLock != nil {
		errs = append(errs, e.dirLock.Close())
	}
	return errors.Join(errs...)
}

func newLeaseToken() (string, error) {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", err
	}
	return "ctok-" + hex.EncodeToString(raw[:]), nil
}
