package storage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/url"
	"path"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	defaultArchiverWorkers      = 4
	defaultArchiverMaxQueue     = 4096
	defaultArchiverInitialRetry = 50 * time.Millisecond
	defaultArchiverMaxRetry     = 5 * time.Second
	defaultArchiverMaxAttempts  = 12
	controlArchivesDirName      = "control-archives"
	rootControlArchivesSubdir   = "_root"
	controlArchivePutOp         = "put"
	controlArchiveDelOp         = "del"
)

// CoordArchiveStats reports asynchronous control-plane archival health.
type CoordArchiveStats struct {
	Enqueued  uint64 `json:"enqueued"`
	Succeeded uint64 `json:"succeeded"`
	Retried   uint64 `json:"retried"`
	Dropped   uint64 `json:"dropped"`
	Pending   int    `json:"pending"`
	LastError string `json:"last_error,omitempty"`
}

type archiveJob struct {
	objectKey   string
	archiveKey  string
	coalesceKey string // empty for per-version manifest history; objectKey for latest-wins coalescing
	data        []byte
	rev         uint64
	deleted     bool
	attempts    int
	nextRetryAt time.Time
}

type controlArchiverConfig struct {
	Blobs        ObjectStore
	Prefix       string
	Workers      int
	MaxQueue     int
	InitialRetry time.Duration
	MaxRetry     time.Duration
	MaxAttempts  int
	SyncMode     bool
}

// controlArchiver asynchronously mirrors committed control-plane puts/deletes
// to immutable S3 archives with per-key latest-wins coalescing and exponential
// retry so transient S3 failures never cause false-negative commits.
type controlArchiver struct {
	blobs        ObjectStore
	prefix       string
	maxQueue     int
	initialRetry time.Duration
	maxRetry     time.Duration
	maxAttempts  int
	syncMode     bool

	stopCtx    context.Context
	stopCancel context.CancelFunc

	mu          sync.Mutex
	closed      bool
	queue       []*archiveJob
	pendingByK  map[string]*archiveJob
	inFlightByK map[string]int
	latestRev   map[string]uint64
	inFlight    int
	idleWaiters []chan struct{}
	lastErr     string
	wakeCh      chan struct{}
	wg          sync.WaitGroup

	enqueued  atomic.Uint64
	succeeded atomic.Uint64
	retried   atomic.Uint64
	dropped   atomic.Uint64
}

func newControlArchiver(cfg controlArchiverConfig) *controlArchiver {
	workers := cfg.Workers
	if workers <= 0 {
		workers = defaultArchiverWorkers
	}
	maxQueue := cfg.MaxQueue
	if maxQueue <= 0 {
		maxQueue = defaultArchiverMaxQueue
	}
	initRetry := cfg.InitialRetry
	if initRetry <= 0 {
		initRetry = defaultArchiverInitialRetry
	}
	maxRetry := cfg.MaxRetry
	if maxRetry <= 0 {
		maxRetry = defaultArchiverMaxRetry
	}
	maxAttempts := cfg.MaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = defaultArchiverMaxAttempts
	}
	stopCtx, stopCancel := context.WithCancel(context.Background())
	a := &controlArchiver{
		blobs: cfg.Blobs, prefix: cleanPrefix(cfg.Prefix), maxQueue: maxQueue,
		initialRetry: initRetry, maxRetry: maxRetry, maxAttempts: maxAttempts, syncMode: cfg.SyncMode,
		stopCtx: stopCtx, stopCancel: stopCancel,
		pendingByK: make(map[string]*archiveJob), inFlightByK: make(map[string]int), latestRev: make(map[string]uint64),
		wakeCh: make(chan struct{}),
	}
	if !cfg.SyncMode {
		for range workers {
			a.wg.Add(1)
			go a.workerLoop()
		}
	}
	return a
}

func (a *controlArchiver) buildJob(key string, data []byte, rev uint64, deleted bool) (*archiveJob, bool) {
	if a == nil || a.blobs == nil {
		return nil, false
	}
	rel := key
	if a.prefix != "" {
		want := a.prefix + "/"
		if !strings.HasPrefix(key, want) {
			return nil, false
		}
		rel = strings.TrimPrefix(key, want)
	}
	op := controlArchivePutOp
	var payload []byte
	if deleted {
		op = controlArchiveDelOp
	} else {
		payload = append([]byte(nil), data...)
	}
	sum := sha256.Sum256(payload)
	shortHash := hex.EncodeToString(sum[:8])

	if strings.HasPrefix(rel, "wal/writers/") {
		streamID, sub, ok := strings.Cut(strings.TrimPrefix(rel, "wal/writers/"), "/")
		if !ok || streamID == "" || sub != ingestWALCheckpointObject {
			return nil, false
		}
		name := fmt.Sprintf("r%020d-%s-%s.wal", rev, op, shortHash)
		return &archiveJob{
			objectKey: key, archiveKey: path.Join(a.prefix, "wal", "writers", streamID, "checkpoints", name),
			coalesceKey: key, data: payload, rev: rev, deleted: deleted,
		}, true
	}
	if rel == "coordination/mode.json" || strings.HasPrefix(rel, "control/") {
		name := fmt.Sprintf("r%020d-%s-%s.bin", rev, op, shortHash)
		return &archiveJob{
			objectKey: key, archiveKey: path.Join(a.prefix, controlArchivesDirName, rootControlArchivesSubdir, url.PathEscape(rel), name),
			coalesceKey: key, data: payload, rev: rev, deleted: deleted,
		}, true
	}
	if !strings.HasPrefix(rel, "tenants/") {
		return nil, false
	}
	tenantID, rest, ok := strings.Cut(strings.TrimPrefix(rel, "tenants/"), "/")
	if !ok || tenantID == "" || rest == "" || rest == "control/writer-lease.parquet" || strings.HasPrefix(rest, "control/readers/") {
		return nil, false
	}
	switch {
	case rest == "manifest.parquet" && !deleted:
		var ver, epoch, snapVer int64
		if m, err := decodeParquetManifest(context.Background(), payload); err == nil {
			ver, epoch, snapVer = m.Version, m.WriterFenceEpoch, m.SnapshotVersion
		}
		name := fmt.Sprintf("%020d-r%020d-e%d-s%d-%s.parquet", ver, rev, epoch, snapVer, shortHash)
		return &archiveJob{
			objectKey: key, archiveKey: path.Join(a.prefix, "tenants", tenantID, "manifests", name),
			data: payload, rev: rev,
		}, true
	case rest == "metadata.parquet" && !deleted:
		name := fmt.Sprintf("%020d-%s.parquet", rev, shortHash)
		return &archiveJob{
			objectKey: key, archiveKey: path.Join(a.prefix, "tenants", tenantID, "metadata-snapshots", name),
			coalesceKey: key, data: payload, rev: rev,
		}, true
	default:
		name := fmt.Sprintf("r%020d-%s-%s.bin", rev, op, shortHash)
		return &archiveJob{
			objectKey: key, archiveKey: path.Join(a.prefix, "tenants", tenantID, controlArchivesDirName, url.PathEscape(rest), name),
			coalesceKey: key, data: payload, rev: rev, deleted: deleted,
		}, true
	}
}

func (a *controlArchiver) Enqueue(ctx context.Context, key string, data []byte, rev uint64, deleted bool) error {
	job, ok := a.buildJob(key, data, rev, deleted)
	if !ok {
		return nil
	}
	if a.syncMode {
		a.enqueued.Add(1)
		if err := a.blobs.Put(ctx, job.archiveKey, job.data); err != nil {
			a.mu.Lock()
			a.lastErr = err.Error()
			a.mu.Unlock()
			return err
		}
		a.succeeded.Add(1)
		return nil
	}
	a.mu.Lock()
	if a.closed {
		a.mu.Unlock()
		return nil
	}
	a.enqueued.Add(1)
	if job.coalesceKey != "" {
		if job.rev < a.latestRev[job.coalesceKey] {
			a.mu.Unlock()
			return nil
		}
		if len(a.latestRev) >= a.maxQueue*4 {
			for k := range a.latestRev {
				if _, pend := a.pendingByK[k]; !pend && a.inFlightByK[k] == 0 {
					delete(a.latestRev, k)
					if len(a.latestRev) <= a.maxQueue*2 {
						break
					}
				}
			}
		}
		a.latestRev[job.coalesceKey] = job.rev
		if existing, exists := a.pendingByK[job.coalesceKey]; exists {
			*existing = *job
			a.broadcastWakeLocked()
			a.mu.Unlock()
			return nil
		}
		if len(a.queue) >= a.maxQueue {
			a.evictOneLocked()
		}
		a.pendingByK[job.coalesceKey] = job
	} else if len(a.queue) >= a.maxQueue {
		a.evictOneLocked()
	}
	a.queue = append(a.queue, job)
	a.broadcastWakeLocked()
	a.mu.Unlock()
	return nil
}

// evictOneLocked prefers evicting an oldest coalesced job over an irreplaceable
// per-version manifest archive and zeroes the tail pointer to avoid slice leaks (Bug #22C).
func (a *controlArchiver) evictOneLocked() {
	if len(a.queue) == 0 {
		return
	}
	dropIdx := 0
	for i, j := range a.queue {
		if j.coalesceKey != "" {
			dropIdx = i
			break
		}
	}
	evicted := a.queue[dropIdx]
	copy(a.queue[dropIdx:], a.queue[dropIdx+1:])
	a.queue[len(a.queue)-1] = nil
	a.queue = a.queue[:len(a.queue)-1]
	if evicted.coalesceKey != "" && a.pendingByK[evicted.coalesceKey] == evicted {
		delete(a.pendingByK, evicted.coalesceKey)
		if a.latestRev[evicted.coalesceKey] == evicted.rev {
			delete(a.latestRev, evicted.coalesceKey)
		}
	}
	a.dropped.Add(1)
}

func (a *controlArchiver) broadcastWakeLocked() {
	close(a.wakeCh)
	a.wakeCh = make(chan struct{})
}

func (a *controlArchiver) workerLoop() {
	defer a.wg.Done()
	for {
		job, waitDur, wakeCh, stopped := a.nextJob()
		if stopped {
			return
		}
		if job == nil {
			if waitDur > 0 {
				t := time.NewTimer(waitDur)
				select {
				case <-wakeCh:
				case <-t.C:
				case <-a.stopCtx.Done():
					t.Stop()
					return
				}
				t.Stop()
			} else {
				select {
				case <-wakeCh:
				case <-a.stopCtx.Done():
					return
				}
			}
			continue
		}
		a.executeJob(job)
	}
}

func (a *controlArchiver) nextJob() (*archiveJob, time.Duration, <-chan struct{}, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	// Always honor shutdown even when retrying jobs remain queued (Bug #22B).
	if a.closed {
		return nil, 0, nil, true
	}
	if len(a.queue) == 0 {
		return nil, 0, a.wakeCh, false
	}
	now := time.Now()
	bestIdx := -1
	var earliestRetry time.Time
	for i, job := range a.queue {
		if job.nextRetryAt.IsZero() || !now.Before(job.nextRetryAt) {
			bestIdx = i
			break
		}
		if earliestRetry.IsZero() || job.nextRetryAt.Before(earliestRetry) {
			earliestRetry = job.nextRetryAt
		}
	}
	if bestIdx < 0 {
		return nil, max(time.Until(earliestRetry), time.Millisecond), a.wakeCh, false
	}
	job := a.queue[bestIdx]
	copy(a.queue[bestIdx:], a.queue[bestIdx+1:])
	a.queue[len(a.queue)-1] = nil
	a.queue = a.queue[:len(a.queue)-1]
	if job.coalesceKey != "" {
		if a.pendingByK[job.coalesceKey] == job {
			delete(a.pendingByK, job.coalesceKey)
		}
		a.inFlightByK[job.coalesceKey]++
	}
	a.inFlight++
	return job, 0, nil, false
}

func (a *controlArchiver) executeJob(job *archiveJob) {
	if job.coalesceKey != "" {
		a.mu.Lock()
		superseded := job.rev < a.latestRev[job.coalesceKey]
		a.mu.Unlock()
		if superseded {
			a.finishInFlight(job)
			return
		}
	}
	putCtx, cancel := context.WithTimeout(a.stopCtx, 15*time.Second)
	err := a.blobs.Put(putCtx, job.archiveKey, job.data)
	cancel()
	if err == nil {
		a.succeeded.Add(1)
		a.finishInFlight(job)
		return
	}

	job.attempts++
	a.mu.Lock()
	a.lastErr = err.Error()
	a.decInFlightKeyLocked(job.coalesceKey)
	superseded := job.coalesceKey != "" && job.rev < a.latestRev[job.coalesceKey]
	if !a.closed && !superseded && job.attempts < a.maxAttempts {
		delay := min(a.initialRetry<<min(job.attempts-1, 10), a.maxRetry)
		job.nextRetryAt = time.Now().Add(delay)
		if job.coalesceKey != "" {
			if existing, exists := a.pendingByK[job.coalesceKey]; !exists {
				if len(a.queue) >= a.maxQueue {
					a.evictOneLocked()
				}
				a.pendingByK[job.coalesceKey] = job
				a.queue = append(a.queue, job)
			} else if existing.rev < job.rev {
				*existing = *job
			}
		} else {
			if len(a.queue) >= a.maxQueue {
				a.evictOneLocked()
			}
			a.queue = append(a.queue, job)
		}
		a.retried.Add(1)
	} else {
		if !superseded {
			a.dropped.Add(1)
		}
		a.pruneLatestRevLocked(job)
	}
	a.inFlight--
	a.notifyIdleLocked()
	a.broadcastWakeLocked()
	a.mu.Unlock()
}

func (a *controlArchiver) decInFlightKeyLocked(coalesceKey string) {
	if coalesceKey == "" {
		return
	}
	if n := a.inFlightByK[coalesceKey] - 1; n > 0 {
		a.inFlightByK[coalesceKey] = n
	} else {
		delete(a.inFlightByK, coalesceKey)
	}
}

func (a *controlArchiver) pruneLatestRevLocked(job *archiveJob) {
	if job.coalesceKey != "" && a.latestRev[job.coalesceKey] == job.rev {
		if _, pending := a.pendingByK[job.coalesceKey]; !pending && a.inFlightByK[job.coalesceKey] == 0 {
			delete(a.latestRev, job.coalesceKey)
		}
	}
}

func (a *controlArchiver) finishInFlight(job *archiveJob) {
	a.mu.Lock()
	a.decInFlightKeyLocked(job.coalesceKey)
	a.pruneLatestRevLocked(job)
	a.inFlight--
	a.notifyIdleLocked()
	a.mu.Unlock()
}

func (a *controlArchiver) notifyIdleLocked() {
	if len(a.queue) == 0 && a.inFlight == 0 {
		if len(a.latestRev) > a.maxQueue*2 {
			clear(a.latestRev)
		}
		for _, ch := range a.idleWaiters {
			close(ch)
		}
		a.idleWaiters = nil
	}
}

func (a *controlArchiver) Flush(ctx context.Context) error {
	if a == nil || a.syncMode {
		return nil
	}
	a.mu.Lock()
	if len(a.queue) == 0 && a.inFlight == 0 {
		a.mu.Unlock()
		return nil
	}
	if a.closed {
		a.mu.Unlock()
		return ErrObjectStoreUnavailable
	}
	for _, job := range a.queue {
		job.nextRetryAt = time.Time{}
	}
	waitCh := make(chan struct{})
	a.idleWaiters = append(a.idleWaiters, waitCh)
	a.broadcastWakeLocked()
	a.mu.Unlock()

	select {
	case <-waitCh:
		a.mu.Lock()
		closedWithPending := a.closed && (len(a.queue) > 0 || a.inFlight > 0)
		a.mu.Unlock()
		if closedWithPending {
			return ErrObjectStoreUnavailable
		}
		return nil
	case <-ctx.Done():
		a.mu.Lock()
		for i, ch := range a.idleWaiters {
			if ch == waitCh {
				a.idleWaiters = append(a.idleWaiters[:i], a.idleWaiters[i+1:]...)
				break
			}
		}
		a.mu.Unlock()
		return ctx.Err()
	}
}

func (a *controlArchiver) Close(ctx context.Context) error {
	if a == nil || a.syncMode {
		return nil
	}
	flushErr := a.Flush(ctx)
	a.mu.Lock()
	if a.closed {
		a.mu.Unlock()
		return flushErr
	}
	a.closed = true
	for _, ch := range a.idleWaiters {
		close(ch)
	}
	a.idleWaiters = nil
	a.broadcastWakeLocked()
	a.mu.Unlock()
	a.stopCancel()
	a.wg.Wait()
	return flushErr
}

func (a *controlArchiver) Stats() CoordArchiveStats {
	if a == nil {
		return CoordArchiveStats{}
	}
	a.mu.Lock()
	pending, lastErr := len(a.queue)+a.inFlight, a.lastErr
	a.mu.Unlock()
	return CoordArchiveStats{
		Enqueued: a.enqueued.Load(), Succeeded: a.succeeded.Load(),
		Retried: a.retried.Load(), Dropped: a.dropped.Load(),
		Pending: pending, LastError: lastErr,
	}
}

func parseRevOpFileName(fileName, ext string) (rev uint64, deleted bool, ok bool) {
	if !strings.HasPrefix(fileName, "r") || !strings.HasSuffix(fileName, ext) {
		return 0, false, false
	}
	parts := strings.Split(strings.TrimSuffix(strings.TrimPrefix(fileName, "r"), ext), "-")
	if len(parts) < 3 {
		return 0, false, false
	}
	r, err := strconv.ParseUint(parts[0], 10, 64)
	if err != nil {
		return 0, false, false
	}
	switch parts[1] {
	case controlArchivePutOp:
		return r, false, true
	case controlArchiveDelOp:
		return r, true, true
	default:
		return 0, false, false
	}
}

func parseControlArchiveEntry(relUnderControlArchives string) (rest string, rev uint64, deleted bool, ok bool) {
	escaped, fileName, splitOK := strings.Cut(relUnderControlArchives, "/")
	if !splitOK || escaped == "" {
		return "", 0, false, false
	}
	unescaped, err := url.PathUnescape(escaped)
	if err != nil || unescaped == "" {
		return "", 0, false, false
	}
	rev, deleted, ok = parseRevOpFileName(fileName, ".bin")
	return unescaped, rev, deleted, ok
}

func parseWALCheckpointArchive(fileName string) (rev uint64, deleted bool, ok bool) {
	return parseRevOpFileName(fileName, ".wal")
}
