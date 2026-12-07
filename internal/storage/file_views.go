package storage

import (
	"context"
	"sync"
	"time"

	"go.opentelemetry.io/otel/trace"
)

type localViewGate struct {
	clock                  uint64
	active                 map[uint64]localReadView
	cancelers              map[uint64]context.CancelFunc
	retired                map[string]uint64
	rootGeneration         uint64
	refs, readers, waiting int
	waitingReaders         int
	readerTurn             bool
	writer                 bool
	changed                chan struct{}
}

// PinReadView protects even files that a read has not opened yet. GC defers
// reclamation until older views finish; purge and restore still wait exclusively.
func (s *TenantStore) PinReadView(ctx context.Context, tenantID string) (func(), error) {
	release, err := s.lockReadViews(ctx, tenantID, false)
	files := s.localFileStore()
	if err != nil || files == nil {
		return release, err
	}
	r := files.runtime
	r.mu.Lock()
	g := r.views[s.tenantObjectPrefix(tenantID)]
	if g == nil {
		r.mu.Unlock()
		return release, nil
	}
	g.clock++
	epoch := g.clock
	if g.active == nil {
		g.active = make(map[uint64]localReadView)
	}
	g.active[epoch] = localReadView{started: time.Now(), span: trace.SpanContextFromContext(ctx)}
	r.mu.Unlock()
	return sync.OnceFunc(func() {
		r.mu.Lock()
		delete(g.active, epoch)
		r.mu.Unlock()
		release()
		// Check deferred candidates only after releasing both the runtime
		// mutex and the view gate. The queue uses retirement barriers so a
		// newer reader's release cannot repeatedly wake older pinned work.
		s.indexGCCandidates.readViewsReleased(tenantID)
	}), nil
}

func (s *TenantStore) lockReadViews(ctx context.Context, tenantID string, write bool) (func(), error) {
	return s.lockLocalGate(ctx, tenantID, write, false)
}

func (s *TenantStore) beginIngestAcceptance(ctx context.Context, tenantID string) (release func(), err error) {
	ctx, span := startStorageSpan(ctx, "graphdb.storage.ingest.accept.local_gate", tenantTraceAttr(tenantID))
	defer func() { endStorageSpan(span, err) }()
	return s.lockLocalGate(ctx, tenantID, false, true)
}

func (s *TenantStore) pauseLocalIngest(ctx context.Context, tenantID string) (release func(), err error) {
	if admission, ok := s.taskAdmissionFromContext(ctx); ok &&
		s.localFileStore() != nil && s.ingestBarrier != nil {
		// WAL backpressure may require compact. Do not hold either task slot
		// while draining, or while waiting for another direct writer to drain.
		admission.release()
		defer func() {
			if !admission.acquire(ctx) && err == nil {
				release()
				release = nil
				err = ctx.Err()
			}
		}()
	}
	release, err = s.lockLocalGate(ctx, tenantID, true, true)
	if err != nil {
		return nil, err
	}
	if s.localFileStore() != nil && s.ingestBarrier != nil {
		if err := s.ingestBarrier(ctx, tenantID); err != nil {
			release()
			return nil, err
		}
	}
	return release, nil
}

func (s *TenantStore) lockLocalGate(ctx context.Context, tenantID string, write, admission bool) (func(), error) {
	files := exclusiveFileStore(s.Objects)
	if files == nil || tenantID == "" {
		return func() {}, nil
	}
	if err := ValidateTenantID(tenantID); err != nil {
		return func() {}, nil
	}
	releaseOperation, err := files.beginLifecycleOperation(ctx)
	if err != nil {
		return nil, err
	}
	r := files.runtime
	r.mu.Lock()
	gates := r.views
	if admission {
		if r.ingestAdmissions == nil {
			r.ingestAdmissions = make(map[string]*localViewGate)
		}
		gates = r.ingestAdmissions
	}
	key := s.tenantObjectPrefix(tenantID)
	g := gates[key]
	if g == nil {
		g = &localViewGate{changed: make(chan struct{})}
		gates[key] = g
	}
	g.refs++
	var cancelStreams []context.CancelFunc
	if write {
		g.waiting++
		if !admission && len(g.cancelers) > 0 {
			cancelStreams = make([]context.CancelFunc, 0, len(g.cancelers))
			for id, fn := range g.cancelers {
				cancelStreams = append(cancelStreams, fn)
				delete(g.cancelers, id)
			}
		}
	} else {
		g.waitingReaders++
	}
	if len(cancelStreams) > 0 {
		r.mu.Unlock()
		for _, fn := range cancelStreams {
			fn()
		}
		r.mu.Lock()
	}
	leaveQueue := func() {
		if write {
			g.waiting--
		} else {
			g.waitingReaders--
			if g.waitingReaders == 0 {
				g.readerTurn = false
			}
		}
	}
	finishRef := func() {
		g.refs--
		if g.refs == 0 {
			delete(gates, key)
			// A completed GC pass may still hold this gate as a retry hint.
			// No operation can use its retirement proofs after removal, so do
			// not retain thousands of file keys until the next scheduler poll.
			g.retired = nil
		}
		close(g.changed)
		g.changed = make(chan struct{})
	}
	for {
		if err := ctx.Err(); err != nil {
			leaveQueue()
			if write && !admission && g.waitingReaders > 0 {
				// A canceled exclusive operation yields to queued readers.
				g.readerTurn = true
			}
			finishRef()
			r.mu.Unlock()
			releaseOperation()
			return nil, err
		}
		if !g.writer && ((write && g.readers == 0 && !g.readerTurn) || (!write && (g.waiting == 0 || g.readerTurn))) {
			leaveQueue()
			if write {
				g.writer = true
			} else {
				g.readers++
			}
			r.mu.Unlock()
			return func() {
				r.mu.Lock()
				if write {
					g.writer = false
					// Queued reads get a turn between exclusive operations.
					g.readerTurn = !admission && g.waitingReaders > 0
				} else {
					g.readers--
				}
				finishRef()
				r.mu.Unlock()
				releaseOperation()
			}, nil
		}
		changed := g.changed
		r.mu.Unlock()
		select {
		case <-ctx.Done():
		case <-changed:
		}
		r.mu.Lock()
	}
}

// ReadViewContext lets a shared cache load retain the request's view after its
// HTTP caller cancels. This prevents GC from unlinking files still being loaded.
func (s *TenantStore) ReadViewContext(ctx context.Context, tenantID string) (context.Context, func(), error) {
	if s.localFileStore() == nil || tenantID == "" {
		return ctx, func() {}, nil
	}
	key := localViewContextKey{store: s.localFileStore(), prefix: s.Prefix, tenant: tenantID}
	if view, ok := ctx.Value(key).(*localViewReference); ok {
		view.mu.Lock()
		if view.refs > 0 {
			view.refs++
			view.mu.Unlock()
			return ctx, sync.OnceFunc(view.release), nil
		}
		view.mu.Unlock()
	}
	release, err := s.PinReadView(ctx, tenantID)
	if err != nil {
		return ctx, nil, err
	}
	view := &localViewReference{refs: 1, unpin: release}
	return context.WithValue(ctx, key, view), sync.OnceFunc(view.release), nil
}

// ReadViewContextCancelable pins a local read view like ReadViewContext, and
// also registers a canceler on the tenant's localViewGate so an incoming
// exclusive lifecycle operation (purge, restore, recover, repair) cancels
// long-lived streaming reads promptly instead of stalling for minutes.
func (s *TenantStore) ReadViewContextCancelable(ctx context.Context, tenantID string) (context.Context, func(), error) {
	viewCtx, release, err := s.ReadViewContext(ctx, tenantID)
	if err != nil {
		return ctx, nil, err
	}
	files := s.localFileStore()
	if files == nil || tenantID == "" || ValidateTenantID(tenantID) != nil {
		return viewCtx, release, nil
	}
	streamCtx, cancel := context.WithCancel(viewCtx)
	r := files.runtime
	r.mu.Lock()
	g := r.views[s.tenantObjectPrefix(tenantID)]
	var cancelID uint64
	registered := false
	if g != nil {
		if g.waiting > 0 {
			r.mu.Unlock()
			cancel()
			return streamCtx, release, nil
		}
		g.clock++
		cancelID = g.clock
		if g.cancelers == nil {
			g.cancelers = make(map[uint64]context.CancelFunc)
		}
		g.cancelers[cancelID] = cancel
		registered = true
	}
	r.mu.Unlock()
	return streamCtx, sync.OnceFunc(func() {
		if registered {
			r.mu.Lock()
			delete(g.cancelers, cancelID)
			r.mu.Unlock()
		}
		cancel()
		release()
	}), nil
}

type localViewContextKey struct {
	store  *FileStore
	prefix string
	tenant string
}

type localViewReference struct {
	mu    sync.Mutex
	refs  int
	unpin func()
}

func (v *localViewReference) release() {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.refs--
	if v.refs == 0 {
		v.unpin()
	}
}
