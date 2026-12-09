package storage

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/trace"
)

type localReadView struct {
	started time.Time
	span    trace.SpanContext
}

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

type viewRuntime struct {
	mu               sync.Mutex
	views            map[string]*localViewGate
	ingestAdmissions map[string]*localViewGate
}

func newViewRuntime() *viewRuntime {
	return &viewRuntime{
		views:            make(map[string]*localViewGate),
		ingestAdmissions: make(map[string]*localViewGate),
	}
}

type GCReadViewDiagnostics struct {
	Active           int     `json:"active_read_views,omitempty"`
	RetiredKeys      int     `json:"retired_keys,omitempty"`
	OldestAgeSeconds float64 `json:"oldest_read_view_age_seconds,omitempty"`
	OldestTraceID    string  `json:"oldest_read_view_trace_id,omitempty"`
	OldestSpanID     string  `json:"oldest_read_view_span_id,omitempty"`
}

type GCFileChanges struct {
	DeletedFiles       uint64 `json:"deleted_files,omitempty"`
	DeletedDirectories uint64 `json:"deleted_directories,omitempty"`
}

type gcFileChangesKey struct{}

type gcFileChanges struct {
	files       atomic.Uint64
	directories atomic.Uint64
}

// PinReadView protects in-process reads on this node while lifecycle operations
// (purge/restore/repair) wait exclusively and in-process GC defers retired keys.
func (s *TenantStore) PinReadView(ctx context.Context, tenantID string) (func(), error) {
	return s.lockLocalGateWithEpoch(ctx, tenantID, false, false, true)
}

func (s *TenantStore) lockReadViews(ctx context.Context, tenantID string, write bool) (func(), error) {
	return s.lockLocalGate(ctx, tenantID, write, false)
}

func (s *TenantStore) lockGCReadViews(ctx context.Context, tenantID string) (func(), error) {
	return s.lockLocalGate(ctx, tenantID, false, false)
}

func (s *TenantStore) beginIngestAcceptance(ctx context.Context, tenantID string) (release func(), err error) {
	ctx, span := startStorageSpan(ctx, "graphdb.storage.ingest.accept.local_gate", tenantTraceAttr(tenantID))
	defer func() { endStorageSpan(span, err) }()
	return s.lockLocalGate(ctx, tenantID, false, true)
}

func (s *TenantStore) pauseLocalIngest(ctx context.Context, tenantID string) (release func(), err error) {
	if admission, ok := s.taskAdmissionFromContext(ctx); ok && s.ingestBarrier != nil {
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
	if s.ingestBarrier != nil {
		if err := s.ingestBarrier(ctx, tenantID); err != nil {
			release()
			return nil, err
		}
	}
	return release, nil
}

func (s *TenantStore) lockLocalGate(ctx context.Context, tenantID string, write, admission bool) (func(), error) {
	return s.lockLocalGateWithEpoch(ctx, tenantID, write, admission, false)
}

func (s *TenantStore) ensureViewRuntime() *viewRuntime {
	s.lockMu.Lock()
	if s.viewGateRuntime == nil {
		s.viewGateRuntime = newViewRuntime()
	}
	r := s.viewGateRuntime
	s.lockMu.Unlock()
	return r
}

func (s *TenantStore) lockLocalGateWithEpoch(ctx context.Context, tenantID string, write, admission, trackEpoch bool) (func(), error) {
	if tenantID == "" {
		return func() {}, nil
	}
	if err := ValidateTenantID(tenantID); err != nil {
		return func() {}, nil
	}
	r := s.ensureViewRuntime()
	key := s.tenantObjectPrefix(tenantID)
	r.mu.Lock()
	gates := r.views
	if admission {
		gates = r.ingestAdmissions
	}
	g := gates[key]
	if g == nil {
		g = &localViewGate{changed: make(chan struct{})}
		gates[key] = g
	}
	g.refs++
	finishRef := func() {
		g.refs--
		if g.waiting > 0 || g.waitingReaders > 0 {
			close(g.changed)
			g.changed = make(chan struct{})
		} else if g.refs == 0 {
			delete(gates, key)
			g.retired = nil
		}
	}
	pin := func() uint64 {
		g.clock++
		if g.active == nil {
			g.active = make(map[uint64]localReadView)
		}
		g.active[g.clock] = localReadView{started: time.Now(), span: trace.SpanContextFromContext(ctx)}
		return g.clock
	}
	if !write && !g.writer && g.waiting == 0 && ctx.Err() == nil {
		g.readers++
		var epoch uint64
		if trackEpoch {
			epoch = pin()
		}
		r.mu.Unlock()
		var released atomic.Bool
		return func() {
			if !released.CompareAndSwap(false, true) {
				return
			}
			r.mu.Lock()
			if trackEpoch {
				delete(g.active, epoch)
			}
			g.readers--
			finishRef()
			r.mu.Unlock()
			if trackEpoch {
				s.indexGCCandidates.readViewsReleased(tenantID)
			}
		}, nil
	}
	if err := ctx.Err(); err != nil {
		finishRef()
		r.mu.Unlock()
		return nil, err
	}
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
	for {
		if err := ctx.Err(); err != nil {
			leaveQueue()
			if write && !admission && g.waitingReaders > 0 {
				g.readerTurn = true
			}
			finishRef()
			r.mu.Unlock()
			return nil, err
		}
		if !g.writer && ((write && g.readers == 0 && !g.readerTurn) || (!write && (g.waiting == 0 || g.readerTurn))) {
			leaveQueue()
			var epoch uint64
			if write {
				g.writer = true
			} else {
				g.readers++
				if trackEpoch {
					epoch = pin()
				}
			}
			r.mu.Unlock()
			var released atomic.Bool
			return func() {
				if !released.CompareAndSwap(false, true) {
					return
				}
				r.mu.Lock()
				if write {
					g.writer = false
					g.readerTurn = !admission && g.waitingReaders > 0
				} else {
					if trackEpoch {
						delete(g.active, epoch)
					}
					g.readers--
				}
				finishRef()
				r.mu.Unlock()
				if trackEpoch {
					s.indexGCCandidates.readViewsReleased(tenantID)
				}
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

func (s *TenantStore) notifyViewFileChanged(tenantID, key, name string, removed bool) {
	if tenantID == "" {
		return
	}
	r := s.ensureViewRuntime()
	prefix := s.tenantObjectPrefix(tenantID)
	r.mu.Lock()
	if g := r.views[prefix]; g != nil {
		delete(g.retired, key)
		// Removing historical catalogs cannot introduce a reference. Keep
		// publication invalidation, including version aliases and mutable roots.
		if root, historical := gcRootFile(key, name); root && !(historical && removed) {
			g.rootGeneration++
		}
	}
	r.mu.Unlock()
}

func (s *TenantStore) ReadViewContext(ctx context.Context, tenantID string) (context.Context, func(), error) {
	if tenantID == "" {
		return ctx, func() {}, nil
	}
	key := localViewContextKey{store: s, prefix: s.Prefix, tenant: tenantID}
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

func (s *TenantStore) ReadViewContextCancelable(ctx context.Context, tenantID string) (context.Context, func(), error) {
	viewCtx, release, err := s.ReadViewContext(ctx, tenantID)
	if err != nil {
		return ctx, nil, err
	}
	if tenantID == "" || ValidateTenantID(tenantID) != nil {
		return viewCtx, release, nil
	}
	streamCtx, cancel := context.WithCancel(viewCtx)
	r := s.ensureViewRuntime()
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

func (s *TenantStore) gcReadViewDiagnostics(tenantID string) GCReadViewDiagnostics {
	if tenantID == "" {
		return GCReadViewDiagnostics{}
	}
	r := s.ensureViewRuntime()
	r.mu.Lock()
	defer r.mu.Unlock()
	g := r.views[s.tenantObjectPrefix(tenantID)]
	if g == nil || len(g.active) == 0 {
		return GCReadViewDiagnostics{}
	}
	now := time.Now()
	diag := GCReadViewDiagnostics{Active: len(g.active)}
	var oldest time.Time
	for _, view := range g.active {
		if oldest.IsZero() || view.started.Before(oldest) {
			oldest = view.started
			if view.span.IsValid() {
				diag.OldestTraceID = view.span.TraceID().String()
				diag.OldestSpanID = view.span.SpanID().String()
			}
		}
	}
	if !oldest.IsZero() {
		diag.OldestAgeSeconds = now.Sub(oldest).Seconds()
	}
	return diag
}

type localViewContextKey struct {
	store  *TenantStore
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
