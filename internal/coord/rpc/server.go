package rpc

import (
	"context"
	"crypto/subtle"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/coord"
	coordraft "github.com/SamuelSupe/graphdb/v3/internal/coord/raft"
)

type rpcOp uint8

const (
	opGet rpcOp = iota + 1
	opList
	opCAS
	opDelete
	opAcquireLease
	opRenewLease
	opReleaseLease
	opGetLease
	opListLeases
	opEnsureMinEpoch
	opStats
)

const (
	errOK uint8 = iota
	errNotFound
	errCASConflict
	errKeyExists
	errLeaseHeld
	errLeaseFenced
	errUnavailable
	errInternal
	errForbidden
	errNotLeader
	errWatchCompacted
)

const (
	maxRPCBodyBytes          = 32 << 20
	maxReaderHeartbeatBytes  = 64 << 10
	maxReaderHeartbeatTTL    = 2 * time.Hour
	maxLeaseOwnerEndpointLen = 512
	watchHeartbeatPeriod     = 15 * time.Second
)

type watchFrame struct {
	Heartbeat bool              `json:"heartbeat,omitempty"`
	Revision  uint64            `json:"revision,omitempty"`
	Event     *coord.WatchEvent `json:"event,omitempty"`
}

type InspectResponse struct {
	Stats       coord.Stats    `json:"stats"`
	Leases      []coord.Lease  `json:"leases"`
	Entries     []InspectEntry `json:"entries,omitempty"`
	GeneratedAt time.Time      `json:"generated_at"`
}

type InspectEntry struct {
	Key       string    `json:"key"`
	Revision  uint64    `json:"revision"`
	SizeBytes int       `json:"size_bytes"`
	UpdatedAt time.Time `json:"updated_at"`
	ExpiresAt time.Time `json:"expires_at,omitempty"`
}

func errorCodeOf(err error) uint8 {
	switch {
	case err == nil:
		return errOK
	case errors.Is(err, coord.ErrNotFound):
		return errNotFound
	case errors.Is(err, coord.ErrCASConflict):
		return errCASConflict
	case errors.Is(err, coord.ErrKeyExists):
		return errKeyExists
	case errors.Is(err, coord.ErrLeaseHeld):
		return errLeaseHeld
	case errors.Is(err, coord.ErrLeaseFenced):
		return errLeaseFenced
	case errors.Is(err, coord.ErrUnavailable):
		return errUnavailable
	case errors.Is(err, coord.ErrForbidden):
		return errForbidden
	case errors.Is(err, coord.ErrNotLeader):
		return errNotLeader
	case errors.Is(err, coord.ErrWatchCompacted):
		return errWatchCompacted
	default:
		return errInternal
	}
}

func errorFromCode(code uint8, msg string) error {
	switch code {
	case errOK:
		return nil
	case errNotFound:
		return fmt.Errorf("%w: %s", coord.ErrNotFound, msg)
	case errCASConflict:
		return fmt.Errorf("%w: %s", coord.ErrCASConflict, msg)
	case errKeyExists:
		return fmt.Errorf("%w: %s", coord.ErrKeyExists, msg)
	case errLeaseHeld:
		return fmt.Errorf("%w: %s", coord.ErrLeaseHeld, msg)
	case errLeaseFenced:
		return fmt.Errorf("%w: %s", coord.ErrLeaseFenced, msg)
	case errUnavailable:
		return fmt.Errorf("%w: %s", coord.ErrUnavailable, msg)
	case errForbidden:
		return fmt.Errorf("%w: %s", coord.ErrForbidden, msg)
	case errNotLeader:
		return &coord.NotLeaderError{LeaderEndpoint: strings.TrimSpace(msg)}
	case errWatchCompacted:
		return fmt.Errorf("%w: %s", coord.ErrWatchCompacted, msg)
	default:
		return fmt.Errorf("coord rpc error (%d): %s", code, msg)
	}
}

func httpStatusOf(err error) int {
	switch errorCodeOf(err) {
	case errNotFound:
		return http.StatusNotFound
	case errCASConflict, errKeyExists:
		return http.StatusConflict
	case errLeaseHeld:
		return http.StatusLocked
	case errLeaseFenced:
		return http.StatusPreconditionFailed
	case errUnavailable, errNotLeader:
		return http.StatusServiceUnavailable
	case errForbidden:
		return http.StatusForbidden
	case errWatchCompacted:
		return http.StatusGone
	default:
		return http.StatusInternalServerError
	}
}

type authRole uint8

const (
	roleNone authRole = iota
	roleReadOnly
	roleReadWrite
)

type authRoleCtxKey struct{}

func authRoleFromContext(ctx context.Context) authRole {
	if role, ok := ctx.Value(authRoleCtxKey{}).(authRole); ok {
		return role
	}
	return roleReadWrite
}

func isReaderHeartbeatKVKey(key string) bool {
	if !strings.HasPrefix(key, "/kv/") || strings.Contains(key, "..") {
		return false
	}
	idx := strings.Index(key, "/tenants/")
	if idx < 0 {
		return false
	}
	rest := key[idx+len("/tenants/"):]
	tid, tail, ok := strings.Cut(rest, "/")
	if !ok || tid == "" || !strings.HasPrefix(tail, "control/readers/") {
		return false
	}
	leaf := strings.TrimPrefix(tail, "control/readers/")
	return leaf != "" && !strings.Contains(leaf, "/")
}

type ServerConfig struct {
	Store                  coord.Store
	RaftHandler            coordraft.RPCHandler // optional; when set, mounts /coord/raft/v1/* peer endpoints
	ClusterID              string               // optional cluster identity reported via Stats for split-brain checks
	AuthToken              string               // read-write / admin Bearer token
	ReadAuthToken          string               // optional read-only Bearer token (readers + watch + ephemeral heartbeats)
	TLSCertFile            string
	TLSKeyFile             string
	TLSClientCAFile        string
	TLSConfig              *tls.Config
	MaxBodyBytes           int64
	WatchHeartbeatPeriod   time.Duration
	ReadHeaderTimeout      time.Duration
	IdleTimeout            time.Duration
	ReadRoleWriteAllowFunc func(key string) bool // optional predicate for ephemeral writes under ReadAuthToken; defaults to reader heartbeat keys
}

type Server struct {
	store                coord.Store
	raftMode             bool
	clusterID            string
	authToken            string
	readAuthToken        string
	tlsConfig            *tls.Config
	maxBodyBytes         int64
	watchHeartbeatPeriod time.Duration
	readHeaderTimeout    time.Duration
	idleTimeout          time.Duration
	allowReadRoleWrite   func(key string) bool
	mux                  *http.ServeMux
	closeOnce            sync.Once
	closeCh              chan struct{}
}

func NewServer(cfg ServerConfig) (*Server, error) {
	if cfg.Store == nil {
		return nil, fmt.Errorf("coord rpc: Store is required")
	}
	authTok := strings.TrimSpace(cfg.AuthToken)
	readTok := strings.TrimSpace(cfg.ReadAuthToken)
	if readTok != "" && authTok == "" {
		return nil, fmt.Errorf("coord rpc: ReadAuthToken requires AuthToken to be set")
	}
	tlsCfg, err := BuildServerTLSConfig(cfg.TLSCertFile, cfg.TLSKeyFile, cfg.TLSClientCAFile, cfg.TLSConfig)
	if err != nil {
		return nil, err
	}
	raftHandler := cfg.RaftHandler
	if raftHandler == nil {
		if rh, ok := cfg.Store.(coordraft.RPCHandler); ok {
			raftHandler = rh
		}
	}
	maxBody := cfg.MaxBodyBytes
	if maxBody <= 0 {
		maxBody = maxRPCBodyBytes
	}
	watchHB := cfg.WatchHeartbeatPeriod
	if watchHB <= 0 {
		watchHB = watchHeartbeatPeriod
	}
	readHeaderTimeout := cfg.ReadHeaderTimeout
	if readHeaderTimeout <= 0 {
		readHeaderTimeout = 10 * time.Second
	}
	idleTimeout := cfg.IdleTimeout
	if idleTimeout <= 0 {
		idleTimeout = 120 * time.Second
	}
	allowReadWrite := cfg.ReadRoleWriteAllowFunc
	if allowReadWrite == nil {
		allowReadWrite = isReaderHeartbeatKVKey
	}
	s := &Server{
		store: cfg.Store, raftMode: raftHandler != nil, clusterID: strings.TrimSpace(cfg.ClusterID),
		authToken: authTok, readAuthToken: readTok,
		tlsConfig: tlsCfg, maxBodyBytes: maxBody, watchHeartbeatPeriod: watchHB,
		readHeaderTimeout: readHeaderTimeout, idleTimeout: idleTimeout,
		allowReadRoleWrite: allowReadWrite,
		mux:                http.NewServeMux(), closeCh: make(chan struct{}),
	}
	s.mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	s.mux.HandleFunc("/readyz", s.handleReadyz)
	s.mux.HandleFunc("/metrics", s.withRole(roleReadOnly, s.handleMetrics))
	s.mux.HandleFunc("/coord/v1/bin", s.withRole(roleReadOnly, s.handleBinOp))
	s.mux.HandleFunc("/coord/v1/watch", s.withRole(roleReadOnly, s.handleWatch))
	s.mux.HandleFunc("/coord/v1/snapshot", s.withRole(roleReadWrite, s.handleSnapshot))
	s.mux.HandleFunc("/coord/v1/inspect", s.withRole(roleReadOnly, s.handleInspect))
	s.mux.HandleFunc("/coord/v1/cluster/members", s.withRole(roleReadOnly, s.handleClusterMembers))
	if raftHandler != nil {
		coordraft.RegisterHandlers(s.mux, raftHandler, authTok)
	}
	return s, nil
}

func (s *Server) Handler() http.Handler  { return s.mux }
func (s *Server) TLSConfig() *tls.Config { return s.tlsConfig }

// Shutdown immediately terminates active long-lived /coord/v1/watch streams so
// http.Server.Shutdown does not stall waiting for watch clients to disconnect.
func (s *Server) Shutdown() {
	if s != nil {
		s.closeOnce.Do(func() { close(s.closeCh) })
	}
}

func (s *Server) NewHTTPServer(addr string) *http.Server {
	if s.tlsConfig != nil {
		return &http.Server{
			Addr: addr, Handler: s.mux, TLSConfig: s.tlsConfig.Clone(),
			ReadHeaderTimeout: s.readHeaderTimeout, IdleTimeout: s.idleTimeout,
		}
	}
	var p http.Protocols
	p.SetHTTP1(true)
	p.SetUnencryptedHTTP2(true)
	return &http.Server{Addr: addr, Handler: s.mux, ReadHeaderTimeout: s.readHeaderTimeout, IdleTimeout: s.idleTimeout, Protocols: &p}
}

func constantTimeTokenMatch(candidate, expected string) bool {
	if expected == "" || len(candidate) != len(expected) {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(candidate), []byte(expected)) == 1
}

func (s *Server) withRole(minRole authRole, next http.HandlerFunc) http.HandlerFunc {
	if s.authToken == "" && s.readAuthToken == "" {
		return next
	}
	return func(w http.ResponseWriter, r *http.Request) {
		auth := strings.TrimSpace(r.Header.Get("Authorization"))
		tok := ""
		if len(auth) > 7 && strings.EqualFold(auth[:7], "Bearer ") {
			tok = strings.TrimSpace(auth[7:])
		}
		role := roleNone
		switch {
		case constantTimeTokenMatch(tok, s.authToken):
			role = roleReadWrite
		case constantTimeTokenMatch(tok, s.readAuthToken):
			role = roleReadOnly
		default:
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		if role < minRole {
			http.Error(w, "forbidden: read-write token required", http.StatusForbidden)
			return
		}
		next(w, r.WithContext(context.WithValue(r.Context(), authRoleCtxKey{}, role)))
	}
}

func (s *Server) handleBinOp(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	rc := http.NewResponseController(w)
	_ = rc.SetReadDeadline(time.Now().Add(30 * time.Second))
	defer func() { _ = rc.SetReadDeadline(time.Time{}) }()
	r.Body = http.MaxBytesReader(w, r.Body, s.maxBodyBytes)
	raw, err := io.ReadAll(r.Body)
	_ = r.Body.Close()
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			http.Error(w, "request body too large", http.StatusRequestEntityTooLarge)
			return
		}
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	if len(raw) == 0 {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	rd := coord.BinReader{B: raw}
	op := rpcOp(rd.U8())
	ctx := r.Context()
	var out coord.BinWriter
	var opErr error
	switch op {
	case opGet:
		if k := rd.Str(); rd.Err == nil {
			if e, err := s.store.Get(ctx, k); err == nil {
				out.U8(errOK)
				out.Entry(e)
			} else {
				opErr = err
			}
		}
	case opList:
		if p, a, l := rd.Str(), rd.Str(), int(rd.U32()); rd.Err == nil {
			if items, next, err := s.store.ListPrefix(ctx, p, a, l); err == nil {
				// Bound binary response payload strictly below maxRPCBodyBytes (32 MiB)
				// so listing hundreds of 64 KiB inline control objects never overflows
				// rpc.Client's frame limit; resume cleanly from the last emitted key.
				maxListRespBytes := int(s.maxBodyBytes / 2)
				if maxListRespBytes <= 0 {
					maxListRespBytes = maxRPCBodyBytes / 2
				}
				emitted := len(items)
				usedBytes := 0
				for i, item := range items {
					est := 48 + len(item.Key) + len(item.Value)
					if i > 0 && usedBytes+est > maxListRespBytes {
						emitted = i
						next = items[i-1].Key
						break
					}
					usedBytes += est
				}
				out.U8(errOK)
				out.Str(next)
				out.U32(uint32(emitted))
				for _, item := range items[:emitted] {
					out.Entry(item)
				}
			} else {
				opErr = err
			}
		}
	case opCAS:
		if k, v, ttl, c := rd.Str(), rd.Bytes(), time.Duration(int64(rd.U64())), rd.Cond(); rd.Err == nil {
			if authRoleFromContext(ctx) < roleReadWrite {
				if !c.Ephemeral || !s.allowReadRoleWrite(k) {
					opErr = fmt.Errorf("%w: write operation requires read-write token", coord.ErrForbidden)
				} else if ttl <= 0 || ttl > maxReaderHeartbeatTTL || len(v) > maxReaderHeartbeatBytes {
					opErr = fmt.Errorf("%w: reader heartbeat requires 0 < ttl <= %s and value <= %d bytes", coord.ErrForbidden, maxReaderHeartbeatTTL, maxReaderHeartbeatBytes)
				}
			}
			if opErr == nil {
				if e, err := s.store.CompareAndSwap(ctx, k, v, ttl, c); err == nil {
					out.U8(errOK)
					out.Entry(e)
				} else {
					opErr = err
				}
			}
		}
	case opDelete:
		if k, c := rd.Str(), rd.Cond(); rd.Err == nil {
			if authRoleFromContext(ctx) < roleReadWrite && !(c.Ephemeral && s.allowReadRoleWrite(k)) {
				opErr = fmt.Errorf("%w: delete operation requires read-write token", coord.ErrForbidden)
			} else if vd, ok := s.store.(coord.VersionedDeleter); ok {
				deleted, rev, err := vd.DeleteIfWithRev(ctx, k, c)
				if opErr = err; opErr == nil {
					out.U8(errOK)
					out.Bool(deleted)
					out.U64(rev)
				}
			} else if opErr = s.store.DeleteIf(ctx, k, c); opErr == nil {
				out.U8(errOK)
				out.Bool(true)
				out.U64(0)
			}
		}
	case opAcquireLease:
		if ns, own, ttl := rd.Str(), rd.Str(), time.Duration(int64(rd.U64())); rd.Err == nil {
			if rd.Pos < len(rd.B) {
				if ep := rd.Str(); rd.Err == nil && ep != "" {
					if len(ep) > maxLeaseOwnerEndpointLen {
						opErr = fmt.Errorf("%w: owner endpoint exceeds %d bytes", coord.ErrForbidden, maxLeaseOwnerEndpointLen)
					} else {
						ctx = coord.WithLeaseOwnerEndpoint(ctx, ep)
					}
				}
			}
			if rd.Err == nil && opErr == nil {
				if authRoleFromContext(ctx) < roleReadWrite {
					opErr = fmt.Errorf("%w: lease acquisition requires read-write token", coord.ErrForbidden)
				} else if l, err := s.store.AcquireLease(ctx, ns, own, ttl); err == nil {
					out.U8(errOK)
					out.Lease(l)
				} else {
					opErr = err
				}
			}
		}
	case opRenewLease:
		if ns, own, tok, ep, ttl := rd.Str(), rd.Str(), rd.Str(), int64(rd.U64()), time.Duration(int64(rd.U64())); rd.Err == nil {
			if rd.Pos < len(rd.B) {
				if ownerEP := rd.Str(); rd.Err == nil && ownerEP != "" {
					if len(ownerEP) > maxLeaseOwnerEndpointLen {
						opErr = fmt.Errorf("%w: owner endpoint exceeds %d bytes", coord.ErrForbidden, maxLeaseOwnerEndpointLen)
					} else {
						ctx = coord.WithLeaseOwnerEndpoint(ctx, ownerEP)
					}
				}
			}
			if rd.Err == nil && opErr == nil {
				if authRoleFromContext(ctx) < roleReadWrite {
					opErr = fmt.Errorf("%w: lease renewal requires read-write token", coord.ErrForbidden)
				} else if l, err := s.store.RenewLease(ctx, ns, own, tok, ep, ttl); err == nil {
					out.U8(errOK)
					out.Lease(l)
				} else {
					opErr = err
				}
			}
		}
	case opReleaseLease:
		if ns, own, tok, ep := rd.Str(), rd.Str(), rd.Str(), int64(rd.U64()); rd.Err == nil {
			if authRoleFromContext(ctx) < roleReadWrite {
				opErr = fmt.Errorf("%w: lease release requires read-write token", coord.ErrForbidden)
			} else if opErr = s.store.ReleaseLease(ctx, ns, own, tok, ep); opErr == nil {
				out.U8(errOK)
			}
		}
	case opGetLease:
		if ns := rd.Str(); rd.Err == nil {
			if l, err := s.store.GetLease(ctx, ns); err == nil {
				out.U8(errOK)
				out.Lease(l)
			} else {
				opErr = err
			}
		}
	case opListLeases:
		if p := rd.Str(); rd.Err == nil {
			var leases []coord.Lease
			if insp, ok := s.store.(coord.Inspector); ok {
				leases, opErr = insp.ListLeases(ctx, p)
			}
			if opErr == nil {
				out.U8(errOK)
				out.U32(uint32(len(leases)))
				for _, l := range leases {
					out.Lease(l)
				}
			}
		}
	case opEnsureMinEpoch:
		if ns, ep := rd.Str(), int64(rd.U64()); rd.Err == nil {
			if authRoleFromContext(ctx) < roleReadWrite {
				opErr = fmt.Errorf("%w: epoch watermark update requires read-write token", coord.ErrForbidden)
			} else {
				if setter, ok := s.store.(coord.EpochWatermarkSetter); ok {
					opErr = setter.EnsureMinEpoch(ctx, ns, ep)
				}
				if opErr == nil {
					out.U8(errOK)
				}
			}
		}
	case opStats:
		var st coord.Stats
		if insp, ok := s.store.(coord.Inspector); ok {
			st, opErr = insp.Stats(ctx)
		}
		if opErr == nil {
			if st.ClusterID == "" {
				st.ClusterID = s.clusterID
			}
			out.U8(errOK)
			out.U64(st.Revision)
			out.U32(uint32(st.KeyCount))
			out.U32(uint32(st.ActiveLeases))
			out.U32(uint32(st.TrackedEpochs))
			out.U32(uint32(st.ActiveWatchers))
			out.U64(st.CASTotal)
			out.U64(st.CASConflicts)
			out.U64(st.FsyncTotal)
			out.Str(st.StorageMode)
			out.Str(st.ClusterID)
		}
	default:
		http.Error(w, "unknown op", http.StatusBadRequest)
		return
	}
	if rd.Err != nil {
		http.Error(w, rd.Err.Error(), http.StatusBadRequest)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	if s.raftMode {
		w.Header().Set("X-Coord-Mode", "raft")
	} else {
		w.Header().Set("X-Coord-Mode", "standalone")
	}
	if opErr != nil {
		out.B = out.B[:0]
		code := errorCodeOf(opErr)
		out.U8(code)
		if code == errNotLeader {
			leaderEP, _ := coord.LeaderEndpointFromError(opErr)
			if leaderEP != "" {
				w.Header().Set("X-Coord-Leader", leaderEP)
			}
			out.Str(leaderEP)
		} else {
			out.Str(opErr.Error())
		}
		w.WriteHeader(httpStatusOf(opErr))
	}
	_, _ = w.Write(out.B)
}

func (s *Server) handleReadyz(w http.ResponseWriter, r *http.Request) {
	if rc, ok := s.store.(coord.ReadyChecker); ok {
		if err := rc.Ready(r.Context()); err != nil {
			if leaderEP, hasHint := coord.LeaderEndpointFromError(err); hasHint {
				w.Header().Set("X-Coord-Leader", leaderEP)
			}
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
	}
	if insp, ok := s.store.(coord.Inspector); ok {
		st, err := insp.Stats(r.Context())
		if err != nil {
			http.Error(w, err.Error(), httpStatusOf(err))
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"status": "ready", "revision": st.Revision})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	var st coord.Stats
	if insp, ok := s.store.(coord.Inspector); ok {
		var err error
		if st, err = insp.Stats(r.Context()); err != nil {
			http.Error(w, err.Error(), httpStatusOf(err))
			return
		}
	}
	var casSec, fsyncSec float64
	if lp, ok := s.store.(interface {
		LatencyMetrics() (uint64, float64, uint64, float64)
	}); ok {
		_, casSec, _, fsyncSec = lp.LatencyMetrics()
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	_, _ = fmt.Fprintf(w, "coord_revision %d\ncoord_keys_total %d\ncoord_active_leases %d\ncoord_active_watchers %d\ncoord_cas_total %d\ncoord_cas_conflicts_total %d\ncoord_cas_latency_seconds_sum %.9f\ncoord_wal_fsync_total %d\ncoord_wal_fsync_seconds_sum %.9f\n",
		st.Revision, st.KeyCount, st.ActiveLeases, st.ActiveWatchers, st.CASTotal, st.CASConflicts, casSec, st.FsyncTotal, fsyncSec)
}

func (s *Server) handleSnapshot(w http.ResponseWriter, r *http.Request) {
	data, rev, err := s.store.Snapshot(r.Context())
	if err != nil {
		if ep, ok := coord.LeaderEndpointFromError(err); ok {
			w.Header().Set("X-Coord-Leader", ep)
		}
		http.Error(w, err.Error(), httpStatusOf(err))
		return
	}
	w.Header().Set("Content-Type", "application/gzip")
	w.Header().Set("X-Coord-Revision", strconv.FormatUint(rev, 10))
	_, _ = w.Write(data)
}

func (s *Server) handleWatch(w http.ResponseWriter, r *http.Request) {
	since, _ := strconv.ParseUint(r.URL.Query().Get("since"), 10, 64)
	allowFollower := strings.EqualFold(strings.TrimSpace(r.URL.Query().Get("allow_follower")), "true") ||
		strings.TrimSpace(r.URL.Query().Get("allow_follower")) == "1"
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	if allowFollower {
		ctx = coord.WithAllowFollowerWatch(ctx)
	}
	// Capture a conservative lower-bound revision BEFORE subscribing when since==0
	// so reconnecting clients can anchor their watch cursor without missing events.
	var anchorRev uint64
	if since == 0 {
		if insp, ok := s.store.(coord.Inspector); ok {
			if st, err := insp.Stats(ctx); err == nil {
				anchorRev = st.Revision
			}
		}
	}
	ch, err := s.store.Watch(ctx, r.URL.Query().Get("prefix"), since)
	if err != nil {
		if ep, ok := coord.LeaderEndpointFromError(err); ok {
			w.Header().Set("X-Coord-Leader", ep)
		}
		http.Error(w, err.Error(), httpStatusOf(err))
		return
	}
	flusher, _ := w.(http.Flusher)
	rc := http.NewResponseController(w)
	defer func() { _ = rc.SetWriteDeadline(time.Time{}) }()
	w.Header().Set("Content-Type", "application/x-ndjson")
	enc := json.NewEncoder(w)
	send := func(f watchFrame) bool {
		_ = rc.SetWriteDeadline(time.Now().Add(s.watchHeartbeatPeriod))
		if enc.Encode(f) != nil {
			return false
		}
		if flusher != nil {
			flusher.Flush()
		}
		return true
	}
	if !send(watchFrame{Heartbeat: true, Revision: anchorRev}) {
		return
	}
	ticker := time.NewTicker(s.watchHeartbeatPeriod)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-s.closeCh:
			return
		case ev, ok := <-ch:
			if !ok || !send(watchFrame{Event: &ev}) {
				return
			}
		case <-ticker.C:
			if lc, ok := s.store.(interface{ Node() *coordraft.Node }); ok {
				if allowFollower {
					if !lc.Node().HasFreshLeader() {
						return
					}
				} else if !lc.Node().IsLeader() {
					return
				}
			}
			if !send(watchFrame{Heartbeat: true}) {
				return
			}
		}
	}
}

func (s *Server) handleInspect(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	tenant, prefix := strings.TrimSpace(q.Get("tenant")), strings.TrimSpace(q.Get("prefix"))
	limit := 200
	if n, err := strconv.Atoi(q.Get("limit")); err == nil && n > 0 && n <= 2000 {
		limit = n
	}
	writeErr := func(err error) {
		if ep, ok := coord.LeaderEndpointFromError(err); ok {
			w.Header().Set("X-Coord-Leader", ep)
		}
		http.Error(w, err.Error(), httpStatusOf(err))
	}
	resp := InspectResponse{GeneratedAt: time.Now().UTC()}
	if insp, ok := s.store.(coord.Inspector); ok {
		var err error
		if resp.Stats, err = insp.Stats(r.Context()); err != nil {
			writeErr(err)
			return
		}
		leases, err := insp.ListLeases(r.Context(), "")
		if err != nil {
			writeErr(err)
			return
		}
		for _, l := range leases {
			if tenant == "" || strings.HasSuffix(l.Namespace, "tenant:"+tenant) {
				resp.Leases = append(resp.Leases, l)
			}
		}
	}
	needle := "/tenants/" + tenant + "/"
	after := ""
	pageSize := limit
	if prefix == "" && tenant != "" {
		pageSize = 512
	}
	for len(resp.Entries) < limit {
		items, next, err := s.store.ListPrefix(r.Context(), prefix, after, pageSize)
		if err != nil {
			writeErr(err)
			return
		}
		for _, item := range items {
			if tenant != "" && prefix == "" && !strings.Contains(item.Key, needle) {
				continue
			}
			resp.Entries = append(resp.Entries, InspectEntry{Key: item.Key, Revision: item.Revision, SizeBytes: len(item.Value), UpdatedAt: item.UpdatedAt, ExpiresAt: item.ExpiresAt})
			if len(resp.Entries) >= limit {
				break
			}
		}
		if next == "" || len(items) == 0 {
			break
		}
		after = next
	}
	writeJSON(w, http.StatusOK, resp)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
