package raft

import (
	"bytes"
	"context"
	"crypto/subtle"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"
)

const (
	PathPreVote         = "/coord/raft/v1/pre-vote"
	PathVote            = "/coord/raft/v1/vote"
	PathAppendEntries   = "/coord/raft/v1/append"
	PathInstallSnapshot = "/coord/raft/v1/snapshot"
	maxRaftBodyBytes    = 64 << 20
)

type Transport interface {
	PreVote(ctx context.Context, peer Peer, req VoteRequest) (VoteResponse, error)
	RequestVote(ctx context.Context, peer Peer, req VoteRequest) (VoteResponse, error)
	AppendEntries(ctx context.Context, peer Peer, req AppendEntriesRequest) (AppendEntriesResponse, error)
	InstallSnapshot(ctx context.Context, peer Peer, req InstallSnapshotRequest) (InstallSnapshotResponse, error)
}

type RPCHandler interface {
	HandlePreVote(req VoteRequest) VoteResponse
	HandleRequestVote(req VoteRequest) VoteResponse
	HandleAppendEntries(req AppendEntriesRequest) AppendEntriesResponse
	HandleInstallSnapshot(req InstallSnapshotRequest) InstallSnapshotResponse
}

type HTTPTransport struct {
	authHeader     string
	defaultTimeout time.Duration
	client         *http.Client
}

var rpcBufPool = sync.Pool{New: func() any { return bytes.NewBuffer(make([]byte, 0, 4096)) }}

func NewHTTPTransport(authToken string, tlsCfg *tls.Config, timeout time.Duration) *HTTPTransport {
	if timeout <= 0 {
		timeout = 3 * time.Second
	}
	tr := &http.Transport{
		DialContext:         (&net.Dialer{Timeout: 2 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		TLSHandshakeTimeout: 10 * time.Second,
		MaxIdleConns:        64, MaxIdleConnsPerHost: 16, IdleConnTimeout: 90 * time.Second,
	}
	if tlsCfg != nil {
		tr.TLSClientConfig, tr.ForceAttemptHTTP2 = tlsCfg.Clone(), true
	} else {
		var p http.Protocols
		p.SetHTTP1(true)
		p.SetUnencryptedHTTP2(true)
		tr.Protocols = &p
	}
	hdr := ""
	if tok := strings.TrimSpace(authToken); tok != "" {
		hdr = "Bearer " + tok
	}
	// Do NOT set http.Client.Timeout so per-RPC ctx deadlines (e.g. 30s InstallSnapshot)
	// are honored without premature cancellation; apply defaultTimeout only when ctx has none.
	return &HTTPTransport{authHeader: hdr, defaultTimeout: timeout, client: &http.Client{Transport: tr}}
}

func (t *HTTPTransport) Close() {
	if t != nil && t.client != nil {
		t.client.CloseIdleConnections()
	}
}

func callRPC[Req, Resp any](ctx context.Context, t *HTTPTransport, peer Peer, path string, req Req, enc func(Req) []byte, dec func([]byte) (Resp, error)) (Resp, error) {
	var zero Resp
	if _, ok := ctx.Deadline(); !ok && t.defaultTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, t.defaultTimeout)
		defer cancel()
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(peer.Endpoint, "/")+path, bytes.NewReader(enc(req)))
	if err != nil {
		return zero, err
	}
	httpReq.Header.Set("Content-Type", "application/octet-stream")
	if t.authHeader != "" {
		httpReq.Header.Set("Authorization", t.authHeader)
	}
	resp, err := t.client.Do(httpReq)
	if err != nil {
		return zero, err
	}
	buf := rpcBufPool.Get().(*bytes.Buffer)
	buf.Reset()
	_, readErr := buf.ReadFrom(io.LimitReader(resp.Body, maxRaftBodyBytes+1))
	_ = resp.Body.Close()
	if readErr != nil || buf.Len() > maxRaftBodyBytes || resp.StatusCode != http.StatusOK {
		msg := strings.TrimSpace(buf.String())
		tooLarge := buf.Len() > maxRaftBodyBytes
		if buf.Cap() <= 1<<20 {
			rpcBufPool.Put(buf)
		}
		if readErr != nil {
			return zero, readErr
		}
		if tooLarge {
			return zero, fmt.Errorf("coord raft rpc %s response exceeded %d bytes", path, maxRaftBodyBytes)
		}
		return zero, fmt.Errorf("coord raft rpc %s HTTP %d: %s", path, resp.StatusCode, msg)
	}
	out, err := dec(buf.Bytes())
	if buf.Cap() <= 1<<20 {
		rpcBufPool.Put(buf)
	}
	return out, err
}

func (t *HTTPTransport) PreVote(ctx context.Context, p Peer, r VoteRequest) (VoteResponse, error) {
	r.PreVote = true
	return callRPC(ctx, t, p, PathPreVote, r, encodeVoteReq, decodeVoteResp)
}
func (t *HTTPTransport) RequestVote(ctx context.Context, p Peer, r VoteRequest) (VoteResponse, error) {
	r.PreVote = false
	return callRPC(ctx, t, p, PathVote, r, encodeVoteReq, decodeVoteResp)
}
func (t *HTTPTransport) AppendEntries(ctx context.Context, p Peer, r AppendEntriesRequest) (AppendEntriesResponse, error) {
	return callRPC(ctx, t, p, PathAppendEntries, r, encodeAppendReq, decodeAppendResp)
}
func (t *HTTPTransport) InstallSnapshot(ctx context.Context, p Peer, r InstallSnapshotRequest) (InstallSnapshotResponse, error) {
	return callRPC(ctx, t, p, PathInstallSnapshot, r, encodeSnapReq, decodeSnapResp)
}

func handleRPC[Req, Resp any](mux *http.ServeMux, path string, tok []byte, dec func([]byte) (Req, error), enc func(Resp) []byte, fn func(Req) Resp) {
	mux.HandleFunc(path, func(w http.ResponseWriter, r *http.Request) {
		if len(tok) > 0 {
			a := strings.TrimSpace(r.Header.Get("Authorization"))
			got := ""
			if len(a) > 7 && strings.EqualFold(a[:7], "Bearer ") {
				got = strings.TrimSpace(a[7:])
			}
			if len(got) != len(tok) || subtle.ConstantTimeCompare([]byte(got), tok) != 1 {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
		}
		if r.Method != http.MethodPost {
			http.Error(w, "POST required", http.StatusMethodNotAllowed)
			return
		}
		rc := http.NewResponseController(w)
		_ = rc.SetReadDeadline(time.Now().Add(30 * time.Second))
		defer func() { _ = rc.SetReadDeadline(time.Time{}) }()
		r.Body = http.MaxBytesReader(w, r.Body, maxRaftBodyBytes)
		buf := rpcBufPool.Get().(*bytes.Buffer)
		buf.Reset()
		_, err := buf.ReadFrom(r.Body)
		_ = r.Body.Close()
		var req Req
		if err == nil {
			req, err = dec(buf.Bytes())
		}
		if buf.Cap() <= 1<<20 {
			rpcBufPool.Put(buf)
		}
		if err != nil {
			var maxErr *http.MaxBytesError
			if errors.As(err, &maxErr) {
				http.Error(w, "request body too large", http.StatusRequestEntityTooLarge)
				return
			}
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		_, _ = w.Write(enc(fn(req)))
	})
}

func RegisterHandlers(mux *http.ServeMux, h RPCHandler, authToken string) {
	tok := []byte(strings.TrimSpace(authToken))
	handleRPC(mux, PathPreVote, tok, decodeVoteReq, encodeVoteResp, func(r VoteRequest) VoteResponse { r.PreVote = true; return h.HandlePreVote(r) })
	handleRPC(mux, PathVote, tok, decodeVoteReq, encodeVoteResp, func(r VoteRequest) VoteResponse { r.PreVote = false; return h.HandleRequestVote(r) })
	handleRPC(mux, PathAppendEntries, tok, decodeAppendReq, encodeAppendResp, h.HandleAppendEntries)
	handleRPC(mux, PathInstallSnapshot, tok, decodeSnapReq, encodeSnapResp, h.HandleInstallSnapshot)
}
