package rpc

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/coord"
)

type ClientConfig struct {
	Endpoints     []string
	AuthToken     string
	TLSCAFile     string
	TLSCertFile   string
	TLSKeyFile    string
	TLSServerName string
	TLSConfig     *tls.Config
	HTTPClient    *http.Client
	Timeout       time.Duration
}

const (
	maxSnapshotHTTPBytes = 128 << 20
	watchReadTimeout     = 3 * watchHeartbeatPeriod
	maxWatchFrameBytes   = maxRPCBodyBytes*4/3 + (1 << 20)
)

type Client struct {
	endpoints      []string
	endpointSet    map[string]struct{}
	requireHTTPS   bool
	authToken      string
	httpClient     *http.Client
	watchHTTP      *http.Client
	endpointRR     atomic.Uint64
	leaderMu       sync.RWMutex
	leaderEndpoint string
	closed         atomic.Bool
	closeCtx       context.Context
	closeCancel    context.CancelFunc
}

func NewClient(cfg ClientConfig) (*Client, error) {
	tlsCfg, err := BuildClientTLSConfig(cfg.TLSCAFile, cfg.TLSCertFile, cfg.TLSKeyFile, cfg.TLSServerName, cfg.TLSConfig)
	if err != nil {
		return nil, err
	}
	requireHTTPS := tlsCfg != nil
	var clean []string
	epSet := make(map[string]struct{}, len(cfg.Endpoints))
	for _, raw := range cfg.Endpoints {
		ep := strings.TrimRight(strings.TrimSpace(raw), "/")
		if ep == "" {
			continue
		}
		u, err := url.Parse(ep)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
			return nil, fmt.Errorf("coord rpc: invalid endpoint %q", raw)
		}
		if requireHTTPS && u.Scheme != "https" {
			return nil, fmt.Errorf("coord rpc: endpoint %q must use https:// when TLS is configured", raw)
		}
		if _, dup := epSet[ep]; !dup {
			epSet[ep] = struct{}{}
			clean = append(clean, ep)
		}
	}
	if len(clean) == 0 {
		return nil, fmt.Errorf("coord rpc: at least one endpoint is required")
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = 15 * time.Second
	}
	httpClient := cfg.HTTPClient
	var watchClient *http.Client
	if httpClient == nil {
		tr := &http.Transport{
			Proxy:                 http.ProxyFromEnvironment,
			DialContext:           (&net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
			TLSHandshakeTimeout:   10 * time.Second,
			ResponseHeaderTimeout: 15 * time.Second,
			MaxIdleConns:          256,
			MaxIdleConnsPerHost:   128,
			IdleConnTimeout:       90 * time.Second,
		}
		if tlsCfg != nil {
			tr.TLSClientConfig = tlsCfg
			tr.ForceAttemptHTTP2 = true
		} else {
			var p http.Protocols
			p.SetHTTP1(true)
			p.SetUnencryptedHTTP2(true)
			tr.Protocols = &p
		}
		httpClient, watchClient = &http.Client{Transport: tr, Timeout: timeout}, &http.Client{Transport: tr}
	} else {
		cloned := *httpClient
		cloned.Timeout = 0
		watchClient = &cloned
	}
	closeCtx, closeCancel := context.WithCancel(context.Background())
	return &Client{
		endpoints: clean, endpointSet: epSet, requireHTTPS: requireHTTPS,
		authToken: strings.TrimSpace(cfg.AuthToken), httpClient: httpClient, watchHTTP: watchClient,
		closeCtx: closeCtx, closeCancel: closeCancel,
	}, nil
}

func (c *Client) cachedLeader() string {
	c.leaderMu.RLock()
	ep := c.leaderEndpoint
	c.leaderMu.RUnlock()
	return ep
}

// validateHint normalizes a server-provided redirect hint and ensures it belongs
// to the configured endpoint allowlist (preventing SSRF, TLS downgrade, and
// malformed-URL client bricking).
func (c *Client) validateHint(raw string) (string, bool) {
	ep := strings.TrimRight(strings.TrimSpace(raw), "/")
	if ep == "" {
		return "", false
	}
	if _, ok := c.endpointSet[ep]; !ok {
		return "", false
	}
	if c.requireHTTPS && !strings.HasPrefix(ep, "https://") {
		return "", false
	}
	return ep, true
}

func (c *Client) pickRoundRobin(start, offset int, skip string) string {
	n := len(c.endpoints)
	for i := range n {
		cand := c.endpoints[(start+offset+i)%n]
		if cand != skip || n == 1 {
			return cand
		}
	}
	return c.endpoints[0]
}

func (c *Client) rememberLeader(ep string) {
	if valid, ok := c.validateHint(ep); ok {
		c.leaderMu.Lock()
		c.leaderEndpoint = valid
		c.leaderMu.Unlock()
	}
}

func (c *Client) clearLeader(failedEP string) {
	c.leaderMu.Lock()
	if c.leaderEndpoint == failedEP {
		c.leaderEndpoint = ""
	}
	c.leaderMu.Unlock()
}

func isPreConnectDialErr(err error) bool {
	if errors.Is(err, syscall.ECONNREFUSED) {
		return true
	}
	var opErr *net.OpError
	return errors.As(err, &opErr) && opErr.Op == "dial"
}

func sleepWithContext(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		t.Stop()
		return ctx.Err()
	}
}

func (c *Client) newReq(ctx context.Context, method, urlStr string, body io.Reader) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, method, urlStr, body)
	if err != nil {
		return nil, err
	}
	if c.authToken != "" {
		req.Header.Set("Authorization", "Bearer "+c.authToken)
	}
	return req, nil
}

func (c *Client) doBin(ctx context.Context, op rpcOp, idempotent bool, enc func(*coord.BinWriter)) (coord.BinReader, error) {
	if c.closed.Load() {
		return coord.BinReader{}, coord.ErrUnavailable
	}
	w := coord.BinWriter{B: make([]byte, 0, 128)}
	w.U8(uint8(op))
	if enc != nil {
		enc(&w)
	}
	maxRedirects := max(12, len(c.endpoints)*4)
	maxTransportAttempts := 1
	if idempotent {
		maxTransportAttempts = max(2, len(c.endpoints)+1)
	}
	rrStart := int(c.endpointRR.Add(1) - 1)
	rrOffset := 0
	lastFailedEP := ""
	targetOverride := ""
	transportAttempts := 0
	notLeaderRetries := 0
	var lastErr error
	for step := 0; ; step++ {
		if err := ctx.Err(); err != nil {
			return coord.BinReader{}, err
		}
		ep := targetOverride
		targetOverride = ""
		if ep == "" && step == 0 {
			ep = c.cachedLeader()
		}
		if ep == "" {
			ep = c.pickRoundRobin(rrStart, rrOffset, lastFailedEP)
			rrOffset++
		}
		req, err := c.newReq(ctx, http.MethodPost, ep+"/coord/v1/bin", bytes.NewReader(w.B))
		if err != nil {
			c.clearLeader(ep)
			return coord.BinReader{}, err
		}
		req.Header.Set("Content-Type", "application/octet-stream")
		resp, err := c.httpClient.Do(req)
		if err != nil {
			if ctx.Err() != nil {
				return coord.BinReader{}, ctx.Err()
			}
			c.clearLeader(ep)
			lastFailedEP = ep
			transportAttempts++
			lastErr = fmt.Errorf("%w: %v", coord.ErrUnavailable, err)
			// Pre-connect dial failures guarantee the request was never delivered to any peer,
			// so failover across all endpoints is safe even for non-idempotent writes.
			if transportAttempts < maxTransportAttempts || (isPreConnectDialErr(err) && transportAttempts < len(c.endpoints)+1) {
				continue
			}
			return coord.BinReader{}, lastErr
		}
		body, readErr := io.ReadAll(io.LimitReader(resp.Body, maxRPCBodyBytes+1))
		_ = resp.Body.Close()
		if readErr != nil || len(body) > maxRPCBodyBytes {
			c.clearLeader(ep)
			lastFailedEP = ep
			transportAttempts++
			if readErr != nil {
				lastErr = fmt.Errorf("%w: %v", coord.ErrUnavailable, readErr)
			} else {
				lastErr = fmt.Errorf("%w: response exceeded %d bytes", coord.ErrUnavailable, maxRPCBodyBytes)
			}
			if transportAttempts < maxTransportAttempts {
				continue
			}
			return coord.BinReader{}, lastErr
		}
		if resp.StatusCode == http.StatusUnauthorized {
			return coord.BinReader{}, fmt.Errorf("coord rpc error: HTTP 401 unauthorized")
		}
		isBinary := strings.HasPrefix(resp.Header.Get("Content-Type"), "application/octet-stream")
		if len(body) == 0 || !isBinary {
			if resp.StatusCode == http.StatusForbidden {
				return coord.BinReader{}, fmt.Errorf("%w: HTTP 403 forbidden", coord.ErrForbidden)
			}
			c.clearLeader(ep)
			lastFailedEP = ep
			transportAttempts++
			lastErr = fmt.Errorf("%w: HTTP %d non-binary response", coord.ErrUnavailable, resp.StatusCode)
			if idempotent && resp.StatusCode >= 500 && transportAttempts < maxTransportAttempts {
				continue
			}
			return coord.BinReader{}, lastErr
		}
		rd := coord.BinReader{B: body}
		if code := rd.U8(); code == errOK {
			// Never overwrite the cached leader endpoint on non-leader-enforced inspection
			// RPCs (opStats succeeds on Raft followers and would poison leader stickiness).
			if op != opStats {
				c.rememberLeader(ep)
			}
			return rd, nil
		} else {
			err = errorFromCode(code, rd.Str())
			if errors.Is(err, coord.ErrNotLeader) {
				// Explicit ErrNotLeader guarantees the server did NOT propose or execute the command:
				// safe to redirect even for non-idempotent CAS/Lease operations.
				c.clearLeader(ep)
				lastFailedEP = ep
				lastErr = err
				notLeaderRetries++
				if notLeaderRetries > maxRedirects {
					return coord.BinReader{}, lastErr
				}
				if rawHint, ok := coord.LeaderEndpointFromError(err); ok {
					if hint, valid := c.validateHint(rawHint); valid && hint != ep {
						c.rememberLeader(hint)
						targetOverride = hint
						continue
					}
				}
				if err := sleepWithContext(ctx, 50*time.Millisecond); err != nil {
					return coord.BinReader{}, err
				}
				continue
			}
			if idempotent && errors.Is(err, coord.ErrUnavailable) {
				c.clearLeader(ep)
				lastFailedEP = ep
				transportAttempts++
				lastErr = err
				if transportAttempts < maxTransportAttempts {
					continue
				}
			}
			return coord.BinReader{}, err
		}
	}
}

func (c *Client) Get(ctx context.Context, key string) (coord.Entry, error) {
	rd, err := c.doBin(ctx, opGet, true, func(w *coord.BinWriter) { w.Str(key) })
	if err != nil {
		return coord.Entry{}, err
	}
	return rd.Entry(), rd.Err
}

func (c *Client) ListPrefix(ctx context.Context, prefix, after string, limit int) ([]coord.Entry, string, error) {
	rd, err := c.doBin(ctx, opList, true, func(w *coord.BinWriter) { w.Str(prefix); w.Str(after); w.U32(uint32(max(0, limit))) })
	if err != nil {
		return nil, "", err
	}
	next, n := rd.Str(), uint64(rd.U32())
	if rd.Err != nil {
		return nil, "", rd.Err
	}
	if n > uint64(len(rd.B)-rd.Pos)/40 {
		return nil, "", io.ErrUnexpectedEOF
	}
	items := make([]coord.Entry, 0, min(int(n), 4096))
	for range n {
		items = append(items, rd.Entry())
		if rd.Err != nil {
			return nil, "", rd.Err
		}
	}
	return items, next, rd.Err
}

func (c *Client) CompareAndSwap(ctx context.Context, key string, value []byte, ttl time.Duration, cond coord.CASCondition) (coord.Entry, error) {
	rd, err := c.doBin(ctx, opCAS, false, func(w *coord.BinWriter) { w.Str(key); w.Bytes(value); w.U64(uint64(ttl)); w.Cond(cond) })
	if err != nil {
		return coord.Entry{}, err
	}
	return rd.Entry(), rd.Err
}

func (c *Client) DeleteIf(ctx context.Context, key string, cond coord.CASCondition) error {
	_, _, err := c.DeleteIfWithRev(ctx, key, cond)
	return err
}

func (c *Client) DeleteIfWithRev(ctx context.Context, key string, cond coord.CASCondition) (bool, uint64, error) {
	rd, err := c.doBin(ctx, opDelete, false, func(w *coord.BinWriter) { w.Str(key); w.Cond(cond) })
	if err != nil {
		return false, 0, err
	}
	if rd.Pos == len(rd.B) {
		return true, 0, nil
	}
	deleted := rd.Bool()
	rev := rd.U64()
	return deleted, rev, rd.Err
}

func (c *Client) AcquireLease(ctx context.Context, ns, owner string, ttl time.Duration) (coord.Lease, error) {
	ownerEP := coord.LeaseOwnerEndpointFromContext(ctx)
	rd, err := c.doBin(ctx, opAcquireLease, false, func(w *coord.BinWriter) {
		w.Str(ns)
		w.Str(owner)
		w.U64(uint64(ttl))
		if ownerEP != "" {
			w.Str(ownerEP)
		}
	})
	if err != nil {
		return coord.Lease{}, err
	}
	return rd.Lease(), rd.Err
}

func (c *Client) RenewLease(ctx context.Context, ns, owner, tok string, epoch int64, ttl time.Duration) (coord.Lease, error) {
	ownerEP := coord.LeaseOwnerEndpointFromContext(ctx)
	rd, err := c.doBin(ctx, opRenewLease, false, func(w *coord.BinWriter) {
		w.Str(ns)
		w.Str(owner)
		w.Str(tok)
		w.U64(uint64(epoch))
		w.U64(uint64(ttl))
		if ownerEP != "" {
			w.Str(ownerEP)
		}
	})
	if err != nil {
		return coord.Lease{}, err
	}
	return rd.Lease(), rd.Err
}

func (c *Client) ReleaseLease(ctx context.Context, ns, owner, tok string, epoch int64) error {
	_, err := c.doBin(ctx, opReleaseLease, false, func(w *coord.BinWriter) { w.Str(ns); w.Str(owner); w.Str(tok); w.U64(uint64(epoch)) })
	return err
}

func (c *Client) GetLease(ctx context.Context, ns string) (coord.Lease, error) {
	rd, err := c.doBin(ctx, opGetLease, true, func(w *coord.BinWriter) { w.Str(ns) })
	if err != nil {
		return coord.Lease{}, err
	}
	return rd.Lease(), rd.Err
}

func (c *Client) ListLeases(ctx context.Context, prefix string) ([]coord.Lease, error) {
	rd, err := c.doBin(ctx, opListLeases, true, func(w *coord.BinWriter) { w.Str(prefix) })
	if err != nil {
		return nil, err
	}
	n := uint64(rd.U32())
	if rd.Err != nil {
		return nil, rd.Err
	}
	if n > uint64(len(rd.B)-rd.Pos)/36 {
		return nil, io.ErrUnexpectedEOF
	}
	out := make([]coord.Lease, 0, min(int(n), 4096))
	for range n {
		out = append(out, rd.Lease())
		if rd.Err != nil {
			return nil, rd.Err
		}
	}
	return out, rd.Err
}

func (c *Client) EnsureMinEpoch(ctx context.Context, ns string, minEpoch int64) error {
	_, err := c.doBin(ctx, opEnsureMinEpoch, true, func(w *coord.BinWriter) { w.Str(ns); w.U64(uint64(minEpoch)) })
	return err
}

func (c *Client) Stats(ctx context.Context) (coord.Stats, error) {
	rd, err := c.doBin(ctx, opStats, true, nil)
	if err != nil {
		return coord.Stats{}, err
	}
	st := coord.Stats{
		Revision: rd.U64(), KeyCount: int(rd.U32()), ActiveLeases: int(rd.U32()),
		TrackedEpochs: int(rd.U32()), ActiveWatchers: int(rd.U32()),
		CASTotal: rd.U64(), CASConflicts: rd.U64(), FsyncTotal: rd.U64(), StorageMode: rd.Str(),
	}
	if rd.Pos < len(rd.B) && rd.Err == nil {
		st.ClusterID = rd.Str()
	}
	return st, rd.Err
}

func (c *Client) getHTTP(ctx context.Context, pathAndQuery string, rememberLeader bool) ([]byte, http.Header, error) {
	if c.closed.Load() {
		return nil, nil, coord.ErrUnavailable
	}
	maxAttempts := max(6, len(c.endpoints)*3)
	rrStart := int(c.endpointRR.Add(1) - 1)
	rrOffset := 0
	lastFailedEP := ""
	targetOverride := ""
	var lastErr error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		ep := targetOverride
		targetOverride = ""
		if ep == "" && attempt == 0 {
			ep = c.cachedLeader()
		}
		if ep == "" {
			ep = c.pickRoundRobin(rrStart, rrOffset, lastFailedEP)
			rrOffset++
		}
		req, err := c.newReq(ctx, http.MethodGet, ep+pathAndQuery, nil)
		if err != nil {
			c.clearLeader(ep)
			return nil, nil, err
		}
		resp, err := c.httpClient.Do(req)
		if err != nil {
			if ctx.Err() != nil {
				return nil, nil, ctx.Err()
			}
			c.clearLeader(ep)
			lastFailedEP = ep
			lastErr = fmt.Errorf("%w: %v", coord.ErrUnavailable, err)
			continue
		}
		data, readErr := io.ReadAll(io.LimitReader(resp.Body, maxSnapshotHTTPBytes+1))
		_ = resp.Body.Close()
		if readErr != nil || len(data) > maxSnapshotHTTPBytes {
			c.clearLeader(ep)
			lastFailedEP = ep
			if readErr != nil {
				lastErr = fmt.Errorf("%w: %v", coord.ErrUnavailable, readErr)
			} else {
				lastErr = fmt.Errorf("%w: HTTP response exceeded %d bytes", coord.ErrUnavailable, maxSnapshotHTTPBytes)
			}
			continue
		}
		if resp.StatusCode == http.StatusOK {
			if rememberLeader {
				c.rememberLeader(ep)
			}
			return data, resp.Header, nil
		}
		if resp.StatusCode == http.StatusForbidden {
			return nil, nil, fmt.Errorf("%w: HTTP 403 on %s", coord.ErrForbidden, pathAndQuery)
		}
		if resp.StatusCode == http.StatusServiceUnavailable || resp.StatusCode == http.StatusBadGateway || resp.StatusCode == http.StatusGatewayTimeout {
			c.clearLeader(ep)
			lastFailedEP = ep
			lastErr = fmt.Errorf("%w: HTTP %d on %s", coord.ErrUnavailable, resp.StatusCode, pathAndQuery)
			if hint, valid := c.validateHint(resp.Header.Get("X-Coord-Leader")); valid && hint != ep {
				c.rememberLeader(hint)
				targetOverride = hint
				continue
			}
			if err := sleepWithContext(ctx, 50*time.Millisecond); err != nil {
				return nil, nil, err
			}
			continue
		}
		return nil, nil, fmt.Errorf("coord HTTP %d on %s", resp.StatusCode, pathAndQuery)
	}
	return nil, nil, lastErr
}

func (c *Client) Inspect(ctx context.Context, tenant, prefix string, limit int) (InspectResponse, error) {
	q := url.Values{}
	if tenant != "" {
		q.Set("tenant", tenant)
	}
	if prefix != "" {
		q.Set("prefix", prefix)
	}
	if limit > 0 {
		q.Set("limit", strconv.Itoa(limit))
	}
	p := "/coord/v1/inspect"
	if enc := q.Encode(); enc != "" {
		p += "?" + enc
	}
	raw, _, err := c.getHTTP(ctx, p, true)
	if err != nil {
		return InspectResponse{}, err
	}
	var out InspectResponse
	return out, json.Unmarshal(raw, &out)
}

func (c *Client) Snapshot(ctx context.Context) ([]byte, uint64, error) {
	raw, hdr, err := c.getHTTP(ctx, "/coord/v1/snapshot", true)
	if err != nil {
		return nil, 0, err
	}
	rev, _ := strconv.ParseUint(hdr.Get("X-Coord-Revision"), 10, 64)
	return raw, rev, nil
}

func (c *Client) ClusterMembers(ctx context.Context) (ClusterMembersResponse, error) {
	// Followers also serve /coord/v1/cluster/members with HTTP 200; never poison leader stickiness!
	raw, _, err := c.getHTTP(ctx, "/coord/v1/cluster/members", false)
	if err != nil {
		return ClusterMembersResponse{}, err
	}
	var out ClusterMembersResponse
	return out, json.Unmarshal(raw, &out)
}

func (c *Client) changeClusterMember(ctx context.Context, req ClusterMemberChangeRequest) (ClusterMembersResponse, error) {
	body, err := json.Marshal(req)
	if err != nil {
		return ClusterMembersResponse{}, err
	}
	if len(c.endpoints) == 0 {
		return ClusterMembersResponse{}, coord.ErrUnavailable
	}
	var (
		lastErr        error
		targetOverride string
	)
	for attempt := 0; attempt < max(len(c.endpoints)+3, 4); attempt++ {
		if err := ctx.Err(); err != nil {
			return ClusterMembersResponse{}, err
		}
		ep := targetOverride
		targetOverride = ""
		if ep == "" && attempt == 0 {
			ep = c.cachedLeader()
		}
		if ep == "" {
			ep = c.endpoints[attempt%len(c.endpoints)]
		}
		httpReq, err := c.newReq(ctx, http.MethodPost, ep+"/coord/v1/cluster/members", bytes.NewReader(body))
		if err != nil {
			return ClusterMembersResponse{}, err
		}
		httpReq.Header.Set("Content-Type", "application/json")
		resp, err := c.httpClient.Do(httpReq)
		if err != nil {
			c.clearLeader(ep)
			lastErr = fmt.Errorf("%w: %v", coord.ErrUnavailable, err)
			// Only retry non-idempotent ConfChange when the connection never reached the peer
			// (e.g., dial refused); post-send errors have ambiguous commit status!
			if isPreConnectDialErr(err) {
				continue
			}
			return ClusterMembersResponse{}, lastErr
		}
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
		_ = resp.Body.Close()
		if resp.StatusCode == http.StatusOK {
			c.rememberLeader(ep)
			var out ClusterMembersResponse
			return out, json.Unmarshal(raw, &out)
		}
		msg := strings.TrimSpace(string(raw))
		if hint, valid := c.validateHint(resp.Header.Get("X-Coord-Leader")); valid && hint != ep {
			c.rememberLeader(hint)
			targetOverride = hint
			lastErr = &coord.NotLeaderError{LeaderEndpoint: hint}
			continue
		}
		if resp.StatusCode == http.StatusServiceUnavailable {
			c.clearLeader(ep)
			lastErr = fmt.Errorf("%w: %s", coord.ErrUnavailable, msg)
			continue
		}
		if resp.StatusCode == http.StatusForbidden {
			return ClusterMembersResponse{}, fmt.Errorf("%w: %s", coord.ErrForbidden, msg)
		}
		return ClusterMembersResponse{}, fmt.Errorf("coord cluster member change HTTP %d: %s", resp.StatusCode, msg)
	}
	if lastErr == nil {
		lastErr = coord.ErrUnavailable
	}
	return ClusterMembersResponse{}, lastErr
}

func (c *Client) AddLearner(ctx context.Context, id, endpoint string) (ClusterMembersResponse, error) {
	return c.changeClusterMember(ctx, ClusterMemberChangeRequest{Op: "add_learner", ID: id, Endpoint: endpoint})
}

func (c *Client) PromoteVoter(ctx context.Context, id string) (ClusterMembersResponse, error) {
	return c.changeClusterMember(ctx, ClusterMemberChangeRequest{Op: "promote_voter", ID: id})
}

func (c *Client) RemoveNode(ctx context.Context, id string) (ClusterMembersResponse, error) {
	return c.changeClusterMember(ctx, ClusterMemberChangeRequest{Op: "remove_node", ID: id})
}

func (c *Client) Watch(ctx context.Context, prefix string, sinceRevision uint64) (<-chan coord.WatchEvent, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if c.closed.Load() {
		return nil, coord.ErrUnavailable
	}
	watchCtx, cancel := context.WithCancel(ctx)
	stopClose := context.AfterFunc(c.closeCtx, cancel)
	ch := make(chan coord.WatchEvent, 128)
	readyCh := make(chan error, 1)
	go func() {
		defer stopClose()
		defer cancel()
		c.watchLoop(watchCtx, prefix, sinceRevision, ch, readyCh)
	}()
	select {
	case err := <-readyCh:
		if err != nil {
			cancel()
			return nil, err
		}
		return ch, nil
	case <-ctx.Done():
		cancel()
		return nil, ctx.Err()
	case <-c.closeCtx.Done():
		cancel()
		return nil, coord.ErrUnavailable
	}
}

func (c *Client) watchLoop(ctx context.Context, prefix string, since uint64, out chan<- coord.WatchEvent, readyCh chan<- error) {
	defer close(out)
	notifiedReady := false
	signalReady := func(err error) {
		if !notifiedReady {
			notifiedReady = true
			select {
			case readyCh <- err:
			default:
			}
		}
	}
	defer func() {
		if !notifiedReady {
			if ctx.Err() != nil {
				signalReady(ctx.Err())
			} else {
				signalReady(coord.ErrUnavailable)
			}
		}
	}()
	lastRev := since
	backoff := 50 * time.Millisecond
	targetOverride := ""
	fastRetries := 0
	maxFastRetries := max(2, len(c.endpoints)+1)
	allowFollower := coord.AllowFollowerWatchFromContext(ctx)
	for ctx.Err() == nil && !c.closed.Load() {
		q := url.Values{}
		if prefix != "" {
			q.Set("prefix", prefix)
		}
		if lastRev > 0 {
			q.Set("since", strconv.FormatUint(lastRev, 10))
		}
		if allowFollower {
			q.Set("allow_follower", "true")
		}
		ep := targetOverride
		targetOverride = ""
		if ep == "" && !allowFollower {
			ep = c.cachedLeader()
		}
		if ep == "" {
			idx := int(c.endpointRR.Add(1)-1) % len(c.endpoints)
			ep = c.endpoints[idx]
		}
		u := ep + "/coord/v1/watch"
		if enc := q.Encode(); enc != "" {
			u += "?" + enc
		}
		streamCtx, streamCancel := context.WithCancel(ctx)
		req, err := c.newReq(streamCtx, http.MethodGet, u, nil)
		if err != nil {
			streamCancel()
			c.clearLeader(ep)
			signalReady(err)
			return
		}
		if resp, err := c.watchHTTP.Do(req); err == nil && resp.StatusCode == http.StatusOK {
			if !allowFollower {
				c.rememberLeader(ep)
			}
			signalReady(nil)
			prevRev := lastRev
			gotFrame := false
			// Heartbeat watchdog cancels stalled / half-open watch connections promptly.
			watchdog := time.AfterFunc(watchReadTimeout, streamCancel)
			sc := bufio.NewScanner(resp.Body)
			sc.Buffer(make([]byte, 0, 64<<10), maxWatchFrameBytes)
			for sc.Scan() {
				watchdog.Reset(watchReadTimeout)
				gotFrame = true
				var f watchFrame
				if json.Unmarshal(bytes.TrimSpace(sc.Bytes()), &f) != nil {
					break
				}
				if f.Heartbeat {
					if f.Revision > lastRev {
						lastRev = f.Revision
					}
					continue
				}
				if f.Event == nil {
					continue
				}
				// Filter duplicate or out-of-order revisions across follower/leader watch failover.
				if f.Event.Revision > 0 && f.Event.Revision <= lastRev {
					continue
				}
				lastRev = max(lastRev, f.Event.Revision)
				select {
				case out <- *f.Event:
				case <-ctx.Done():
					watchdog.Stop()
					streamCancel()
					_ = resp.Body.Close()
					return
				}
			}
			scanErr := sc.Err()
			watchdog.Stop()
			streamCancel()
			_ = resp.Body.Close()
			c.clearLeader(ep)
			if ctx.Err() != nil || c.closed.Load() {
				return
			}
			// Oversized or unrecoverable frame -> close out so callers invalidate and resync.
			if errors.Is(scanErr, bufio.ErrTooLong) {
				return
			}
			// Without a revision anchor we cannot prove no mutations were missed during the
			// disconnect; close out so callers (e.g. ReaderCache) invalidate and resync.
			if lastRev == 0 {
				return
			}
			if gotFrame && lastRev > prevRev {
				backoff = 50 * time.Millisecond
				fastRetries = 1
				continue
			}
			if fastRetries < len(c.endpoints) {
				fastRetries++
				continue
			}
		} else if resp != nil {
			streamCancel()
			status := resp.StatusCode
			rawHint := resp.Header.Get("X-Coord-Leader")
			bodyRaw, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
			_ = resp.Body.Close()
			bodyMsg := strings.TrimSpace(string(bodyRaw))
			if status == http.StatusGone {
				// Server compacted past lastRev; return ErrWatchCompacted on initial connect or close out so caller resyncs.
				signalReady(fmt.Errorf("%w: %s", coord.ErrWatchCompacted, bodyMsg))
				return
			}
			if status == http.StatusUnauthorized {
				signalReady(fmt.Errorf("coord rpc error: HTTP 401 unauthorized: %s", bodyMsg))
				return
			}
			if status == http.StatusForbidden {
				signalReady(fmt.Errorf("%w: %s", coord.ErrForbidden, bodyMsg))
				return
			}
			if hint, valid := c.validateHint(rawHint); valid && hint != ep {
				c.rememberLeader(hint)
				targetOverride = hint
				if fastRetries < maxFastRetries {
					fastRetries++
					continue
				}
			} else {
				c.clearLeader(ep)
				if (status == http.StatusServiceUnavailable || status == http.StatusBadGateway || status == http.StatusGatewayTimeout) && len(c.endpoints) > 1 && fastRetries < len(c.endpoints) {
					fastRetries++
					continue
				}
			}
		} else {
			streamCancel()
			c.clearLeader(ep)
			if isPreConnectDialErr(err) && len(c.endpoints) > 1 && fastRetries < len(c.endpoints) {
				fastRetries++
				continue
			}
		}
		if ctx.Err() != nil || c.closed.Load() {
			return
		}
		fastRetries = 0
		t := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			t.Stop()
			return
		case <-t.C:
		}
		backoff = min(backoff*2, 2*time.Second)
	}
}

func (c *Client) Close() error {
	c.closed.Store(true)
	if c.closeCancel != nil {
		c.closeCancel()
	}
	if c.httpClient != nil {
		c.httpClient.CloseIdleConnections()
	}
	if c.watchHTTP != nil {
		c.watchHTTP.CloseIdleConnections()
	}
	return nil
}
