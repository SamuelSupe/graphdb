package httpapi

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"syscall"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/storage"
)

const (
	HeaderWriterHint          = "X-GraphDB-Writer-Hint"
	HeaderWriterForwarded     = "X-GraphDB-Forwarded"
	HeaderWriterForwardedTo   = "X-GraphDB-Forwarded-To"
	defaultWriterFwdTimeout   = 30 * time.Second
	maxWriterForwardBodyBytes = 16 << 20 // 16 MiB bounded replay buffer
)

var blockedMetadataPrefixes = []netip.Prefix{
	netip.MustParsePrefix("169.254.0.0/16"),     // AWS/GCP/Azure IMDS & IPv4 link-local
	netip.MustParsePrefix("fe80::/10"),          // IPv6 link-local
	netip.MustParsePrefix("fd00:ec2::254/128"),  // AWS IMDSv2 IPv6
	netip.MustParsePrefix("100.100.100.200/32"), // Alibaba Cloud metadata
	netip.MustParsePrefix("0.0.0.0/8"),          // unspecified IPv4
	netip.MustParsePrefix("::/128"),             // unspecified IPv6
}

func isMetadataOrUnspecifiedIP(ip net.IP) bool {
	if ip == nil {
		return false
	}
	addr, ok := netip.AddrFromSlice(ip)
	if !ok {
		return false
	}
	addr = addr.Unmap()
	for _, p := range blockedMetadataPrefixes {
		if p.Contains(addr) {
			return true
		}
	}
	return false
}

func (s *Server) isBlockedForwardIP(ip net.IP) bool {
	if isMetadataOrUnspecifiedIP(ip) {
		return true
	}
	if s == nil || len(s.WriterForwardBlockedCIDRs) == 0 || ip == nil {
		return false
	}
	addr, ok := netip.AddrFromSlice(ip)
	if !ok {
		return false
	}
	addr = addr.Unmap()
	for _, raw := range s.WriterForwardBlockedCIDRs {
		raw = strings.TrimSpace(raw)
		if raw == "" {
			continue
		}
		if p, err := netip.ParsePrefix(raw); err == nil && p.Contains(addr) {
			return true
		}
		if single, err := netip.ParseAddr(raw); err == nil && single.Unmap() == addr {
			return true
		}
	}
	return false
}

func (s *Server) isBlockedForwardHostname(host string) bool {
	if isMetadataHostname(host) {
		return true
	}
	if s == nil || len(s.WriterForwardBlockedHosts) == 0 {
		return false
	}
	h := strings.TrimSuffix(strings.ToLower(strings.TrimSpace(host)), ".")
	for _, entry := range s.WriterForwardBlockedHosts {
		rule := strings.TrimSuffix(strings.ToLower(strings.TrimSpace(entry)), ".")
		if rule == "" {
			continue
		}
		if strings.HasPrefix(rule, "*.") {
			suffix := rule[1:]
			if strings.HasSuffix(h, suffix) && len(h) > len(suffix) {
				return true
			}
			continue
		}
		if h == rule {
			return true
		}
	}
	return false
}

func isMetadataHostname(host string) bool {
	h := strings.TrimSuffix(strings.ToLower(strings.TrimSpace(host)), ".")
	return h == "metadata.google.internal" || h == "metadata.goog" || h == "instance-data"
}

func (s *Server) writerForwardTimeout() time.Duration {
	if s.WriterForwardTimeout > 0 {
		return s.WriterForwardTimeout
	}
	return defaultWriterFwdTimeout
}

func (s *Server) writerForwardHTTPClient() *http.Client {
	s.forwardClientOnce.Do(func() {
		dialer := &net.Dialer{
			Timeout:   5 * time.Second,
			KeepAlive: 30 * time.Second,
		}
		transport := &http.Transport{
			// Never inherit HTTP_PROXY/HTTPS_PROXY so Bearer tokens cannot leak to an egress proxy.
			Proxy: nil,
			DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
				host, port, err := net.SplitHostPort(addr)
				if err != nil {
					return nil, err
				}
				ips, err := net.DefaultResolver.LookupIPAddr(ctx, host)
				if err != nil {
					return nil, err
				}
				for _, ipAddr := range ips {
					if s.isBlockedForwardIP(ipAddr.IP) && !s.isIPExplicitlyAllowlisted(ipAddr.IP) {
						return nil, fmt.Errorf("blocked writer forward dial to metadata/unspecified IP %s", ipAddr.IP)
					}
					if len(s.WriterForwardAllowlist) > 0 && !s.isResolvedIPPermitted(host, ipAddr.IP) {
						return nil, fmt.Errorf("blocked writer forward dial to non-allowlisted IP %s", ipAddr.IP)
					}
				}
				if len(ips) == 0 {
					return nil, fmt.Errorf("no IP resolved for writer forward target %q", host)
				}
				// Dial the already-validated IP directly to prevent DNS rebinding TOCTOU.
				return dialer.DialContext(ctx, network, net.JoinHostPort(ips[0].IP.String(), port))
			},
			ForceAttemptHTTP2:     true,
			MaxIdleConns:          64,
			MaxIdleConnsPerHost:   16,
			IdleConnTimeout:       60 * time.Second,
			TLSHandshakeTimeout:   5 * time.Second,
			ResponseHeaderTimeout: s.writerForwardTimeout(),
		}
		s.forwardClient = &http.Client{
			Transport: transport,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		}
	})
	return s.forwardClient
}

func canonicalHostPort(scheme, rawHost string) (string, string, string, bool) {
	uHost := strings.ToLower(strings.TrimSpace(rawHost))
	if uHost == "" {
		return "", "", "", false
	}
	host := uHost
	port := ""
	if h, p, err := net.SplitHostPort(uHost); err == nil {
		host, port = h, p
	} else {
		host = strings.TrimPrefix(strings.TrimSuffix(uHost, "]"), "[")
	}
	if host == "" {
		return "", "", "", false
	}
	// Canonicalize IPv6 literals (e.g., 0:0:0:0:0:0:0:1 -> ::1).
	if ip := net.ParseIP(host); ip != nil {
		host = ip.String()
	}
	defaultPort := "80"
	if scheme == "https" {
		defaultPort = "443"
	}
	if port == "" || port == defaultPort {
		if strings.Contains(host, ":") {
			return "[" + host + "]", host, defaultPort, true
		}
		return host, host, defaultPort, true
	}
	return net.JoinHostPort(host, port), host, port, true
}

func normalizeOriginURL(raw string) (string, *url.URL, bool) {
	trimmed := strings.TrimRight(strings.TrimSpace(raw), "/")
	if trimmed == "" {
		return "", nil, false
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return "", nil, false
	}
	scheme := strings.ToLower(u.Scheme)
	if (scheme != "http" && scheme != "https") || u.Host == "" || u.User != nil || u.Path != "" || u.RawQuery != "" || u.Fragment != "" {
		return "", nil, false
	}
	canonHost, _, _, ok := canonicalHostPort(scheme, u.Host)
	if !ok {
		return "", nil, false
	}
	u.Scheme = scheme
	u.Host = canonHost
	return scheme + "://" + canonHost, u, true
}

func (s *Server) isIPExplicitlyAllowlisted(ip net.IP) bool {
	for _, entry := range s.WriterForwardAllowlist {
		rule := strings.ToLower(strings.TrimSpace(entry))
		if rule == "" || rule == "*" {
			continue
		}
		if _, cidr, err := net.ParseCIDR(rule); err == nil && cidr.Contains(ip) {
			return true
		}
		if ruleIP := net.ParseIP(strings.Trim(rule, "[]")); ruleIP != nil && ruleIP.Equal(ip) {
			return true
		}
		if _, u, ok := normalizeOriginURL(rule); ok {
			if ruleIP := net.ParseIP(u.Hostname()); ruleIP != nil && ruleIP.Equal(ip) {
				return true
			}
		}
	}
	return false
}

func (s *Server) isResolvedIPPermitted(hostname string, ip net.IP) bool {
	if s.isIPExplicitlyAllowlisted(ip) {
		return true
	}
	// If allowlist matched via hostname/wildcard/origin rule, permit non-metadata IPs.
	h := strings.ToLower(hostname)
	for _, entry := range s.WriterForwardAllowlist {
		rule := strings.ToLower(strings.TrimSpace(entry))
		if rule == "" {
			continue
		}
		if rule == "*" {
			return true
		}
		if _, u, ok := normalizeOriginURL(rule); ok && strings.EqualFold(u.Hostname(), h) {
			return true
		}
		if strings.HasPrefix(rule, "*.") {
			suffix := rule[1:]
			if strings.HasSuffix(h, suffix) && len(h) > len(suffix) {
				return true
			}
		}
		if ruleHost, _, err := net.SplitHostPort(rule); err == nil && strings.EqualFold(ruleHost, h) {
			return true
		}
		if rule == h {
			return true
		}
	}
	return false
}

// isAllowedForwardTarget validates the peer writer endpoint against SSRF,
// cloud metadata endpoints, self-forwarding loops (with default-port & IPv6
// canonicalization), and any configured WriterForwardAllowlist.
func (s *Server) isAllowedForwardTarget(target string) bool {
	normTarget, parsed, ok := normalizeOriginURL(target)
	if !ok {
		return false
	}
	if selfNorm, _, selfOK := normalizeOriginURL(s.AdvertiseURL); selfOK && normTarget == selfNorm {
		return false
	}
	if s.Store != nil {
		if storeSelfNorm, _, selfOK := normalizeOriginURL(s.Store.AdvertiseEndpoint); selfOK && normTarget == storeSelfNorm {
			return false
		}
	}
	targetHostname := strings.ToLower(parsed.Hostname())
	targetIP := net.ParseIP(targetHostname)
	if s.isBlockedForwardHostname(targetHostname) || (targetIP != nil && s.isBlockedForwardIP(targetIP) && !s.isIPExplicitlyAllowlisted(targetIP)) {
		return false
	}
	if len(s.WriterForwardAllowlist) == 0 {
		return true
	}
	targetHost := strings.ToLower(parsed.Host)
	for _, entry := range s.WriterForwardAllowlist {
		rule := strings.ToLower(strings.TrimSpace(entry))
		if rule == "" {
			continue
		}
		if rule == "*" {
			return true
		}
		if normRule, _, ruleOK := normalizeOriginURL(rule); ruleOK {
			if normTarget == normRule {
				return true
			}
			continue
		}
		if _, cidr, err := net.ParseCIDR(rule); err == nil {
			if targetIP != nil && cidr.Contains(targetIP) {
				return true
			}
			continue
		}
		if strings.HasPrefix(rule, "*.") {
			suffix := rule[1:] // ".example.com"
			if strings.HasSuffix(targetHostname, suffix) && len(targetHostname) > len(suffix) {
				return true
			}
			continue
		}
		if targetHost == rule || targetHostname == rule {
			return true
		}
	}
	return false
}

func extractMutationTenantID(r *http.Request) string {
	if tid := strings.TrimSpace(r.Header.Get("X-Tenant-ID")); tid != "" {
		return tid
	}
	// Support tenant-scoped lifecycle paths such as /v1/tenants/{id}/disable or /v1/tenants/{id}/branch.
	const prefix = "/v1/tenants/"
	if strings.HasPrefix(r.URL.Path, prefix) {
		rest := strings.TrimPrefix(r.URL.Path, prefix)
		seg, _, _ := strings.Cut(rest, "/")
		if seg = strings.TrimSpace(seg); seg != "" {
			return seg
		}
	}
	return ""
}

// writerForwardMiddleware transparently routes multi-writer mutations to the
// tenant's active lease owner (max 1 hop) when WriterForwarding is enabled, and
// ALWAYS attaches X-GraphDB-Writer-Hint on ErrLeaseHeld responses so SDKs and
// gateways can maintain sticky per-tenant routing.
func (s *Server) writerForwardMiddleware(allowForward bool, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.Store == nil {
			next.ServeHTTP(w, r)
			return
		}
		tenantID := extractMutationTenantID(r)
		if tenantID == "" || storage.ValidateTenantID(tenantID) != nil {
			next.ServeHTTP(w, r)
			return
		}
		alreadyForwarded := strings.TrimSpace(r.Header.Get(HeaderWriterForwarded)) != ""
		forwardEnabled := allowForward && s.WriterForwarding && !alreadyForwarded
		// Dry-run repair is read-only and may run locally even on reader nodes.
		if forwardEnabled && r.URL.Path == "/v1/control/repair" && strings.EqualFold(r.URL.Query().Get("dry_run"), "true") {
			forwardEnabled = false
		}

		// 1. Proactive lookup: forward immediately when another owner holds the active lease,
		// and detect ownedBySelf so locally-owned writes skip the 16 MiB body replay copy completely!
		ownedBySelf := false
		if forwardEnabled {
			var endpoint string
			var err error
			_, endpoint, ownedBySelf, err = s.Store.LookupTenantWriterEndpoint(r.Context(), tenantID)
			if err == nil && !ownedBySelf && endpoint != "" {
				if s.isAllowedForwardTarget(endpoint) {
					s.forwardRequestToWriter(w, r, endpoint, nil, false)
					return
				}
			}
		}

		// 2. Capture bounded request body ONLY when reactive forwarding is possible AND
		// the local node does not already own the tenant lease AND the route is safe to replay
		// (never reactively replay /v1/ingest/batches after local WAL acceptance!).
		var (
			capturedBody []byte
			canReplay    bool
		)
		reactiveEligible := forwardEnabled && !ownedBySelf && r.URL.Path != "/v1/ingest/batches"
		maxForwardBytes := s.maxWriterForwardBodyBytes()
		if reactiveEligible && r.Body != nil && r.ContentLength <= maxForwardBytes {
			origBody := r.Body
			limited, err := io.ReadAll(io.LimitReader(origBody, maxForwardBytes+1))
			if err != nil {
				_ = origBody.Close()
				if r.Context().Err() != nil {
					writeErrorDetail(w, 499, ErrorCodeRequestCanceled, "request body read canceled", false, nil)
				} else {
					writeErrorDetail(w, http.StatusBadRequest, ErrorCodeBadRequest, "failed to read request body", false, nil)
				}
				return
			}
			if int64(len(limited)) <= maxForwardBytes {
				_ = origBody.Close()
				capturedBody = limited
				canReplay = true
				r.Body = io.NopCloser(bytes.NewReader(capturedBody))
			} else {
				// Exceeded replay limit; preserve full stream without truncation.
				r.Body = struct {
					io.Reader
					io.Closer
				}{
					Reader: io.MultiReader(bytes.NewReader(limited), origBody),
					Closer: origBody,
				}
			}
		}

		rec := leaseHintResponseWriter{ResponseWriter: w}
		next.ServeHTTP(&rec, r)
		if !rec.leaseHeld {
			return
		}

		// 3. Lease was held by another writer: ALWAYS look up and emit writer hint.
		_, endpoint, nowOwnedBySelf, err := s.Store.LookupTenantWriterEndpoint(r.Context(), tenantID)
		if err == nil && !nowOwnedBySelf && endpoint != "" {
			if reactiveEligible && canReplay && s.isAllowedForwardTarget(endpoint) {
				clear(w.Header())
				s.forwardRequestToWriter(w, r, endpoint, capturedBody, true)
				return
			}
			w.Header().Set(HeaderWriterHint, endpoint)
		}
		rec.flushTo(w)
	})
}

func isPreConnectForwardError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, syscall.ECONNREFUSED) || errors.Is(err, syscall.EHOSTUNREACH) || errors.Is(err, syscall.ENETUNREACH) {
		return true
	}
	var opErr *net.OpError
	if errors.As(err, &opErr) && opErr.Op == "dial" {
		return true
	}
	var dnsErr *net.DNSError
	return errors.As(err, &dnsErr)
}

func (s *Server) forwardRequestToWriter(w http.ResponseWriter, r *http.Request, targetOrigin string, bufferedBody []byte, hasBuffered bool) {
	normOrigin, _, ok := normalizeOriginURL(targetOrigin)
	if !ok {
		writeErrorDetail(w, http.StatusBadGateway, ErrorCodeLeaseHeld, "invalid writer forwarding target", true, nil)
		return
	}
	targetURL := normOrigin + r.URL.RequestURI()

	var bodyReader io.Reader
	if hasBuffered {
		bodyReader = bytes.NewReader(bufferedBody)
	} else {
		bodyReader = r.Body
	}
	outReq, err := http.NewRequestWithContext(r.Context(), r.Method, targetURL, bodyReader)
	if err != nil {
		writeErrorDetail(w, http.StatusBadGateway, ErrorCodeLeaseHeld, fmt.Sprintf("build forwarded request: %v", err), true, nil)
		return
	}
	copyForwardHeaders(outReq.Header, r.Header, true)
	outReq.Header.Set(HeaderWriterForwarded, "1")
	if hasBuffered {
		outReq.ContentLength = int64(len(bufferedBody))
	} else if r.ContentLength >= 0 {
		outReq.ContentLength = r.ContentLength
	}

	resp, err := s.writerForwardHTTPClient().Do(outReq)
	if err != nil {
		w.Header().Set(HeaderWriterHint, normOrigin)
		if isPreConnectForwardError(err) {
			writeErrorDetail(w, http.StatusBadGateway, ErrorCodeLeaseHeld, fmt.Sprintf("connect to writer owner %s failed: %v", normOrigin, err), true, nil)
			return
		}
		// Post-connect transport/timeout failure: mutation may already have committed on the owner!
		writeErrorDetail(w, http.StatusServiceUnavailable, ErrorCodeWriteOutcomeUnknown, fmt.Sprintf("forwarded write to owner %s has unknown outcome: %v", normOrigin, err), false, nil)
		return
	}
	defer resp.Body.Close()

	copyForwardHeaders(w.Header(), resp.Header, false)
	w.Header().Set(HeaderWriterHint, normOrigin)
	w.Header().Set(HeaderWriterForwardedTo, normOrigin)
	w.WriteHeader(resp.StatusCode)
	_, _ = io.Copy(w, resp.Body)
}

var hopByHopHeaders = map[string]struct{}{
	"Connection":          {},
	"Keep-Alive":          {},
	"Proxy-Authenticate":  {},
	"Proxy-Authorization": {},
	"Te":                  {},
	"Trailer":             {},
	"Transfer-Encoding":   {},
	"Upgrade":             {},
}

func copyForwardHeaders(dst, src http.Header, isRequest bool) {
	var connSkip map[string]struct{}
	if connVals := src.Values("Connection"); len(connVals) > 0 {
		connSkip = make(map[string]struct{}, 4)
		for _, raw := range connVals {
			for _, tok := range strings.Split(raw, ",") {
				if h := http.CanonicalHeaderKey(strings.TrimSpace(tok)); h != "" {
					connSkip[h] = struct{}{}
				}
			}
		}
	}
	for k, vals := range src {
		ck := http.CanonicalHeaderKey(k)
		if _, skip := hopByHopHeaders[ck]; skip {
			continue
		}
		if _, skip := connSkip[ck]; skip {
			continue
		}
		// Strip browser Origin/Referer/Sec-Fetch-Site on internal writer-to-writer forwarding
		// (ProtectBrowserWrite already verified them against the ingress Host!).
		if isRequest && (ck == "Origin" || ck == "Referer" || ck == "Sec-Fetch-Site") {
			continue
		}
		dst[ck] = append([]string(nil), vals...)
	}
}

// leaseHintResponseWriter writes headers directly to the underlying ResponseWriter
// with ZERO intermediate http.Header allocation or map copy. Only when the handler
// emits X-GraphDB-Error-Code: lease_held does it hold back WriteHeader and capture
// the tiny JSON error payload so the middleware can attach X-GraphDB-Writer-Hint
// or clear headers and transparently retry-forward to the lease owner.
type leaseHintResponseWriter struct {
	http.ResponseWriter
	wroteHeader bool
	leaseHeld   bool
	status      int
	buf         bytes.Buffer
}

func (rw *leaseHintResponseWriter) Unwrap() http.ResponseWriter {
	return rw.ResponseWriter
}

func (rw *leaseHintResponseWriter) WriteHeader(statusCode int) {
	if rw.wroteHeader {
		return
	}
	rw.wroteHeader = true
	rw.status = statusCode
	if rw.ResponseWriter.Header().Get("X-GraphDB-Error-Code") == string(ErrorCodeLeaseHeld) {
		rw.leaseHeld = true
		return
	}
	rw.ResponseWriter.WriteHeader(statusCode)
}

func (rw *leaseHintResponseWriter) Write(p []byte) (int, error) {
	if !rw.wroteHeader {
		rw.WriteHeader(http.StatusOK)
	}
	if rw.leaseHeld {
		return rw.buf.Write(p)
	}
	return rw.ResponseWriter.Write(p)
}

func (rw *leaseHintResponseWriter) Flush() {
	if !rw.leaseHeld {
		if fl, ok := rw.ResponseWriter.(http.Flusher); ok {
			fl.Flush()
		}
	}
}

func (rw *leaseHintResponseWriter) flushTo(w http.ResponseWriter) {
	status := rw.status
	if status == 0 {
		status = http.StatusConflict
	}
	w.WriteHeader(status)
	_, _ = w.Write(rw.buf.Bytes())
}
