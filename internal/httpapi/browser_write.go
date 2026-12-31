package httpapi

import (
	"mime"
	"net/http"
	"net/url"
	"strings"

	"github.com/SamuelSupe/graphdb/v2/internal/storage"
)

// ProtectBrowserWrite applies the same origin and Content-Type boundary to
// writes executed by the local server and by a stateless graph router.
func ProtectBrowserWrite(next http.Handler) http.Handler {
	return ProtectBrowserWriteWithOrigins(nil, next)
}

// ProtectBrowserWriteWithOrigins enforces same-origin browser write protection
// unless the request Origin matches an explicitly configured allowlist.
func ProtectBrowserWriteWithOrigins(allowedOrigins []string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		origin := r.Header.Get("Origin")
		originAllowed := origin != "" && matchesAllowedOrigin(origin, allowedOrigins)
		if originAllowed {
			w.Header().Set("Access-Control-Allow-Origin", origin)
			w.Header().Add("Vary", "Origin")
			w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS")
			w.Header().Set("Access-Control-Allow-Headers", "Authorization, Content-Type, X-Tenant-ID, Idempotency-Key, Prefer, X-GraphDB-Min-Version, X-GraphDB-Allow-Stale")
		}
		if r.Method == http.MethodOptions {
			if originAllowed {
				w.WriteHeader(http.StatusNoContent)
				return
			}
			next.ServeHTTP(w, r)
			return
		}
		if r.Method == http.MethodGet || r.Method == http.MethodHead || storage.IsReplicatedContext(r.Context()) {
			next.ServeHTTP(w, r)
			return
		}
		if origin != "" && !originAllowed {
			u, err := url.Parse(origin)
			// Compare the public authority, which reverse proxies preserve in
			// Host. Forwarded headers are not a trusted origin allowlist.
			if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.Path != "" || u.RawQuery != "" || u.Fragment != "" || !strings.EqualFold(u.Host, r.Host) {
				writeErrorDetail(w, http.StatusForbidden, ErrorCodeOperationDisabled, "cross-origin writes are not allowed", false, nil)
				return
			}
		}
		if !originAllowed && r.Header.Get("Sec-Fetch-Site") == "cross-site" {
			writeErrorDetail(w, http.StatusForbidden, ErrorCodeOperationDisabled, "cross-site writes are not allowed", false, nil)
			return
		}
		contentType := r.Header.Get("Content-Type")
		if contentType != "" || r.ContentLength != 0 {
			mediaType, _, err := mime.ParseMediaType(contentType)
			allowed := mediaType == "application/json"
			if r.URL.Path == "/v1/imports" {
				allowed = allowed || mediaType == "application/x-ndjson" || mediaType == "application/ndjson" || mediaType == "application/jsonl" || mediaType == "text/csv" || mediaType == "application/csv" || mediaType == "application/octet-stream"
			}
			if err != nil || !allowed {
				writeErrorDetail(w, http.StatusUnsupportedMediaType, ErrorCodeBadRequest, "unsupported write Content-Type", false, nil)
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}

func matchesAllowedOrigin(origin string, allowedOrigins []string) bool {
	for _, candidate := range allowedOrigins {
		candidate = strings.TrimSpace(candidate)
		if candidate == "" {
			continue
		}
		if candidate == "*" || strings.EqualFold(candidate, origin) {
			return true
		}
	}
	return false
}
