package adminui

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestHandlerETagAndSecurityHeaders(t *testing.T) {
	h := Handler()

	// Security headers must be present even on 404/405/307 responses.
	for _, tc := range []struct {
		method string
		path   string
		want   int
	}{
		{http.MethodPost, "/ui/", http.StatusMethodNotAllowed},
		{http.MethodGet, "/ui", http.StatusTemporaryRedirect},
		{http.MethodGet, "/ui/does-not-exist.js", http.StatusNotFound},
	} {
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, httptest.NewRequest(tc.method, tc.path, nil))
		if rr.Code != tc.want {
			t.Fatalf("%s %s status = %d, want %d", tc.method, tc.path, rr.Code, tc.want)
		}
		if rr.Header().Get("X-Content-Type-Options") != "nosniff" {
			t.Fatalf("%s %s missing X-Content-Type-Options header", tc.method, tc.path)
		}
	}

	// Index page returns a weak ETag and supports 304 Not Modified.
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/ui/", nil))
	if rr.Code != http.StatusOK {
		t.Fatalf("GET /ui/ status = %d, want 200", rr.Code)
	}
	etag := rr.Header().Get("ETag")
	if etag == "" {
		t.Fatal("GET /ui/ missing ETag")
	}

	req304 := httptest.NewRequest(http.MethodGet, "/ui/", nil)
	req304.Header.Set("If-None-Match", etag)
	rr304 := httptest.NewRecorder()
	h.ServeHTTP(rr304, req304)
	if rr304.Code != http.StatusNotModified || rr304.Body.Len() != 0 {
		t.Fatalf("conditional GET /ui/ = status %d len %d, want 304 empty", rr304.Code, rr304.Body.Len())
	}
}
