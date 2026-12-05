// Package adminui serves the embedded management console without a build step.
package adminui

import (
	"crypto/sha256"
	"embed"
	"encoding/hex"
	"io/fs"
	"net/http"
	"strings"
)

//go:embed static/*
var assets embed.FS

var assetsETag = computeAssetsETag()

func computeAssetsETag() string {
	h := sha256.New()
	_ = fs.WalkDir(assets, "static", func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		h.Write([]byte(path))
		h.Write([]byte{0})
		if data, readErr := fs.ReadFile(assets, path); readErr == nil {
			h.Write(data)
		}
		h.Write([]byte{0})
		return nil
	})
	return `W/"` + hex.EncodeToString(h.Sum(nil)[:16]) + `"`
}

// Register adds the console to a management or combined listener. API requests
// still use the existing listeners and their gateway authorization contracts.
func Register(mux *http.ServeMux) {
	handler := Handler()
	mux.Handle("GET /ui", handler)
	mux.Handle("GET /ui/", handler)
}

// Handler serves only embedded files beneath /ui/. It also supports routers,
// which use a single handler instead of a ServeMux.
func Handler() http.Handler {
	files, _ := fs.Sub(assets, "static")
	server := http.StripPrefix("/ui/", http.FileServer(http.FS(files)))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Referrer-Policy", "no-referrer")
		w.Header().Set("Content-Security-Policy", "default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data:; connect-src 'self' http: https:; object-src 'none'; base-uri 'none'; frame-ancestors 'self'")
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		if r.URL.Path == "/ui" {
			http.Redirect(w, r, r.URL.Path+"/", http.StatusTemporaryRedirect)
			return
		}
		name := strings.TrimPrefix(r.URL.Path, "/ui/")
		if name == "" {
			name = "index.html"
		}
		info, err := fs.Stat(files, name)
		if err != nil || info.IsDir() {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("ETag", assetsETag)
		if inm := r.Header.Get("If-None-Match"); inm != "" && inm == assetsETag {
			w.WriteHeader(http.StatusNotModified)
			return
		}
		server.ServeHTTP(w, r)
	})
}
