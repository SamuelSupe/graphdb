package httpapi

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/SamuelSupe/graphdb/v3/internal/storage"
)

func TestRemovedAsyncCommitEndpointReturnsNotFound(t *testing.T) {
	for _, mode := range []string{"all", "writer", "reader"} {
		t.Run(mode, func(t *testing.T) {
			store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
			server := &Server{Store: store, Mode: mode}
			for name, handler := range map[string]http.Handler{
				"combined": server.Handler(),
				"data":     server.DataHandler(),
				"admin":    server.AdminHandler(false),
			} {
				request := httptest.NewRequest(http.MethodPost, "/v1/async_commits", strings.NewReader("{invalid"))
				request.Header.Set("Content-Type", "application/json")
				request.Header.Set("X-Tenant-ID", "tenant-a")
				response := httptest.NewRecorder()
				handler.ServeHTTP(response, request)
				if response.Code != http.StatusNotFound {
					t.Fatalf("%s: status=%d body=%s", name, response.Code, response.Body.String())
				}
			}
		})
	}
}
