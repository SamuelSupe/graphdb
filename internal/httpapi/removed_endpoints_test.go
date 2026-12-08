package httpapi

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/SamuelSupe/graphdb/v2/internal/storage"
)

func TestRemovedAsyncCommitEndpointReturnsNotFound(t *testing.T) {
	for _, mode := range []string{"standalone", "raft"} {
		t.Run(mode, func(t *testing.T) {
			store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
			store.ReplicationMode = mode == "raft"
			server := &Server{Store: store, Mode: "all"}
			if store.ReplicationMode {
				server.Cluster = removedEndpointClusterGate{t: t}
			}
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

type removedEndpointClusterGate struct{ t *testing.T }

func (g removedEndpointClusterGate) ServeRoute(http.ResponseWriter, *http.Request, bool, bool, http.Handler) {
	g.t.Fatal("removed endpoint reached Raft admission")
}

func (g removedEndpointClusterGate) Status() map[string]any {
	g.t.Fatal("removed endpoint requested cluster status")
	return nil
}
