package httpapi

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"gitlab.jiagouyun.com/guance/graphdb/internal/storage"
)

func TestRemovedAsyncCommitEndpointReturnsNotFound(t *testing.T) {
	for _, mode := range []string{"standalone", "raft"} {
		t.Run(mode, func(t *testing.T) {
			for _, noop := range []bool{false, true} {
				store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
				store.ReplicationMode = mode == "raft"
				server := &Server{Store: store, Mode: "all", CommitNoop: noop}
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
						t.Fatalf("%s noop=%v: status=%d body=%s", name, noop, response.Code, response.Body.String())
					}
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
