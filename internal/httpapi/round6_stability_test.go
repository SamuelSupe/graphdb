package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"testing"

	"github.com/SamuelSupe/graphdb/v3/internal/coord"
	"github.com/SamuelSupe/graphdb/v3/internal/coord/engine"
	"github.com/SamuelSupe/graphdb/v3/internal/storage"
)

type httpTestReadyCoord struct {
	coord.Store
	readyErr error
}

func (c *httpTestReadyCoord) Ready(ctx context.Context) error {
	return c.readyErr
}

// TestProp_Round6_HTTPReadiness503OnCoordQuorumLossAndReportsRealBackend verifies P0-R6-4:
//  1. /v1/readiness returns HTTP 503 with coordination.available=false when the
//     coordinator's ReadyChecker reports quorum loss, and 200 when healthy.
//  2. /v1/diagnostics reports the real coordination backend ("coord") and cached
//     probe status instead of a hardcoded "object-cas" placeholder.
func TestProp_Round6_HTTPReadiness503OnCoordQuorumLossAndReportsRealBackend(t *testing.T) {
	eng, err := engine.Open(engine.Config{Storage: engine.StorageMemory, DisableBackgroundLoop: true})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	wrappedCoord := &httpTestReadyCoord{Store: eng, readyErr: errors.New("raft quorum lost")}
	coordObj, err := storage.NewCoordinatedObjectStore(storage.CoordinatedStoreConfig{
		Blobs:  storage.NewMemoryStore(),
		Coord:  wrappedCoord,
		Prefix: "prod",
	})
	if err != nil {
		t.Fatalf("NewCoordinatedObjectStore: %v", err)
	}

	store := storage.NewTenantStore(coordObj, "prod")
	handler := (&Server{Store: store, Mode: "all", StorageBackend: "s3"}).Handler()

	// 1. Quorum lost -> /v1/readiness MUST return 503!
	resp := serveJSON(handler, http.MethodGet, "/v1/readiness", "", nil)
	if resp.Code != http.StatusServiceUnavailable {
		t.Fatalf("/v1/readiness code=%d body=%s, want 503 on coord quorum loss", resp.Code, resp.Body.String())
	}
	var readyBody struct {
		Status       string                    `json:"status"`
		Coordination storage.CoordinatorStatus `json:"coordination"`
	}
	if err := json.Unmarshal(resp.Body.Bytes(), &readyBody); err != nil {
		t.Fatalf("decode readiness: %v", err)
	}
	if readyBody.Status != "not_ready" || readyBody.Coordination.Available || readyBody.Coordination.Backend != "coord" {
		t.Fatalf("readiness body = %+v, want status=not_ready backend=coord available=false", readyBody)
	}

	// /v1/diagnostics MUST reflect real backend="coord" and cached unhealthy probe status!
	diagResp := serveJSON(handler, http.MethodGet, "/v1/diagnostics", "", nil)
	if diagResp.Code != http.StatusOK {
		t.Fatalf("/v1/diagnostics code=%d", diagResp.Code)
	}
	var diagBody struct {
		Coordination storage.CoordinatorStatus `json:"coordination"`
	}
	if err := json.Unmarshal(diagResp.Body.Bytes(), &diagBody); err != nil {
		t.Fatalf("decode diagnostics: %v", err)
	}
	if diagBody.Coordination.Backend != "coord" || diagBody.Coordination.Available {
		t.Fatalf("diagnostics coordination = %+v, want backend=coord available=false", diagBody.Coordination)
	}

	// 2. Quorum restored -> /v1/readiness returns 200 OK with status=ready and available=true.
	wrappedCoord.readyErr = nil
	resp2 := serveJSON(handler, http.MethodGet, "/v1/readiness", "", nil)
	if resp2.Code != http.StatusOK {
		t.Fatalf("/v1/readiness code=%d body=%s, want 200 when coord healthy", resp2.Code, resp2.Body.String())
	}
	var readyBody2 struct {
		Status       string                    `json:"status"`
		Coordination storage.CoordinatorStatus `json:"coordination"`
	}
	if err := json.Unmarshal(resp2.Body.Bytes(), &readyBody2); err != nil {
		t.Fatalf("decode readiness #2: %v", err)
	}
	if readyBody2.Status != "ready" || !readyBody2.Coordination.Available || readyBody2.Coordination.Backend != "coord" || readyBody2.Coordination.LastError != "" {
		t.Fatalf("readiness #2 body = %+v, want status=ready backend=coord available=true empty LastError", readyBody2)
	}
}
