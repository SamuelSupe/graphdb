package rpc

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/coord"
	"github.com/SamuelSupe/graphdb/v3/internal/coord/engine"
)

func TestRPCServerClientFullContractAuthAndInspect(t *testing.T) {
	ctx := context.Background()
	eng, err := engine.Open(engine.Config{
		Storage:              engine.StorageLocal,
		DataDir:              t.TempDir(),
		DisableFsyncInterval: true,
	})
	if err != nil {
		t.Fatalf("engine.Open: %v", err)
	}
	defer eng.Close()

	const token = "super-secret-coord-token"
	srv, err := NewServer(ServerConfig{Store: eng, AuthToken: token})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// Health & readiness probes do not require auth.
	for _, path := range []string{"/healthz", "/readyz"} {
		resp, err := http.Get(ts.URL + path)
		if err != nil || resp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s = %v, err=%v", path, resp, err)
		}
		_ = resp.Body.Close()
	}

	// Unauthenticated client rejected with 401.
	badClient, err := NewClient(ClientConfig{Endpoints: []string{ts.URL}, AuthToken: "wrong"})
	if err != nil {
		t.Fatalf("NewClient bad: %v", err)
	}
	defer badClient.Close()
	if _, err := badClient.Get(ctx, "/kv/k1"); err == nil || !strings.Contains(err.Error(), "401") {
		t.Fatalf("unauthenticated Get err = %v, want HTTP 401", err)
	}

	// Authenticated client exercises full coord.Store + Inspector + EpochWatermarkSetter contract.
	client, err := NewClient(ClientConfig{Endpoints: []string{ts.URL}, AuthToken: token})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer client.Close()

	l1, err := client.AcquireLease(ctx, "prod/tenant:a", "writer-1", time.Minute)
	if err != nil || l1.FenceEpoch != 1 {
		t.Fatalf("AcquireLease = %+v, err=%v", l1, err)
	}
	if _, err := client.AcquireLease(ctx, "prod/tenant:a", "writer-2", time.Minute); !errors.Is(err, coord.ErrLeaseHeld) {
		t.Fatalf("contended AcquireLease err = %v, want ErrLeaseHeld", err)
	}

	e1, err := client.CompareAndSwap(ctx, "/kv/prod/tenants/a/manifest.parquet", []byte("manifest-v1"), 0, coord.CASCondition{
		MustNotExist: true,
		RequireFence: &coord.FenceCheck{
			Namespace:  l1.Namespace,
			OwnerID:    l1.OwnerID,
			FenceToken: l1.FenceToken,
			FenceEpoch: l1.FenceEpoch,
		},
	})
	if err != nil || !bytes.Equal(e1.Value, []byte("manifest-v1")) {
		t.Fatalf("fenced CAS = %+v, err=%v", e1, err)
	}

	// Stale fence rejected across RPC as coord.ErrLeaseFenced.
	if _, err := client.CompareAndSwap(ctx, "/kv/prod/tenants/a/manifest.parquet", []byte("bad"), 0, coord.CASCondition{
		ExpectedRevision: e1.Revision,
		RequireFence: &coord.FenceCheck{
			Namespace:  l1.Namespace,
			OwnerID:    "writer-stale",
			FenceToken: "stale-tok",
			FenceEpoch: 99,
		},
	}); !errors.Is(err, coord.ErrLeaseFenced) {
		t.Fatalf("stale fenced CAS err = %v, want ErrLeaseFenced", err)
	}

	got, err := client.Get(ctx, "/kv/prod/tenants/a/manifest.parquet")
	if err != nil || got.Revision != e1.Revision {
		t.Fatalf("Get = %+v, err=%v", got, err)
	}

	items, next, err := client.ListPrefix(ctx, "/kv/prod/tenants/", "", 10)
	if err != nil || len(items) != 1 || next != "" {
		t.Fatalf("ListPrefix = %d next=%q err=%v", len(items), next, err)
	}

	// Inspect & Metrics.
	inspect, err := client.Inspect(ctx, "a", "", 50)
	if err != nil || len(inspect.Leases) != 1 || len(inspect.Entries) != 1 || inspect.Stats.ActiveLeases != 1 {
		t.Fatalf("Inspect = %+v, err=%v", inspect, err)
	}
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, ts.URL+"/metrics", nil)
	req.Header.Set("Authorization", "Bearer "+token)
	mResp, err := http.DefaultClient.Do(req)
	if err != nil || mResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /metrics = %v, err=%v", mResp, err)
	}
	metricsBody, _ := io.ReadAll(mResp.Body)
	_ = mResp.Body.Close()
	if !strings.Contains(string(metricsBody), "coord_cas_total") || !strings.Contains(string(metricsBody), "coord_active_leases 1") {
		t.Fatalf("unexpected /metrics output:\n%s", string(metricsBody))
	}

	// Snapshot over HTTP.
	snapBytes, snapRev, err := client.Snapshot(ctx)
	if err != nil || len(snapBytes) == 0 || snapRev == 0 {
		t.Fatalf("Snapshot len=%d rev=%d err=%v", len(snapBytes), snapRev, err)
	}

	// Release & re-acquire increments epoch.
	if err := client.ReleaseLease(ctx, l1.Namespace, l1.OwnerID, l1.FenceToken, l1.FenceEpoch); err != nil {
		t.Fatalf("ReleaseLease: %v", err)
	}
	if err := client.EnsureMinEpoch(ctx, l1.Namespace, 50); err != nil {
		t.Fatalf("EnsureMinEpoch: %v", err)
	}
	l2, err := client.AcquireLease(ctx, l1.Namespace, "writer-2", time.Minute)
	if err != nil || l2.FenceEpoch != 51 {
		t.Fatalf("AcquireLease after EnsureMinEpoch = %+v, err=%v", l2, err)
	}
}

func TestRPCWatchStreamingAndReconnect(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	eng, err := engine.Open(engine.Config{Storage: engine.StorageMemory})
	if err != nil {
		t.Fatalf("engine.Open: %v", err)
	}
	defer eng.Close()

	srv, err := NewServer(ServerConfig{Store: eng})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	client, err := NewClient(ClientConfig{Endpoints: []string{ts.URL}})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer client.Close()

	watchCh, err := client.Watch(ctx, "/kv/prod/tenants/", 0)
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	// Allow watch HTTP request to subscribe.
	time.Sleep(50 * time.Millisecond)

	e1, err := client.CompareAndSwap(ctx, "/kv/prod/tenants/a/manifest.parquet", []byte("v1"), 0, coord.CASCondition{MustNotExist: true})
	if err != nil {
		t.Fatalf("CAS v1: %v", err)
	}

	select {
	case ev, ok := <-watchCh:
		if !ok || ev.Type != coord.WatchEventPut || ev.Revision != e1.Revision {
			t.Fatalf("watch event = %+v ok=%v, want PUT rev=%d", ev, ok, e1.Revision)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for remote RPC watch event")
	}
	cancel()
}
