package rpc

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/coord"
	"github.com/SamuelSupe/graphdb/v3/internal/coord/engine"
)

type toggleReadyStore struct {
	coord.Store
	readyErr error
}

func (s *toggleReadyStore) Ready(ctx context.Context) error {
	return s.readyErr
}

// TestProp_Round6_RPCReadyzFailsOnQuorumLossAndStatsDoesNotPoisonLeader verifies P0-R6-4:
//  1. /readyz calls coord.ReadyChecker and returns 503 when quorum is lost.
//  2. Client.Stats hitting a follower endpoint does NOT overwrite leaderEndpoint
//     to that follower.
func TestProp_Round6_RPCReadyzFailsOnQuorumLossAndStatsDoesNotPoisonLeader(t *testing.T) {
	ctx := context.Background()
	eng, err := engine.Open(engine.Config{Storage: engine.StorageMemory, DisableBackgroundLoop: true})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	wrapped := &toggleReadyStore{Store: eng, readyErr: errors.New("no quorum")}
	srv, err := NewServer(ServerConfig{Store: wrapped, ClusterID: "r6-cluster"})
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(srv.Handler())
	defer func() {
		srv.Shutdown()
		ts.Close()
	}()

	// 1. /readyz MUST return 503 while Ready() fails.
	resp, err := http.Get(ts.URL + "/readyz")
	if err != nil {
		t.Fatalf("GET /readyz: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("GET /readyz status=%d when Ready() failed, want 503", resp.StatusCode)
	}

	// Once Ready() succeeds, /readyz returns 200 OK.
	wrapped.readyErr = nil
	resp2, err := http.Get(ts.URL + "/readyz")
	if err != nil {
		t.Fatalf("GET /readyz #2: %v", err)
	}
	resp2.Body.Close()
	if resp2.StatusCode != http.StatusOK {
		t.Fatalf("GET /readyz status=%d when Ready() ok, want 200", resp2.StatusCode)
	}

	// Verify ServerConfig.ClusterID is populated in Stats and opStats does NOT mark
	// the stats responder as leaderEndpoint (prevents follower Stats from poisoning leader cache).
	cli, err := NewClient(ClientConfig{Endpoints: []string{ts.URL}})
	if err != nil {
		t.Fatal(err)
	}
	defer cli.Close()
	st, err := cli.Stats(ctx)
	if err != nil {
		t.Fatalf("Stats: %v", err)
	}
	if st.ClusterID != "r6-cluster" {
		t.Fatalf("Stats ClusterID=%q, want r6-cluster", st.ClusterID)
	}
	cli.leaderMu.RLock()
	gotLeader := cli.leaderEndpoint
	cli.leaderMu.RUnlock()
	if gotLeader != "" {
		t.Fatalf("opStats poisoned leaderEndpoint to %q, want empty string", gotLeader)
	}
}

// TestProp_Round6_RPCListByteBudgetPaginationExceeding16MiB verifies P1-R6-16:
// when a prefix contains >24 MiB of control-plane entries, opList caps each RPC
// response cleanly below the 32 MiB frame limit (~16 MiB budget) and returns
// NextCursor so iterating pages retrieves 100% of entries without frame-too-large failure.
func TestProp_Round6_RPCListByteBudgetPaginationExceeding16MiB(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	eng, err := engine.Open(engine.Config{Storage: engine.StorageMemory, DisableBackgroundLoop: true})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	srv, err := NewServer(ServerConfig{Store: eng})
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(srv.Handler())
	defer func() {
		srv.Shutdown()
		ts.Close()
	}()

	cli, err := NewClient(ClientConfig{Endpoints: []string{ts.URL}})
	if err != nil {
		t.Fatal(err)
	}
	defer cli.Close()

	// Insert 60 entries x 400 KiB = ~24 MiB (> 16 MiB server list budget).
	const (
		totalKeys = 60
		valSize   = 400 << 10
	)
	payload := bytes.Repeat([]byte("A"), valSize)
	for i := range totalKeys {
		key := fmt.Sprintf("/kv/big/%04d", i)
		if _, err := eng.CompareAndSwap(ctx, key, payload, 0, coord.CASCondition{}); err != nil {
			t.Fatalf("seed %s: %v", key, err)
		}
	}

	// Paginate using cli.ListPrefix with limit=0 (default unbounded) -> server MUST split into >=2 pages.
	seen := make(map[string]struct{}, totalKeys)
	cursor := ""
	pages := 0
	for {
		entries, nextCursor, err := cli.ListPrefix(ctx, "/kv/big/", cursor, 0)
		if err != nil {
			t.Fatalf("cli.ListPrefix page %d cursor=%q failed: %v", pages, cursor, err)
		}
		pages++
		for _, entry := range entries {
			if len(entry.Value) != valSize {
				t.Fatalf("entry %q size=%d, want %d", entry.Key, len(entry.Value), valSize)
			}
			seen[entry.Key] = struct{}{}
		}
		if nextCursor == "" {
			break
		}
		cursor = nextCursor
	}
	if pages < 2 {
		t.Fatalf("expected >=2 pages for 24 MiB response under 16 MiB budget, got %d", pages)
	}
	if len(seen) != totalKeys {
		t.Fatalf("collected %d unique keys across %d pages, want %d", len(seen), pages, totalKeys)
	}
}
