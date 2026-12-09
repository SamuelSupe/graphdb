package raft

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/coord"
)

func benchDataDir(b *testing.B) string {
	b.Helper()
	// Allow running durable Raft benchmarks on a real block filesystem (e.g. btrfs/ext4)
	// via GRAPHDB_BENCH_DIR so fsync/fdatasync reflects production disk barriers.
	if root := os.Getenv("GRAPHDB_BENCH_DIR"); root != "" {
		_ = os.MkdirAll(root, 0o755)
		dir, err := os.MkdirTemp(root, "raft-bench-*")
		if err != nil {
			b.Fatalf("MkdirTemp: %v", err)
		}
		b.Cleanup(func() { _ = os.RemoveAll(dir) })
		return dir
	}
	return b.TempDir()
}

func openBenchClusterSim(b *testing.B, durable bool) (leader *Store, cleanup func()) {
	b.Helper()
	netw := newSimNetwork()
	peers := []Peer{
		{ID: "n1", Endpoint: "http://n1:9090"},
		{ID: "n2", Endpoint: "http://n2:9090"},
		{ID: "n3", Endpoint: "http://n3:9090"},
	}
	stores := make([]*Store, 3)
	for i, p := range peers {
		dir := ""
		if durable {
			dir = benchDataDir(b)
		}
		st, err := OpenStore(StoreConfig{
			NodeID:            p.ID,
			Peers:             peers,
			DataDir:           dir,
			Transport:         &simPeerTransport{fromID: p.ID, net: netw},
			HeartbeatInterval: 40 * time.Millisecond,
			ElectionMin:       200 * time.Millisecond,
			ElectionMax:       400 * time.Millisecond,
			SnapshotThreshold: 1 << 20,
			SweepInterval:     time.Hour,
		})
		if err != nil {
			b.Fatalf("OpenStore %s: %v", p.ID, err)
		}
		stores[i] = st
		netw.register(p.ID, st)
	}
	cleanup = func() {
		for _, p := range peers {
			netw.unregister(p.ID)
		}
		for _, st := range stores {
			_ = st.Close()
		}
	}
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		for _, st := range stores {
			if st.Node().IsLeader() {
				ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
				err := st.Node().ReadIndex(ctx)
				cancel()
				if err == nil {
					return st, cleanup
				}
			}
		}
		time.Sleep(15 * time.Millisecond)
	}
	cleanup()
	b.Fatal("timed out waiting for Raft leader")
	return nil, nil
}

func openBenchClusterHTTP(b *testing.B, durable bool) (leader *Store, cleanup func()) {
	b.Helper()
	lns := make([]net.Listener, 3)
	peers := make([]Peer, 3)
	for i := range 3 {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			b.Fatalf("listen %d: %v", i, err)
		}
		lns[i] = ln
		peers[i] = Peer{ID: fmt.Sprintf("h%d", i+1), Endpoint: "http://" + ln.Addr().String()}
	}
	stores := make([]*Store, 3)
	srvs := make([]*http.Server, 3)
	for i, p := range peers {
		dir := ""
		if durable {
			dir = benchDataDir(b)
		}
		st, err := OpenStore(StoreConfig{
			NodeID:            p.ID,
			Peers:             peers,
			DataDir:           dir,
			HeartbeatInterval: 40 * time.Millisecond,
			ElectionMin:       200 * time.Millisecond,
			ElectionMax:       400 * time.Millisecond,
			SnapshotThreshold: 1 << 20,
			SweepInterval:     time.Hour,
		})
		if err != nil {
			b.Fatalf("OpenStore %s: %v", p.ID, err)
		}
		mux := http.NewServeMux()
		RegisterHandlers(mux, st, "")
		var protos http.Protocols
		protos.SetHTTP1(true)
		protos.SetUnencryptedHTTP2(true)
		srv := &http.Server{Handler: mux, Protocols: &protos}
		go func(l net.Listener, s *http.Server) { _ = s.Serve(l) }(lns[i], srv)
		stores[i] = st
		srvs[i] = srv
	}
	cleanup = func() {
		for i := range 3 {
			_ = srvs[i].Close()
			_ = stores[i].Close()
		}
	}
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		for _, st := range stores {
			if st.Node().IsLeader() {
				ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
				err := st.Node().ReadIndex(ctx)
				cancel()
				if err == nil {
					return st, cleanup
				}
			}
		}
		time.Sleep(15 * time.Millisecond)
	}
	cleanup()
	b.Fatal("timed out waiting for HTTP Raft leader")
	return nil, nil
}

func BenchmarkRaft3NodeRealDiskCAS_Parallel(b *testing.B) {
	leader, cleanup := openBenchClusterSim(b, true)
	defer cleanup()
	ctx := context.Background()
	val := []byte(`{"manifest":"v1","entries":128}`)
	var seq atomic.Uint64
	b.SetParallelism(4)
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			k := fmt.Sprintf("/kv/bench/k-%d", seq.Add(1)&255)
			if _, err := leader.CompareAndSwap(ctx, k, val, 0, coord.CASCondition{}); err != nil {
				b.Error(err)
				return
			}
		}
	})
}

func BenchmarkRaft3NodeHTTPRealDiskCAS_Parallel(b *testing.B) {
	leader, cleanup := openBenchClusterHTTP(b, true)
	defer cleanup()
	ctx := context.Background()
	val := []byte(`{"manifest":"v1","entries":128}`)
	var seq atomic.Uint64
	b.SetParallelism(4)
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			k := fmt.Sprintf("/kv/bench/k-%d", seq.Add(1)&255)
			if _, err := leader.CompareAndSwap(ctx, k, val, 0, coord.CASCondition{}); err != nil {
				b.Error(err)
				return
			}
		}
	})
}

func BenchmarkRaft3NodeSimReadIndex_Parallel(b *testing.B) {
	leader, cleanup := openBenchClusterSim(b, false)
	defer cleanup()
	ctx := context.Background()
	if _, err := leader.CompareAndSwap(ctx, "/kv/bench/hot", []byte("manifest-v1"), 0, coord.CASCondition{}); err != nil {
		b.Fatalf("seed: %v", err)
	}
	b.SetParallelism(4)
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := leader.Get(ctx, "/kv/bench/hot"); err != nil {
				b.Error(err)
				return
			}
		}
	})
}

func BenchmarkRaft3NodeHTTPReadIndex_Parallel(b *testing.B) {
	leader, cleanup := openBenchClusterHTTP(b, false)
	defer cleanup()
	ctx := context.Background()
	if _, err := leader.CompareAndSwap(ctx, "/kv/bench/hot", []byte("manifest-v1"), 0, coord.CASCondition{}); err != nil {
		b.Fatalf("seed: %v", err)
	}
	b.SetParallelism(4)
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := leader.Get(ctx, "/kv/bench/hot"); err != nil {
				b.Error(err)
				return
			}
		}
	})
}
