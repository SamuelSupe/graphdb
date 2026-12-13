package rpc

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/SamuelSupe/graphdb/v3/internal/coord"
)

// TestProp_Round7_RPCStatsBackwardCompatWithoutClusterID verifies P1-R7-4:
// Client.Stats uses rd.Pos < len(rd.B) (NOT len(rd.B) > 0) before decoding the
// optional trailing ClusterID field, so a v3.0.1 client talking to a v3.0.0
// coordinator (which omits ClusterID) decodes all fields cleanly without EOF.
func TestProp_Round7_RPCStatsBackwardCompatWithoutClusterID(t *testing.T) {
	ctx := context.Background()
	var includeClusterID atomic.Bool

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var out coord.BinWriter
		out.U8(errOK)
		out.U64(42)      // Revision
		out.U32(10)      // KeyCount
		out.U32(2)       // ActiveLeases
		out.U32(3)       // TrackedEpochs
		out.U32(1)       // ActiveWatchers
		out.U64(99)      // CASTotal
		out.U64(4)       // CASConflicts
		out.U64(50)      // FsyncTotal
		out.Str("local") // StorageMode
		if includeClusterID.Load() {
			out.Str("cluster-r7")
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		_, _ = w.Write(out.B)
	}))
	defer ts.Close()

	cli, err := NewClient(ClientConfig{Endpoints: []string{ts.URL}})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer cli.Close()

	// 1. Legacy v3.0.0 payload without trailing ClusterID must succeed cleanly.
	includeClusterID.Store(false)
	st, err := cli.Stats(ctx)
	if err != nil {
		t.Fatalf("Client.Stats against v3.0.0 payload failed: %v", err)
	}
	if st.Revision != 42 || st.KeyCount != 10 || st.ActiveLeases != 2 || st.TrackedEpochs != 3 ||
		st.ActiveWatchers != 1 || st.CASTotal != 99 || st.CASConflicts != 4 || st.FsyncTotal != 50 ||
		st.StorageMode != "local" || st.ClusterID != "" {
		t.Fatalf("unexpected v3.0.0 Stats decoded: %+v", st)
	}

	// 2. Modern v3.0.1 payload with trailing ClusterID must decode ClusterID.
	includeClusterID.Store(true)
	st2, err := cli.Stats(ctx)
	if err != nil {
		t.Fatalf("Client.Stats against v3.0.1 payload failed: %v", err)
	}
	if st2.ClusterID != "cluster-r7" || st2.Revision != 42 {
		t.Fatalf("unexpected v3.0.1 Stats decoded: %+v", st2)
	}
}
