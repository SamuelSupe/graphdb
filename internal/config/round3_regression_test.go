package config

import (
	"strings"
	"testing"
)

func TestLoadRaftConfigRejectsInvalidClusterIDAndCanonicalDuplicatePeers(t *testing.T) {
	setBase := func(t *testing.T) {
		t.Helper()
		t.Setenv("GRAPHDB_RAFT_ENABLED", "true")
		t.Setenv("GRAPHDB_RAFT_NODE_ID", "1")
		t.Setenv("GRAPHDB_RAFT_CLUSTER_ID", "cluster-a")
		t.Setenv("GRAPHDB_RAFT_ADDR", "127.0.0.1:9001")
		t.Setenv("GRAPHDB_RAFT_TOKEN", strings.Repeat("a", 32))
		t.Setenv("GRAPHDB_RAFT_PEERS", `{"1":"http://127.0.0.1:9001","2":"http://127.0.0.1:9002","3":"http://127.0.0.1:9003"}`)
	}

	for _, badCluster := range []string{".", "..", strings.Repeat("x", 129)} {
		t.Run("cluster_"+badCluster[:min(len(badCluster), 8)], func(t *testing.T) {
			setBase(t)
			t.Setenv("GRAPHDB_RAFT_CLUSTER_ID", badCluster)
			if _, err := loadRaftConfig(t.TempDir()); err == nil {
				t.Fatalf("expected error for invalid cluster ID %q", badCluster)
			}
		})
	}

	t.Run("canonical_duplicate_peers", func(t *testing.T) {
		setBase(t)
		t.Setenv("GRAPHDB_RAFT_PEERS", `{"1":"http://Node-A:9001","2":"http://node-a:9001/","3":"http://127.0.0.1:9003"}`)
		if _, err := loadRaftConfig(t.TempDir()); err == nil {
			t.Fatal("expected duplicate canonical peer origins to be rejected")
		}
	})
}
