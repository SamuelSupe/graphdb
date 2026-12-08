package ha

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v2/internal/graph"
	"github.com/SamuelSupe/graphdb/v2/internal/replication"
	"github.com/SamuelSupe/graphdb/v2/internal/storage/codec"
)

func TestHAProtocol4ReplicatesTupleIdentityAcrossRestart(t *testing.T) {
	group := newTestCluster(t, false)
	for i := range group.nodes {
		group.stop(i)
	}
	for i := range group.nodes {
		group.nodes[i].cfg.Raft.Protocol = 4
		group.start(i)
	}
	leader := group.leader(-1)
	group.mustRequest(leader, "POST", "/v1/commits", `{"mutations":{"upsert_entities":[{"id":"first","kind":"host","source":"alpha|external_id=beta","external_id":"gamma"},{"id":"second","kind":"host","source":"alpha","external_id":"beta|external_id=gamma"}]}}`, http.StatusOK)
	checkpoint, err := group.nodes[leader].files.ReplicationCheckpoint()
	if err != nil {
		t.Fatal(err)
	}
	for i := range group.nodes {
		group.waitApplied(i, checkpoint.Index)
		g, _, err := group.nodes[i].store.Load(context.Background(), "tenant-a")
		if err != nil {
			t.Fatal(err)
		}
		if g.Entities.Len() != 2 {
			t.Fatalf("replica %d entities=%d", i, g.Entities.Len())
		}
	}
	for i := range group.nodes {
		group.stop(i)
	}
	for i := range group.nodes {
		// The durable protocol floor must survive a stale deployment default.
		group.nodes[i].cfg.Raft.Protocol = 1
		group.start(i)
	}
	leader = group.leader(-1)
	group.mustRequest(leader, "POST", "/v1/commits", `{"mutations":{"upsert_entities":[{"id":"third","kind":"host","source":"alpha","external_id":"new"}]}}`, http.StatusOK)
	checkpoint, err = group.nodes[leader].files.ReplicationCheckpoint()
	if err != nil {
		t.Fatal(err)
	}
	for i := range group.nodes {
		group.waitApplied(i, checkpoint.Index)
		if group.nodes[i].cluster.Node.Status()["protocol_version"] != 4 {
			t.Fatal("protocol 4 was downgraded on restart")
		}
		g, _, err := group.nodes[i].store.Load(context.Background(), "tenant-a")
		if err != nil {
			t.Fatal(err)
		}
		if g.Entities.Len() != 3 {
			t.Fatalf("restarted replica %d entities=%d", i, g.Entities.Len())
		}
	}
}

func TestHARollingDrainPreservesReadWriteService(t *testing.T) {
	group := newTestCluster(t, false)
	leader := group.leader(-1)
	group.mustRequest(leader, "POST", "/v1/tenants", `{"tenant_id":"tenant-a"}`, http.StatusOK)
	group.mustRequest(leader, "POST", "/v1/commits", `{"mutations":{"upsert_entities":[{"id":"host:initial","kind":"host"}]}}`, http.StatusOK)
	checkpoint, _ := group.nodes[leader].files.ReplicationCheckpoint()
	for i := range group.nodes {
		group.waitApplied(i, checkpoint.Index)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	// The gateway can still send a request to the old leader while its health
	// check changes. These requests must wait for handoff, then reach the leader.
	var writers sync.WaitGroup
	failures := make(chan string, 100)
	for worker := 0; worker < 2; worker++ {
		writers.Add(1)
		go func(worker int) {
			defer writers.Done()
			for i := 0; i < 12; i++ {
				body := fmt.Sprintf(`{"mutations":{"upsert_entities":[{"id":"host:%d:%d","kind":"host"}]}}`, worker, i)
				response := group.request(leader, "POST", "/v1/commits", body, 20*time.Second)
				if response.Code != http.StatusOK {
					failures <- fmt.Sprint(response.Code, ": ", response.Body.String())
				}
				response = group.request(leader, "GET", "/v1/entities/host:initial", "", 20*time.Second)
				if response.Code != http.StatusOK {
					failures <- fmt.Sprint(response.Code, ": ", response.Body.String())
				}
			}
		}(worker)
	}
	if err := group.nodes[leader].cluster.Node.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	if !group.nodes[leader].cluster.Node.Draining() || group.nodes[leader].cluster.Node.LeaderID() == uint64(leader+1) {
		t.Fatal("drain did not hand off leadership")
	}
	group.mustRequest(leader, "GET", "/v1/readiness", "", http.StatusServiceUnavailable)
	writers.Wait()
	close(failures)
	for failure := range failures {
		t.Error(failure)
	}
	newLeader := group.leader(-1)
	if got := group.manifest(newLeader).Version; got != 25 {
		t.Fatalf("writes were lost or duplicated: version %d, want 25", got)
	}
	group.stop(leader)
	group.mustRequest(newLeader, "POST", "/v1/commits", `{"mutations":{"upsert_entities":[{"id":"host:during-restart","kind":"host"}]}}`, http.StatusOK)
	group.start(leader)
	checkpoint, _ = group.nodes[newLeader].files.ReplicationCheckpoint()
	group.waitApplied(leader, checkpoint.Index)
	if group.nodes[leader].cluster.Node.Draining() {
		t.Fatal("restart retained process-local draining state")
	}
	group.mustRequest(leader, "GET", "/v1/entities/host:during-restart", "", http.StatusOK)

	other := (newLeader + 1) % 3
	group.nodes[other].blocked.Store(true)
	defer group.nodes[other].blocked.Store(false)
	if err := group.nodes[newLeader].cluster.Node.Drain(ctx); err == nil {
		t.Fatal("drain accepted an unavailable voting peer")
	}
	if group.nodes[newLeader].cluster.Node.Draining() {
		t.Fatal("failed preflight removed a healthy leader from service")
	}
}

func TestHADrainWaitsForCommittedProposal(t *testing.T) {
	entered, release := make(chan struct{}, 1), make(chan struct{})
	group := newTestCluster(t, false, func(app *Application, next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/v1/commits" && app.Store.InstanceID != "" {
				select {
				case entered <- struct{}{}:
				default:
				}
				<-release
			}
			next.ServeHTTP(w, r)
		})
	})
	leader := group.leader(-1)
	group.mustRequest(leader, "POST", "/v1/tenants", `{"tenant_id":"tenant-a"}`, http.StatusOK)
	response := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		response <- group.request(leader, "POST", "/v1/commits", `{"mutations":{"upsert_entities":[{"id":"host:held","kind":"host"}]}}`)
	}()
	<-entered
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	err := group.nodes[leader].cluster.Node.Drain(ctx)
	cancel()
	if err == nil {
		t.Error("drain succeeded before an in-flight proposal completed")
	}
	close(release)
	if result := <-response; result.Code != http.StatusOK {
		t.Fatalf("drain interrupted confirmed write: %d %s", result.Code, result.Body.String())
	}
	group.mustRequest(leader, "GET", "/v1/entities/host:held", "", http.StatusOK)

	request := httptest.NewRequest("POST", "/raft/message", bytes.NewReader(nil))
	request.Header.Set("Authorization", "Bearer "+group.nodes[leader].cfg.Raft.Token)
	request.Header.Set("X-Raft-Cluster", group.nodes[leader].cfg.Raft.ClusterID)
	for _, protocol := range []string{"", strconv.Itoa(replication.MaxProtocolVersion + 1)} {
		request.Header.Set("X-GraphDB-Raft-Protocol", protocol)
		w := httptest.NewRecorder()
		group.nodes[leader].cluster.PrivateHandler().ServeHTTP(w, request)
		if w.Code != http.StatusUpgradeRequired {
			t.Fatalf("unqualified protocol %q accepted: %d", protocol, w.Code)
		}
	}
}

func TestHADrainRequiresFreshReplicationOnRemainingVoters(t *testing.T) {
	group := newTestCluster(t, false)
	leader := group.leader(-1)
	group.mustRequest(leader, "POST", "/v1/tenants", `{"tenant_id":"tenant-a"}`, http.StatusOK)
	checkpoint, _ := group.nodes[leader].files.ReplicationCheckpoint()
	for i := range group.nodes {
		group.waitApplied(i, checkpoint.Index)
	}
	draining, broken := (leader+1)%3, (leader+2)%3
	// Health HTTP remains reachable and all checkpoints initially match. The
	// leader's only working replication peer is the node about to be stopped.
	group.nodes[broken].blockedMessages.Store(true)
	defer group.nodes[broken].blockedMessages.Store(false)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := group.nodes[draining].cluster.Node.Drain(ctx); err == nil {
		t.Fatal("drain would leave a leader with no working replication peer")
	}
	if group.nodes[draining].cluster.Node.Draining() {
		t.Fatal("unsafe drain removed the only healthy voting peer")
	}
}

func TestDrainedReplicaHandsOffAfterLeaderLoss(t *testing.T) {
	group := newTestCluster(t, false)
	drained := group.leader(-1)
	group.mustRequest(drained, "POST", "/v1/tenants", `{"tenant_id":"tenant-a"}`, http.StatusOK)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := group.nodes[drained].cluster.Node.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	leader := group.leader(drained)
	group.stop(leader)
	replacement := group.leader(leader)
	if replacement == drained {
		t.Fatal("drained replica became leader")
	}
	group.mustRequest(replacement, "POST", "/v1/commits", `{"mutations":{"upsert_entities":[{"id":"host:after-drain","kind":"host"}]}}`, http.StatusOK)
	group.mustRequest(drained, "GET", "/v1/entities/host:after-drain", "", http.StatusOK)
}

func TestHAProtocol15TagsCommitMergeSemantics(t *testing.T) {
	group := newTestCluster(t, false)
	for i := range group.nodes {
		group.stop(i)
	}
	for i := range group.nodes {
		group.nodes[i].cfg.Raft.Protocol = 14
		group.start(i)
	}
	leader := group.leader(-1)
	group.mustRequest(leader, "POST", "/v1/commits", `{"mutations":{"upsert_entities":[{"id":"host:p14","kind":"host"}]}}`, http.StatusOK)
	checkpoint, err := group.nodes[leader].files.ReplicationCheckpoint()
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	for i := range group.nodes {
		group.waitApplied(i, checkpoint.Index)
		manifest, err := group.nodes[i].store.CurrentManifest(ctx, "tenant-a")
		if err != nil {
			t.Fatal(err)
		}
		data, err := group.nodes[i].store.Objects.Get(ctx, manifest.CommitKeys[len(manifest.CommitKeys)-1])
		if err != nil {
			t.Fatal(err)
		}
		commit, err := codec.DecodeCommit(ctx, data)
		if err != nil {
			t.Fatal(err)
		}
		if commit.MergeSemantics != 0 {
			t.Fatalf("replica %d protocol 14 commit MergeSemantics=%d, want 0", i, commit.MergeSemantics)
		}
	}

	for i := range group.nodes {
		group.stop(i)
	}
	for i := range group.nodes {
		group.nodes[i].cfg.Raft.Protocol = mergeSemanticsProtocol
		group.start(i)
	}
	leader = group.leader(-1)
	group.mustRequest(leader, "POST", "/v1/commits", `{"mutations":{"upsert_entities":[{"id":"host:p15","kind":"host"}]}}`, http.StatusOK)
	checkpoint, err = group.nodes[leader].files.ReplicationCheckpoint()
	if err != nil {
		t.Fatal(err)
	}
	for i := range group.nodes {
		group.waitApplied(i, checkpoint.Index)
		manifest, err := group.nodes[i].store.CurrentManifest(ctx, "tenant-a")
		if err != nil {
			t.Fatal(err)
		}
		data, err := group.nodes[i].store.Objects.Get(ctx, manifest.CommitKeys[len(manifest.CommitKeys)-1])
		if err != nil {
			t.Fatal(err)
		}
		commit, err := codec.DecodeCommit(ctx, data)
		if err != nil {
			t.Fatal(err)
		}
		if commit.MergeSemantics != graph.MergeSemanticsV1 {
			t.Fatalf("replica %d protocol 15 commit MergeSemantics=%d, want %d", i, commit.MergeSemantics, graph.MergeSemanticsV1)
		}
	}
}
