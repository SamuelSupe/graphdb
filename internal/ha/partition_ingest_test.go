package ha

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v2/internal/graph"
	"github.com/SamuelSupe/graphdb/v2/internal/partition"
	"github.com/SamuelSupe/graphdb/v2/internal/replication"
	"github.com/SamuelSupe/graphdb/v2/internal/sharding"
	"github.com/SamuelSupe/graphdb/v2/internal/storage"
)

func TestHAPartitionIngestDurableQueueAndLeaderRecovery(t *testing.T) {
	for _, protocol := range []int{partition.IngestProtocol, partition.CompactIngestProtocol, partition.BatchProtocol} {
		t.Run(fmt.Sprint(protocol), func(t *testing.T) { testHAPartitionIngestRecovery(t, protocol) })
	}
}

func TestHAPartitionIngestHandoffLeaderRecovery(t *testing.T) {
	for _, mode := range []string{"durable_successor", "stale_successor", "snapshot_over_budget"} {
		t.Run(mode, func(t *testing.T) { testHAPartitionIngestHandoff(t, mode) })
	}
}

func testHAPartitionIngestHandoff(t *testing.T, mode string) {
	a, _, _, router, call := newTestPartitionedGraph(t, true, partition.BalancedLeafProtocol)
	call(http.MethodPost, "/v1/commits", "big", partition.CommitRequest{Mutations: graph.Mutations{
		UpsertCITypes: []graph.CIType{{Name: "host"}},
	}}, http.StatusOK)
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	begin, allowBegin := context.WithCancel(ctx)
	defer allowBegin()
	handoff := make(chan partition.Action, 1)
	var limitSnapshot sync.Once
	hook := func(w http.ResponseWriter, r *http.Request, cluster *Cluster, action partition.Action) bool {
		if action.Operation == "begin" && action.Purpose == "ingest" {
			// Hold the first begin while the next acceptance becomes durable.
			select {
			case <-begin.Done():
			case <-r.Context().Done():
				return true
			}
		}
		if action.NextIngest == nil {
			return false
		}
		if mode == "snapshot_over_budget" {
			limitSnapshot.Do(func() {
				g, err := cluster.App.graphDescriptor(r.Context(), action.Tenant)
				if err != nil {
					t.Error(err)
					return
				}
				for id, placement := range g.Partitions {
					if placement.Group == cluster.App.ShardID {
						probe := partition.Action{Operation: "reserve", Tenant: g.Tenant, Generation: g.Generation, Partition: uint8(id), Epoch: placement.Epoch}
						if err := exceedPartitionSnapshotBudget(r.Context(), a, cluster, probe, 16<<10); err != nil {
							t.Error(err)
						}
						break
					}
				}
			})
		}
		if mode == "stale_successor" {
			action.NextIngest.BaseVersion--
			body, err := json.Marshal(action)
			if err != nil {
				t.Error(err)
				return true
			}
			r.Body = io.NopCloser(bytes.NewReader(body))
		}
		rec := httptest.NewRecorder()
		cluster.PrivateHandler().ServeHTTP(rec, r)
		if rec.Code != http.StatusOK {
			http.Error(w, rec.Body.String(), rec.Code)
			return true
		}
		// Lose the response after application. This driver cannot process the
		// successor before the test stops its leader.
		select {
		case handoff <- action:
		default:
		}
		<-r.Context().Done()
		return true
	}
	for _, node := range a.nodes {
		node.graphAction.Store(&hook)
	}
	path := "/v1/ingest/batches"
	firstVersion, secondVersion := int64(1), int64(2)
	first := storage.IngestRequest{Source: "agent", CollectorID: "collector", BatchID: "first", IdempotencyKey: "first-key",
		ExpectedVersion: &firstVersion, Items: []storage.IngestItem{{Entity: &graph.Entity{ID: "first", Kind: "host"}}}}
	second := storage.IngestRequest{Source: "agent", CollectorID: "collector", BatchID: "second", IdempotencyKey: "second-key",
		ExpectedVersion: &secondVersion, Items: []storage.IngestItem{{Entity: &graph.Entity{ID: "second", Kind: "host"}}}}
	type acceptance struct {
		AcceptedLSN uint64 `json:"accepted_lsn"`
		StatusURL   string `json:"status_url"`
	}
	accept := func(request storage.IngestRequest) acceptance {
		t.Helper()
		response := call(http.MethodPost, path, "big", request, http.StatusAccepted)
		var status acceptance
		if err := json.Unmarshal(response.Body.Bytes(), &status); err != nil || status.AcceptedLSN == 0 || status.StatusURL == "" {
			t.Fatalf("invalid acceptance: %s %v", response.Body.String(), err)
		}
		return status
	}
	firstAccepted, secondAccepted := accept(first), accept(second)
	// Recover both protocol-11 acceptances from the existing directories.
	for i := range a.nodes {
		a.stop(i)
	}
	for i, node := range a.nodes {
		node.cfg.Raft.Protocol = partition.IngestHandoffProtocol
		if mode == "snapshot_over_budget" {
			node.cfg.Raft.SnapshotEntries = 4
		}
		a.start(i)
	}
	a.leader(-1)
	allowBegin()
	var action partition.Action
	select {
	case action = <-handoff:
	case <-ctx.Done():
		t.Fatal("the two queued batches did not use a combined Raft entry")
	}
	leader := a.leader(-1)
	app := a.nodes[leader].cluster.App
	g, err := app.graphDescriptor(ctx, "big")
	if err != nil || g.Version != 2 {
		t.Fatalf("handoff changed the published graph version: %d %v", g.Version, err)
	}
	if mode != "durable_successor" {
		if g.Active != nil {
			t.Fatalf("successor became active in %s: %+v", mode, g.Active)
		}
	} else if g.Active == nil || g.Active.ID != action.NextIngest.Txn ||
		g.Active.State != "preparing" || g.Active.Sequence != action.Sequence+1 {
		t.Fatalf("successor not established by the completion: %+v", g.Active)
	}
	readStatus := func(acceptance acceptance) storage.IngestBatchStatus {
		t.Helper()
		response := call(http.MethodGet, acceptance.StatusURL, "big", nil, http.StatusOK)
		var status storage.IngestBatchStatus
		if err := json.Unmarshal(response.Body.Bytes(), &status); err != nil || status.AcceptedLSN != acceptance.AcceptedLSN {
			t.Fatalf("acceptance identity changed: %s %v", response.Body.String(), err)
		}
		return status
	}
	if status := readStatus(firstAccepted); status.State != "committed" || status.Result == nil || status.Result.Version != 2 {
		t.Fatalf("predecessor did not become terminal with handoff: %+v", status)
	}
	if mode == "snapshot_over_budget" {
		if status := readStatus(secondAccepted); status.State != "accepted" || status.Result != nil {
			t.Fatalf("snapshot gate did not leave the successor queued: %+v", status)
		}
		for _, node := range a.nodes {
			app := node.cluster.App
			app.mu.Lock()
			app.MaxSnapshotBytes = node.cfg.Raft.MaxSnapshotBytes
			app.mu.Unlock()
		}
	}
	a.stop(leader)
	a.leader(leader)
	for {
		status := readStatus(secondAccepted)
		if status.Result != nil {
			if status.State != "committed" || status.Result.Version != 3 || status.Result.Applied != 1 {
				t.Fatalf("successor did not recover exactly once: %+v", status)
			}
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("new leader stranded the successor")
		case <-time.After(20 * time.Millisecond):
		}
	}
	a.start(leader)
	first.BatchID = "alias-first"
	second.BatchID = "alias-second"
	if replay := accept(first); replay.AcceptedLSN != firstAccepted.AcceptedLSN || replay.StatusURL != firstAccepted.StatusURL {
		t.Fatalf("predecessor retry created a new acceptance: %+v", replay)
	}
	if replay := accept(second); replay.AcceptedLSN != secondAccepted.AcceptedLSN || replay.StatusURL != secondAccepted.StatusURL {
		t.Fatalf("successor retry created a new acceptance: %+v", replay)
	}
	home := partition.Group{ID: "a", ClusterID: a.nodes[0].cfg.Raft.ClusterID, Peers: a.nodes[0].cfg.Raft.Peers}
	remote := sharding.GraphRemote{Client: router.Client}
	if err := remote.Action(ctx, home, action, nil); !errors.Is(err, storage.ErrConflict) {
		t.Fatalf("stale completion should not restart either batch: %v", err)
	}
	g, err = remote.Describe(ctx, home, "big")
	if err != nil || g.Version != 3 || g.Active != nil {
		t.Fatalf("retry changed the graph: version=%d active=%+v error=%v", g.Version, g.Active, err)
	}
}

func TestHAPartitionReceiptExpiryAfterLeaderChange(t *testing.T) {
	a, _, catalog, router, call := newTestPartitionedGraph(t, true, replication.MaxProtocolVersion)
	for i := range a.nodes {
		a.stop(i)
	}
	const retention = 4 * time.Second
	for i, replica := range a.nodes {
		replica.cfg.PartitionIngestReceiptRetention = retention
		a.start(i)
	}
	a.leader(-1)
	call(http.MethodPost, "/v1/commits", "big", partition.CommitRequest{Mutations: graph.Mutations{UpsertCITypes: []graph.CIType{{Name: "host"}}}}, http.StatusOK)
	request := storage.IngestRequest{Source: "agent", CollectorID: "collector", BatchID: "terminal", IdempotencyKey: "stable",
		Items: []storage.IngestItem{{Entity: &graph.Entity{ID: "expiring-receipt", Kind: "host"}}}}
	accept := func() (uint64, string) {
		t.Helper()
		response := call(http.MethodPost, "/v1/ingest/batches", "big", request, http.StatusAccepted)
		var accepted struct {
			LSN uint64 `json:"accepted_lsn"`
			URL string `json:"status_url"`
		}
		if err := json.Unmarshal(response.Body.Bytes(), &accepted); err != nil || accepted.LSN == 0 || !strings.Contains(accepted.URL, "accepted_lsn=") {
			t.Fatalf("expected an acceptance-qualified status URL: %s %v", response.Body.String(), err)
		}
		return accepted.LSN, accepted.URL
	}
	pos, url := accept()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	wait := func() {
		t.Helper()
		select {
		case <-ctx.Done():
			t.Fatal("receipt did not reach the expected lifecycle state")
		case <-time.After(50 * time.Millisecond):
		}
	}
	for {
		response := call(http.MethodGet, url, "big", nil, http.StatusOK)
		var status storage.IngestBatchStatus
		if err := json.Unmarshal(response.Body.Bytes(), &status); err != nil {
			t.Fatal(err)
		}
		if status.State == "committed" {
			if status.ReceiptExpiresAt == nil || status.FinishedAt.IsZero() || status.ReceiptExpiresAt.Sub(status.FinishedAt) != retention {
				t.Fatalf("expected expiry to be based on terminal time: %s", response.Body.String())
			}
			break
		}
		wait()
	}
	leader := a.leader(-1)
	a.stop(leader)
	a.leader(leader)
	for {
		r := httptest.NewRequest(http.MethodGet, url, nil).WithContext(ctx)
		r.Header.Set("Authorization", "Bearer "+catalog.nodes[0].cfg.Raft.Token)
		r.Header.Set("X-Tenant-ID", "big")
		response := httptest.NewRecorder()
		router.ServeHTTP(response, r)
		if response.Code == http.StatusNotFound {
			break
		}
		if response.Code != http.StatusOK && response.Code < 500 {
			t.Fatalf("unexpected status during failover: %d %s", response.Code, response.Body.String())
		}
		wait()
	}
	if reused, nextURL := accept(); reused <= pos || nextURL == url {
		t.Fatalf("expired batch and alias were not reusable: old=%d new=%d", pos, reused)
	}
	call(http.MethodGet, url, "big", nil, http.StatusNotFound)
}

func TestPartitionReceiptExpiryFencesReusedAcceptance(t *testing.T) {
	ctx := context.Background()
	open := func() *Application {
		t.Helper()
		files, err := storage.OpenFileStore(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { files.Close() })
		return &Application{Files: files, Store: storage.NewTenantStore(files, "graphdb"), ShardID: "a", MaxSnapshotBytes: 64 << 20}
	}
	app := open()
	finished := time.Date(2026, time.November, 11, 1, 0, 0, 0, time.UTC)
	const ttl = time.Hour
	request := storage.IngestRequest{Source: "agent", CollectorID: "collector", BatchID: "terminal", IdempotencyKey: "stable"}
	key := app.ingestKey("big", request.Source, request.CollectorID, request.BatchID, 2)
	pendingRequest := request
	pendingRequest.BatchID, pendingRequest.IdempotencyKey = "pending", "pending"
	pendingKey := app.ingestKey("big", pendingRequest.Source, pendingRequest.CollectorID, pendingRequest.BatchID, 2)
	seed := func(index uint64, id string, seed func(context.Context) error) {
		t.Helper()
		if _, err := app.Files.ApplyReplicated(ctx, index, id, finished, func(ctx context.Context) ([]byte, error) {
			return nil, seed(ctx)
		}); err != nil {
			t.Fatal(err)
		}
	}
	terminal := acceptedRequest{Partitioned: true, Tenant: "big", Generation: 2, Index: 1, State: "committed", Request: request,
		AcceptedAt: finished.Add(-2 * ttl), FinishedAt: finished, ReceiptRetention: ttl, Result: &storage.IngestResult{BatchID: request.BatchID}}
	pending := acceptedRequest{Partitioned: true, Tenant: "big", Generation: 2, Index: 2, State: "accepted", Request: pendingRequest,
		AcceptedAt: terminal.AcceptedAt, ReceiptRetention: ttl}
	seed(1, "terminal", func(ctx context.Context) error {
		if err := app.saveAccepted(ctx, key, terminal); err != nil {
			return err
		}
		return app.saveIngestAlias(ctx, terminal, key)
	})
	seed(2, "pending", func(ctx context.Context) error { return app.saveAccepted(ctx, pendingKey, pending) })
	restore := func(index uint64, want ...expiringPartitionReceipt) {
		t.Helper()
		snapshot, err := app.Snapshot(ctx)
		if err != nil {
			t.Fatal(err)
		}
		app = open()
		local, err := openPartitionReceiptExpiryIndex(t.TempDir(), app.managedReceiptPrefix())
		if err != nil {
			t.Fatal(err)
		}
		defer local.db.Close()
		cluster := &Cluster{App: app}
		if next, err := cluster.indexedPartitionReceiptExpiryStep(ctx, local, ""); err != nil || next != "" {
			t.Fatalf("index on empty replica: %q %v", next, err)
		}
		unlisten := app.Files.OnChange(local.changed)
		defer unlisten()
		if err := app.Restore(ctx, index, snapshot); err != nil {
			t.Fatal(err)
		}
		changes, overflow, more := local.takeChanges()
		if overflow || more {
			t.Fatal("unexpected backlog from small snapshot")
		}
		if err := local.refresh(ctx, app.Files, changes); err != nil {
			t.Fatal(err)
		}
		due, err := local.due(terminal.receiptExpiresAt())
		if err != nil || !slices.Equal(due, want) {
			t.Fatalf("receipts indexed after snapshot at %d: %v %v, want %v", index, due, err, want)
		}
	}
	restore(2, expiringPartitionReceipt{Key: app.managedReceiptKey(key), Index: terminal.Index})
	apply := func(index uint64, cmd command, status int) {
		t.Helper()
		encoded, _ := json.Marshal(cmd)
		data, err := app.Apply(ctx, index, encoded)
		var result httpResult
		if err != nil || json.Unmarshal(data, &result) != nil || result.Status != status {
			t.Fatalf("%s at index %d: %s %v", cmd.Kind, index, data, err)
		}
	}
	candidates, _ := json.Marshal([]expiringPartitionReceipt{{Key: app.managedReceiptKey(key), Index: 1}, {Key: app.managedReceiptKey(pendingKey), Index: 2}})
	expiry := terminal.receiptExpiresAt()
	apply(3, command{ID: "before", At: expiry.Add(-time.Nanosecond), Kind: "partition_ingest_expire", Body: candidates}, http.StatusOK)
	if record, err := app.accepted(ctx, key); err != nil || record.Index != 1 {
		t.Fatalf("retained receipt missing from restored snapshot: %v", err)
	}
	apply(4, command{ID: "due", At: expiry, Kind: "partition_ingest_expire", Body: candidates}, http.StatusOK)
	restore(4)
	if _, err := app.accepted(ctx, key); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("expired receipt survived cleanup and restore: %v", err)
	}
	if _, found, err := app.ingestAlias(ctx, "big", 2, request); err != nil || found {
		t.Fatalf("expired alias survived cleanup and restore: %v %v", found, err)
	}
	if record, err := app.accepted(ctx, pendingKey); err != nil || record.Index != 2 || record.State != "accepted" {
		t.Fatalf("expiry affected unfinished acceptance: %+v %v", record, err)
	}
	terminal.Index, terminal.FinishedAt = 5, expiry
	seed(5, "reused", func(ctx context.Context) error {
		if err := app.saveAccepted(ctx, key, terminal); err != nil {
			return err
		}
		return app.saveIngestAlias(ctx, terminal, key)
	})
	apply(6, command{ID: "stale-expiry", At: terminal.receiptExpiresAt(), Kind: "partition_ingest_expire", Body: candidates}, http.StatusOK)
	apply(7, command{ID: "stale-completion", At: expiry, Kind: "partition_ingest_complete", Tenant: "big", ExpectedGeneration: 2, PartitionAcceptedIndex: 1, IDs: []string{key}}, http.StatusConflict)
	if alias, found, err := app.ingestAlias(ctx, "big", 2, request); err != nil || !found || alias.Index != 5 {
		t.Fatalf("stale maintenance removed the reused alias: %+v %v %v", alias, found, err)
	}
	if record, err := app.accepted(ctx, key); err != nil || record.Index != 5 {
		t.Fatalf("stale maintenance removed the reused receipt: %+v %v", record, err)
	}
}

func testHAPartitionIngestRecovery(t *testing.T, protocol int) {
	compact := protocol >= partition.CompactIngestProtocol
	a, b, catalog, router, call := newTestPartitionedGraph(t, true, protocol)
	call(http.MethodPost, "/v1/commits", "big", partition.CommitRequest{Mutations: graph.Mutations{UpsertCITypes: []graph.CIType{{Name: "host"}}}}, http.StatusOK)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	home := partition.Group{ID: "a", ClusterID: a.nodes[0].cfg.Raft.ClusterID, Peers: a.nodes[0].cfg.Raft.Peers}
	remote := sharding.GraphRemote{Client: router.Client}
	waitGraph := func(ready func(partition.Graph) bool) partition.Graph {
		t.Helper()
		for {
			g, err := remote.Describe(ctx, home, "big")
			if err == nil && ready(g) {
				return g
			}
			select {
			case <-ctx.Done():
				t.Fatalf("graph did not reach recovery boundary: active=%+v error=%v", g.Active, err)
			case <-time.After(20 * time.Millisecond):
			}
		}
	}
	for _, group := range []*testCluster{a, b} {
		for _, node := range group.nodes {
			node.blockGraphFinalize.Store(true)
		}
	}
	for _, node := range b.nodes {
		node.blocked.Store(true)
	}
	id := "queued-first"
	for partition.Bucket(id)%2 != 1 {
		id += "x"
	}
	firstVersion, secondVersion := int64(1), int64(2)
	first := storage.IngestRequest{Source: "agent", CollectorID: "collector", BatchID: "one", IdempotencyKey: "stable-one", ExpectedVersion: &firstVersion, Items: []storage.IngestItem{{Entity: &graph.Entity{ID: id, Kind: "host"}}}}
	var cursor [64 << 10]byte
	random := rand.NewChaCha8([32]byte{42})
	_, _ = random.Read(cursor[:])
	first.Cursor = base64.RawStdEncoding.EncodeToString(cursor[:])
	first.Preconditions = []storage.IngestPrecondition{{ResourceType: "entity", ID: id, Op: "not_exists"}}
	second := storage.IngestRequest{Source: "agent", CollectorID: "collector", BatchID: "two", ExpectedVersion: &secondVersion, Items: []storage.IngestItem{{Entity: &graph.Entity{ID: "queued-second", Kind: "host"}}}}
	var acceptance struct {
		State      string    `json:"state"`
		Durability string    `json:"durability"`
		LSN        uint64    `json:"accepted_lsn"`
		Generation int64     `json:"generation"`
		AcceptedAt time.Time `json:"accepted_at"`
		StatusURL  string    `json:"status_url"`
	}
	response := call(http.MethodPost, "/v1/ingest/batches", "big", first, http.StatusAccepted)
	if err := json.Unmarshal(response.Body.Bytes(), &acceptance); err != nil || acceptance.Durability != "raft_majority" || acceptance.LSN == 0 || acceptance.State != "accepted" || acceptance.AcceptedAt.IsZero() || acceptance.Generation <= 1 {
		t.Fatalf("durable acceptance: %s %v", response.Body.String(), err)
	}
	firstLSN, firstURL, firstAt := acceptance.LSN, acceptance.StatusURL, acceptance.AcceptedAt
	g := waitGraph(func(g partition.Graph) bool { return g.Active != nil })
	if g.Version != 1 {
		t.Fatal("blocked data group unexpectedly published the batch")
	}
	if len(g.Active.Inputs) != 1 || (g.Active.Inputs[0].Acceptance != "") != compact {
		t.Fatalf("unexpected transaction input for protocol %d: %+v", protocol, g.Active.Inputs)
	}
	call(http.MethodPost, "/v1/ingest/batches", "big", second, http.StatusAccepted)
	changed := first
	changed.Cursor = "different"
	call(http.MethodPost, "/v1/ingest/batches", "big", changed, http.StatusConflict)
	alias := first
	alias.BatchID = "new-batch-same-idempotency"
	response = call(http.MethodPost, "/v1/ingest/batches", "big", alias, http.StatusAccepted)
	if json.Unmarshal(response.Body.Bytes(), &acceptance) != nil || acceptance.LSN != firstLSN || acceptance.StatusURL != firstURL || !acceptance.AcceptedAt.Equal(firstAt) {
		t.Fatalf("idempotency alias created another acceptance: %s", response.Body.String())
	}
	for _, node := range a.nodes {
		node.cfg.IngestQueueMemoryBytes = 1
		node.cluster.App.mu.Lock()
		node.cluster.App.MaxPendingBytes = 1
		node.cluster.App.mu.Unlock()
	}
	third := first
	third.BatchID, third.IdempotencyKey = "three", "three"
	third.ExpectedVersion = nil
	call(http.MethodPost, "/v1/ingest/batches", "big", third, http.StatusServiceUnavailable)
	call(http.MethodPost, "/v1/ingest/batches", "big", first, http.StatusAccepted)
	// The acceptance payload and idempotency alias must also survive a snapshot
	// installed independently of the source replica and its volatile queue index.
	leader := a.leader(-1)
	snapshot, err := a.nodes[leader].cluster.App.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	checkpoint, err := a.nodes[leader].files.ReplicationCheckpoint()
	if err != nil {
		t.Fatal(err)
	}
	files, err := storage.OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	restored := &Application{Files: files, Store: storage.NewTenantStore(files, "graphdb"), ShardID: "a", MaxSnapshotBytes: 64 << 20}
	if err := restored.Restore(ctx, checkpoint.Index, snapshot); err != nil {
		t.Fatal(err)
	}
	// An interrupted schema import can leave unrelated, unclaimed stages
	// until input GC. Check the active WAL input and its actual contents.
	input := g.Active.Inputs[0]
	if _, err := restored.partitionStore().Input(ctx, "big", g.Generation, input); err != nil {
		t.Fatalf("restored snapshot cannot resolve the active ingest input: %v", err)
	}
	stagePrefix := fmt.Sprintf("graphdb/control/graphs/big/%d/inputs/%s/", g.Generation, input.Stage)
	staged, err := files.List(ctx, stagePrefix)
	expectedStaged := 0
	if !compact {
		expectedStaged = 1
	}
	if err != nil || len(staged) != expectedStaged {
		t.Fatalf("unexpected staged input files in restored snapshot: %v %v", staged, err)
	}
	t.Logf("active home snapshot: %d compressed bytes, %d staged objects for the active input", len(snapshot), len(staged))
	pending, err := restored.pendingSnapshot(ctx)
	if err != nil || len(pending) != 2 {
		t.Fatalf("snapshot lost accepted work: %d %v", len(pending), err)
	}
	storedAlias, found, err := restored.ingestAlias(ctx, "big", acceptance.Generation, first)
	if err != nil || !found || storedAlias.Key != restored.ingestKey("big", "agent", "collector", "one", acceptance.Generation) {
		t.Fatalf("snapshot lost idempotency alias: %+v %v", storedAlias, err)
	}
	cleanup, err := newCommand("partition_ingest_compact")
	if err != nil {
		t.Fatal(err)
	}
	cleanup.IDs = []string{storedAlias.Key}
	cleanupData, _ := json.Marshal(cleanup)
	if _, err := restored.Apply(ctx, checkpoint.Index+1, cleanupData); err != nil {
		t.Fatal(err)
	}
	if _, err := restored.partitionStore().Transaction(ctx, "big", acceptance.Generation, partitionIngestIdentity(storedAlias.Key)); err != nil {
		t.Fatalf("receipt cleanup removed an unfinished transaction: %v", err)
	}
	for i := range a.nodes {
		a.stop(i)
	}
	for i := range a.nodes {
		a.start(i)
	}
	a.leader(-1)
	call(http.MethodPost, "/v1/ingest/batches", "big", third, http.StatusServiceUnavailable)
	response = call(http.MethodGet, firstURL, "big", nil, http.StatusOK)
	var status storage.IngestBatchStatus
	if json.Unmarshal(response.Body.Bytes(), &status) != nil || status.State != "accepted" || status.Result != nil || status.AcceptedLSN != firstLSN || !status.AcceptedAt.Equal(firstAt) {
		t.Fatalf("restart lost acknowledged input: %s", response.Body.String())
	}
	call(http.MethodPost, "/v1/ingest/batches", "big", alias, http.StatusAccepted)
	for _, node := range b.nodes {
		node.blocked.Store(false)
	}
	// Stop the leader in the graph-decision / queue-completion crash window.
	g = waitGraph(func(g partition.Graph) bool {
		return g.Version == 2 && g.Active != nil && g.Active.State == "committed"
	})
	if g.Active.IngestResult == nil || g.Active.IngestResult.Version != 2 {
		t.Fatal("graph publication did not durably include the ingest result")
	}
	response = call(http.MethodGet, firstURL, "big", nil, http.StatusOK)
	if json.Unmarshal(response.Body.Bytes(), &status) != nil || status.State != "accepted" {
		t.Fatalf("finalization fault did not hold the intended boundary: %s", response.Body.String())
	}
	leader = a.leader(-1)
	a.stop(leader)
	a.leader(leader)
	for _, group := range []*testCluster{a, b} {
		for _, node := range group.nodes {
			node.blockGraphFinalize.Store(false)
		}
	}
	for i, url := range []string{firstURL, "/v1/ingest/batches/agent/collector/two"} {
		for {
			response = call(http.MethodGet, url, "big", nil, http.StatusOK)
			status = storage.IngestBatchStatus{}
			if err := json.Unmarshal(response.Body.Bytes(), &status); err != nil {
				t.Fatal(err)
			}
			if status.Result != nil {
				break
			}
			select {
			case <-ctx.Done():
				t.Fatalf("accepted request was stranded: %s", response.Body.String())
			case <-time.After(25 * time.Millisecond):
			}
		}
		if status.State != "committed" || status.Result.Version != int64(i+2) || status.Result.Applied != 1 || status.Result.Failed != 0 {
			t.Fatalf("ordered exactly-once recovery: %s", response.Body.String())
		}
	}
	a.start(leader)
	// A fresh router must resolve the same durable acceptance and result.
	fresh := sharding.NewRouter(sharding.Shard{ID: "catalog", ClusterID: catalog.nodes[0].cfg.Raft.ClusterID, Peers: catalog.nodes[0].cfg.Raft.Peers}, catalog.nodes[0].cfg.Raft.Token)
	defer fresh.Client.HTTP.CloseIdleConnections()
	data, _ := json.Marshal(first)
	r := httptest.NewRequest(http.MethodPost, "/v1/ingest/batches", bytes.NewReader(data)).WithContext(ctx)
	r.Header.Set("Authorization", "Bearer "+catalog.nodes[0].cfg.Raft.Token)
	r.Header.Set("X-Tenant-ID", "big")
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Prefer", "wait=committed")
	w := httptest.NewRecorder()
	fresh.ServeHTTP(w, r)
	var result storage.IngestResult
	if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &result) != nil || result.Version != 2 || result.Failed != 0 {
		t.Fatalf("cross-router committed retry: %d %s", w.Code, w.Body.String())
	}
	g = waitGraph(func(g partition.Graph) bool { return g.Active == nil })
	if g.Version != 3 || g.EntityCount != 2 {
		t.Fatalf("retry republished the graph: version=%d entities=%d", g.Version, g.EntityCount)
	}
	leader = a.leader(-1)
	snapshot, err = a.nodes[leader].cluster.App.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	checkpoint, err = a.nodes[leader].files.ReplicationCheckpoint()
	if err != nil {
		t.Fatal(err)
	}
	if err := restored.Restore(ctx, checkpoint.Index, snapshot); err != nil {
		t.Fatal(err)
	}
	key := restored.ingestKey("big", first.Source, first.CollectorID, first.BatchID, g.Generation)
	terminal, err := restored.accepted(ctx, key)
	if err != nil || terminal.Result == nil || terminal.Result.Version != 2 || terminal.Result.Cursor != first.Cursor || terminal.Index != firstLSN {
		t.Fatalf("terminal snapshot lost the original receipt: %v", err)
	}
	_, err = restored.partitionStore().Transaction(ctx, "big", g.Generation, partitionIngestIdentity(key))
	if (compact && !errors.Is(err, storage.ErrNotFound)) || (!compact && err != nil) {
		t.Fatalf("unexpected presence of a duplicate transaction receipt: %v", err)
	}
	t.Logf("terminal home snapshot: %d compressed bytes", len(snapshot))
	if !compact {
		// Upgrade an existing protocol-6 history through the normal startup
		// path. The compatibility sweep must preserve canonical and alias retries.
		for i := range a.nodes {
			a.stop(i)
		}
		for i := range a.nodes {
			a.nodes[i].cfg.Raft.Protocol = partition.CompactIngestProtocol
			a.start(i)
		}
		leader = a.leader(-1)
		for {
			app := a.nodes[leader].cluster.App
			app.mu.RLock()
			_, err := app.partitionStore().Transaction(ctx, "big", g.Generation, partitionIngestIdentity(key))
			app.mu.RUnlock()
			if errors.Is(err, storage.ErrNotFound) {
				break
			}
			select {
			case <-ctx.Done():
				t.Fatalf("upgraded leader did not compact historical receipts: %v", err)
			case <-time.After(25 * time.Millisecond):
			}
		}
		for _, request := range []storage.IngestRequest{first, alias} {
			response = call(http.MethodPost, "/v1/ingest/batches", "big", request, http.StatusAccepted)
			if json.Unmarshal(response.Body.Bytes(), &acceptance) != nil || acceptance.LSN != firstLSN || acceptance.StatusURL != firstURL {
				t.Fatalf("cleanup changed historical idempotency: %s", response.Body.String())
			}
		}
		snapshot, err = a.nodes[leader].cluster.App.Snapshot(ctx)
		if err != nil {
			t.Fatal(err)
		}
		checkpoint, err = a.nodes[leader].files.ReplicationCheckpoint()
		if err != nil {
			t.Fatal(err)
		}
		if err := restored.Restore(ctx, checkpoint.Index, snapshot); err != nil {
			t.Fatal(err)
		}
		restoredReceipt, err := restored.accepted(ctx, key)
		if err != nil || restoredReceipt.Result == nil || restoredReceipt.Result.Cursor != first.Cursor || restoredReceipt.Index != firstLSN {
			t.Fatalf("historical cleanup snapshot lost the original result: %v", err)
		}
		t.Logf("historical receipt cleanup snapshot: %d compressed bytes", len(snapshot))
	}
	for _, node := range a.nodes {
		node.cluster.App.mu.Lock()
		node.cluster.App.MaxPendingBytes = 1 << 20
		node.cluster.App.mu.Unlock()
	}
	for _, test := range []struct {
		name string
		code int
		edit func(*storage.IngestRequest)
	}{
		{"stale", http.StatusConflict, func(r *storage.IngestRequest) { r.ExpectedVersion = &firstVersion }},
		{"guard", http.StatusPreconditionFailed, func(r *storage.IngestRequest) {
			r.Preconditions = []storage.IngestPrecondition{{ResourceType: "entity", ID: "absent", Op: "exists"}}
		}},
		{"atomic", http.StatusUnprocessableEntity, func(r *storage.IngestRequest) {
			r.FailureMode = storage.IngestFailureModeAtomic
			r.Items = append(r.Items, storage.IngestItem{})
		}},
		{"healthy", http.StatusOK, func(r *storage.IngestRequest) {}},
	} {
		request := storage.IngestRequest{Source: "agent", CollectorID: "collector", BatchID: test.name, Items: []storage.IngestItem{{Entity: &graph.Entity{ID: test.name, Kind: "host"}}}}
		test.edit(&request)
		data, _ := json.Marshal(request)
		for {
			r := httptest.NewRequest(http.MethodPost, "/v1/ingest/batches", bytes.NewReader(data)).WithContext(ctx)
			r.Header.Set("Authorization", "Bearer "+catalog.nodes[0].cfg.Raft.Token)
			r.Header.Set("X-Tenant-ID", "big")
			r.Header.Set("Content-Type", "application/json")
			r.Header.Set("Prefer", "wait=committed")
			w := httptest.NewRecorder()
			fresh.ServeHTTP(w, r)
			if w.Code == test.code {
				break
			}
			// The Router may still know the old leader after the group restart.
			// The same batch identity is safe to retry until routing converges.
			if w.Code != http.StatusServiceUnavailable && w.Code != http.StatusBadGateway {
				t.Fatalf("%s terminal HTTP result: %d %s", test.name, w.Code, w.Body.String())
			}
			select {
			case <-ctx.Done():
				t.Fatalf("%s terminal HTTP result: %d %s", test.name, w.Code, w.Body.String())
			case <-time.After(25 * time.Millisecond):
			}
		}
	}
	g = waitGraph(func(g partition.Graph) bool { return g.Active == nil })
	if g.Version != 4 || g.EntityCount != 3 {
		t.Fatalf("failed ingest changed data or blocked later work: version=%d entities=%d", g.Version, g.EntityCount)
	}
	third.FullSync = true
	call(http.MethodPost, "/v1/ingest/batches", "big", third, http.StatusNotImplemented)
	oversized := third
	oversized.FullSync = false
	oversized.Items = make([]storage.IngestItem, partition.MaxChanges+1)
	call(http.MethodPost, "/v1/ingest/batches", "big", oversized, http.StatusBadRequest)
	// A home group without a majority must never return a durable acceptance.
	leader = a.leader(-1)
	for i := range a.nodes {
		if i != leader {
			a.stop(i)
		}
	}
	requestCtx, stop := context.WithTimeout(context.Background(), time.Second)
	defer stop()
	third.FullSync = false
	data, _ = json.Marshal(third)
	r = httptest.NewRequest(http.MethodPost, "/v1/ingest/batches", bytes.NewReader(data)).WithContext(requestCtx)
	r.Header.Set("Authorization", "Bearer "+catalog.nodes[0].cfg.Raft.Token)
	r.Header.Set("X-Tenant-ID", "big")
	r.Header.Set("Content-Type", "application/json")
	w = httptest.NewRecorder()
	fresh.ServeHTTP(w, r)
	if w.Code < 500 {
		t.Fatalf("home minority acknowledged a request: %d %s", w.Code, w.Body.String())
	}
}
