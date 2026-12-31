package ha

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/SamuelSupe/graphdb/v2/internal/config"
	"github.com/SamuelSupe/graphdb/v2/internal/observability"
	"github.com/SamuelSupe/graphdb/v2/internal/partition"
	"github.com/SamuelSupe/graphdb/v2/internal/replication"
	"github.com/SamuelSupe/graphdb/v2/internal/sharding"
	"github.com/SamuelSupe/graphdb/v2/internal/storage"
)

const mergeSemanticsProtocol = 15

type Cluster struct {
	cancel                   context.CancelFunc
	background               sync.WaitGroup
	closeOnce                sync.Once
	closeErr                 error
	Node                     *replication.Node
	App                      *Application
	WAL                      bool
	FlushInterval            time.Duration
	FlushMaxRequests         int
	FlushMaxBytes            int64
	MaintenanceInterval      time.Duration
	PublicRouteTimeout       time.Duration
	receiptRetention         time.Duration
	ordinaryReceiptRetention time.Duration
	flushWake                chan struct{}
	partitionWake            chan string
	config                   config.RaftConfig
	requireTenantScope       bool
	diskPolicy               storage.DiskSpacePolicy
	shards                   *sharding.Client
	metrics                  *observability.OperationMetrics
	maintenanceMu            sync.Mutex
	maintenanceCursor        string
	maintenanceRetries       map[string]maintenanceRetry
	assignmentCursor         string
	partitioningCursor       string
	moveCursor               string
	admissionMu              sync.Mutex
	admissions               map[string]*tenantAdmission
	exportMu                 sync.Mutex
	exports                  map[string]*tenantExport
	exportFlights            map[string]*exportBuildFlight
	exportBuildSlots         chan struct{}
	exportChunkSlots         chan struct{}
	exportClosed             bool
}

func New(cfg config.Config, store *storage.TenantStore, files *storage.FileStore) *Cluster {
	store.ReplicationMode = true
	return &Cluster{
		flushWake: make(chan struct{}, 1), partitionWake: make(chan string, 1),
		requireTenantScope: cfg.RequireTenantScope, diskPolicy: cfg.DiskSpacePolicy(),
		MaintenanceInterval: cfg.MaintenanceInterval, PublicRouteTimeout: cfg.Raft.PublicRouteTimeout,
		receiptRetention: cfg.PartitionIngestReceiptRetention, ordinaryReceiptRetention: cfg.HAIngestReceiptRetention,
		App: &Application{
			Store: store, Files: files, MaxSnapshotBytes: cfg.Raft.MaxSnapshotBytes,
			MaxPendingBytes: cfg.IngestQueueMemoryBytes, FlushInterval: cfg.IngestFlushInterval,
			ReadRevokeGrace: cfg.Raft.ReadRevokeGrace, PlacementStrategy: cfg.Raft.PlacementStrategy,
			ShardID: cfg.Raft.ShardID, Catalog: cfg.Raft.Catalog,
		},
		WAL: cfg.IngestMode == "wal", FlushInterval: cfg.IngestFlushInterval,
		FlushMaxRequests: cfg.IngestFlushMaxRequests, FlushMaxBytes: cfg.IngestFlushMaxBytes,
	}
}

func (c *Cluster) Start(ctx context.Context, cfg config.RaftConfig) error {
	c.metrics = observability.NewOperationMetrics()
	c.App.metrics = c.metrics
	if _, err := c.App.Applied(); err != nil {
		return err
	}
	if err := c.App.Files.ConfigureReplicationPrefix(ctx, c.App.Store.Prefix); err != nil {
		return err
	}
	if err := c.App.Files.RequireReplicatedWrites(); err != nil {
		return err
	}
	role := ""
	if cfg.Catalog {
		role = "catalog"
	} else if cfg.ShardID != "" {
		role = "shard:" + cfg.ShardID
	}
	if err := c.App.Files.ConfigureReplicationRole(role); err != nil {
		return err
	}
	c.config = cfg
	c.shards = sharding.NewClient(cfg.Token)
	ctx, cancel := context.WithCancel(ctx)
	c.cancel = cancel
	node, err := replication.Open(ctx, replication.Config{
		Protocol:               cfg.Protocol,
		ID:                     cfg.ID,
		ClusterID:              cfg.ClusterID,
		Dir:                    cfg.Dir,
		Peers:                  cfg.Peers,
		Bootstrap:              cfg.Bootstrap,
		AllowSingleNode:        cfg.AllowSingleNode,
		MinVoters:              cfg.MinVoters,
		Token:                  cfg.Token,
		Tick:                   cfg.Tick,
		ElectionTicks:          cfg.ElectionTicks,
		SnapshotEntries:        cfg.SnapshotEntries,
		MaxSnapshotBytes:       cfg.MaxSnapshotBytes,
		MaxSizePerMsg:          uint64(max(0, cfg.MaxSizePerMsg)),
		MaxInflightMsgs:        cfg.MaxInflightMsgs,
		ApplyLagLimit:          uint64(max(0, cfg.ApplyLagLimit)),
		RetainLogTail:          uint64(max(0, cfg.RetainLogTail)),
		SnapshotSendTimeout:    cfg.SnapshotSendTimeout,
		SnapshotMinBytesPerSec: cfg.SnapshotMinBytesPerSec,
		AllowLegacyProtocol:    cfg.AllowLegacyProtocol,
		StreamSnapshots:        cfg.StreamSnapshots,
		SnapshotPreflight: func(ctx context.Context, bytes int64) error {
			return replicationSnapshotError(storage.CheckDiskSpace(ctx, cfg.Dir, c.diskPolicy, bytes))
		},
	}, c.App)
	if err != nil {
		cancel()
		return err
	}
	c.Node = node
	cfg.Protocol = node.Status()["protocol_version"].(int)
	c.config = cfg
	c.background.Add(1)
	go func() { defer c.background.Done(); c.RunBackground(ctx) }()
	if cfg.Protocol >= 2 {
		c.background.Add(1)
		go func() { defer c.background.Done(); c.runTaskBackground(ctx) }()
		if c.MaintenanceInterval > 0 && !cfg.Catalog {
			c.background.Add(1)
			go func() { defer c.background.Done(); c.runScheduledMaintenance(ctx) }()
		}
	}
	if cfg.Protocol >= ingestQueueCheckpointProtocol && !cfg.Catalog {
		wake := make(chan struct{}, 1)
		generationPrefix := c.App.ingestGenerationPrefix()
		removeListener := c.App.Files.OnChange(func(key string) {
			if strings.HasPrefix(key, generationPrefix) {
				select {
				case wake <- struct{}{}:
				default:
				}
			}
		})
		c.background.Add(1)
		go func() {
			defer c.background.Done()
			defer removeListener()
			c.runReceiptSweep(ctx, "ordinary receipt cleanup", 50*time.Millisecond, 0, wake, c.ordinaryReceiptCleanupStep)
		}()
	}
	if !cfg.Catalog && (cfg.ShardID == "" && cfg.Protocol >= ingestQueueCheckpointProtocol ||
		cfg.ShardID != "" && cfg.Protocol >= partition.CompactIngestProtocol) {
		c.background.Add(1)
		go func() {
			defer c.background.Done()
			c.runReceiptExpiry(ctx)
		}()
	}
	if cfg.Catalog {
		c.background.Add(2)
		go func() {
			defer c.background.Done()
			c.runCatalogWorker(ctx, 200*time.Millisecond, 2*time.Minute, c.advanceShardMigration)
		}()
		go func() {
			defer c.background.Done()
			c.runCatalogWorker(ctx, 200*time.Millisecond, 3*time.Second, c.advanceShardAssignments)
		}()
		if cfg.Protocol >= partition.ConversionCancellationProtocol {
			c.background.Add(1)
			go func() {
				defer c.background.Done()
				c.runCatalogWorker(ctx, 200*time.Millisecond, 0, c.advanceConversionCancellations)
			}()
		}
		if cfg.Protocol >= 5 {
			c.background.Add(1)
			go func() {
				defer c.background.Done()
				c.runCatalogWorker(ctx, 5*time.Second, 0, c.syncPartitionGroupTopology)
			}()
		}
	}
	if cfg.ShardID != "" {
		if cfg.Protocol >= 5 {
			c.background.Add(1)
			go func() { defer c.background.Done(); c.runPartitionBackground(ctx) }()
		}
		if cfg.Protocol >= partition.CompactIngestProtocol {
			c.background.Add(1)
			go func() {
				defer c.background.Done()
				c.runReceiptSweep(ctx, "partition receipt cleanup", time.Second, 0, nil, c.partitionReceiptCleanupStep)
			}()
		}
		c.background.Add(1)
		go func() { defer c.background.Done(); c.runExportCleanup(ctx) }()
	}
	return nil
}

var commandIDPrefix = func() string {
	var id [8]byte
	if _, err := rand.Read(id[:]); err != nil {
		panic(err)
	}
	return hex.EncodeToString(id[:])
}()
var commandIDSeq atomic.Uint64

func newCommand(kind string) (command, error) {
	var seq [8]byte
	binary.BigEndian.PutUint64(seq[:], commandIDSeq.Add(1))
	return command{ID: commandIDPrefix + hex.EncodeToString(seq[:]), At: time.Now().UTC(), Kind: kind, TenantScopeValidation: true}, nil
}

func decodePrepareIngestRequest(tenant string, body []byte) (storage.IngestRequest, error) {
	var request storage.IngestRequest
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&request); err != nil {
		return storage.IngestRequest{}, err
	}
	var extra any
	if decoder.Decode(&extra) != io.EOF {
		return storage.IngestRequest{}, fmt.Errorf("a single JSON value is required")
	}
	return storage.PrepareIngestRequest(tenant, request)
}
func (c *Cluster) propose(ctx context.Context, cmd command) ([]byte, error) {
	if cmd.ID == "" || cmd.At.IsZero() {
		return nil, fmt.Errorf("replicated command requires non-empty id and timestamp")
	}
	if (cmd.Kind == "partition_ingest_compact" || cmd.Kind == "partition_ingest_expire") && c.config.Protocol < partition.CompactIngestProtocol {
		return nil, fmt.Errorf("%w: partition receipt cleanup requires home Raft protocol %d", replication.ErrUnavailable, partition.CompactIngestProtocol)
	}
	if (cmd.Kind == "ordinary_ingest_compact" || cmd.Kind == "ordinary_ingest_reclaim" || cmd.Kind == "ordinary_ingest_expire" || cmd.Kind == "shard_ingest_expire") && c.config.Protocol < ingestQueueCheckpointProtocol {
		return nil, fmt.Errorf("%w: ordinary receipt cleanup requires Raft protocol %d", replication.ErrUnavailable, ingestQueueCheckpointProtocol)
	}
	if c.config.Protocol < partition.IngestProtocol && (cmd.Kind == "partition_accept" || cmd.Kind == "partition_ingest_complete") {
		return nil, fmt.Errorf("%w: partitioned ingest requires home Raft protocol %d", replication.ErrUnavailable, partition.IngestProtocol)
	}
	if cmd.Kind == "partition_ingest_complete" {
		cmd.CompactPartitionIngest = c.config.Protocol >= partition.CompactIngestProtocol
	}
	if cmd.Kind == "partition_accept" && c.config.Protocol >= partition.CompactIngestProtocol {
		cmd.PartitionReceiptRetention = c.receiptRetention
	}
	release, err := c.admitTenantMutation(cmd)
	if err != nil {
		return nil, err
	}
	defer release()
	cmd.Role = c.App.replicationRole()
	cmd.TupleIdentity = c.config.Protocol >= 4
	cmd.MergeSemantics = c.config.Protocol >= mergeSemanticsProtocol
	// Keep replay of pre-fix GC commands on its original semantics.
	cmd.GuardPendingReceipts = cmd.Kind == "task" || (cmd.Kind == "http" && !publicationCommand(cmd))
	cmd.Prefix = c.App.Store.Prefix
	c.App.mu.RLock()
	layout := c.App.Store.IndexWriteLayout
	cmd.IndexLayout = &layout
	if cmd.Kind == "http" || cmd.Kind == "accept" || cmd.Kind == "flush" || cmd.Kind == "task" {
		policy := storage.BackpressureConfig{}
		if c.App.Store.Backpressure != nil {
			policy = c.App.Store.Backpressure.Config()
		}
		cmd.Backpressure = &policy
	}
	if cmd.Kind == "accept" || cmd.Kind == "partition_accept" {
		budget := c.App.MaxPendingBytes
		cmd.QueueBudget = &budget
	}
	if c.config.Protocol >= ingestQueueCheckpointProtocol && (cmd.Kind == "flush" || cmd.Kind == "accept") {
		cmd.IndexIngestQueue = true
		cmd.CompactOrdinaryReceipts = c.App.ShardID == ""
		if cmd.Kind == "accept" {
			cmd.OrdinaryReceiptRetention = c.ordinaryReceiptRetention
		}
	}
	if cmd.Kind == "http" {
		namespace := c.App.Store.Backups.Namespace()
		cmd.BackupNamespace = &namespace
	}
	c.App.mu.RUnlock()
	data, err := json.Marshal(cmd)
	if err != nil {
		return nil, err
	}
	submit := c.Node.ProposeJSON
	if cmd.snapshotCleanup {
		submit = c.Node.ProposeSnapshotCleanup
	}
	switch cmd.Kind {
	case "partition_ingest_complete", "partition_ingest_expire", "partition_ingest_compact", "ordinary_ingest_compact", "ordinary_ingest_reclaim", "ordinary_ingest_expire", "shard_ingest_expire", "graph_conversion_reclaim":
		submit = c.Node.ProposeSnapshotCleanup
	case "http":
		if cmd.Method == http.MethodPost && strings.HasPrefix(cmd.URI, "/v1/tenants/") && storage.ValidateTenantID(cmd.Tenant) == nil {
			requestPath, _, _ := strings.Cut(cmd.URI, "?")
			if decoded, err := url.PathUnescape(requestPath); err == nil && decoded == "/v1/tenants/"+cmd.Tenant+"/purge" {
				submit = c.Node.ProposeSnapshotCleanup
			}
		}
	}
	response, err := submit(ctx, data)
	if err == nil && cmd.Kind == "partition_accept" {
		select {
		case c.partitionWake <- cmd.Tenant:
		default:
		}
	} else if err == nil && cmd.Kind == "accept" {
		select {
		case c.flushWake <- struct{}{}:
		default:
		}
	}
	return response, err
}

func (c *Cluster) ServeRoute(w http.ResponseWriter, r *http.Request, mutation, runtimeOnly bool, next http.Handler) {
	if storage.IsReplicatedContext(r.Context()) {
		next.ServeHTTP(w, r)
		return
	}
	if runtimeOnly {
		if c.App.Catalog && r.URL.Path != "/metrics" && r.URL.Path != "/v1/metrics" && r.URL.Path != "/v1/diagnostics" {
			http.NotFound(w, r)
			return
		}
		// Query cancellation belongs to this process and must remain usable
		// while a committed mutation waits for a reader or a replica catches up.
		next.ServeHTTP(w, r)
		return
	}
	switch r.URL.Path {
	case "/v1/health", "/openapi.yaml", "/metrics", "/v1/metrics":
		next.ServeHTTP(w, r)
		return
	case "/v1/readiness":
		if c.Node.Draining() {
			c.writeError(w, replication.ErrUnavailable)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if err := c.Node.QuorumBarrier(ctx); err != nil {
			if errors.Is(err, replication.ErrNotLeader) {
				c.forward(w, r.WithContext(ctx), nil, false, false)
				return
			}
			c.writeError(w, err)
			return
		}
		next.ServeHTTP(w, r)
		return
	}
	// The server's body read deadline also runs while application is blocked.
	// Consume bounded input before waiting, retaining it for read handlers.
	var body []byte
	if r.Body != nil && r.Body != http.NoBody {
		var err error
		body, err = readBody(w, r)
		if err != nil {
			status := http.StatusBadRequest
			var oversized *http.MaxBytesError
			if errors.As(err, &oversized) {
				status = http.StatusRequestEntityTooLarge
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(status)
			json.NewEncoder(w).Encode(map[string]any{"error": http.StatusText(status), "retryable": false})
			return
		}
		if !mutation {
			r.Body.Close()
			r.Body = io.NopCloser(bytes.NewReader(body))
		}
	}
	routeTimeout := c.PublicRouteTimeout
	if routeTimeout <= 0 {
		routeTimeout = 2 * time.Minute
	}
	ctx, cancel := context.WithTimeout(r.Context(), routeTimeout)
	defer cancel()
	shardWrite := mutation && c.App.ShardID != "" && r.Method != http.MethodGet && r.Method != http.MethodHead && r.Method != http.MethodOptions
	if !mutation || c.App.Catalog || (c.App.ShardID != "" && !shardWrite) {
		if !c.routeReadBarrier(w, r.WithContext(ctx), body, mutation) {
			return
		}
	} else if c.Node.LeaderID() != c.Node.ID() || c.Node.Draining() {
		c.forward(w, r.WithContext(ctx), body, false, mutation)
		return
	}
	tenant := r.Header.Get("X-Tenant-ID")
	if r.Method == http.MethodPost && r.URL.Path == "/v1/tenants" {
		var input struct {
			Tenant string `json:"tenant_id"`
		}
		if err := json.Unmarshal(body, &input); err != nil {
			http.Error(w, "invalid tenant request", http.StatusBadRequest)
			return
		}
		// Routing follows the object being created; the original header remains
		// the caller's authorization scope for the replicated HTTP handler.
		tenant = input.Tenant
	}
	if c.App.Catalog {
		http.Error(w, "catalog groups only expose cluster administration on their private listener", http.StatusNotFound)
		return
	}
	if strings.HasPrefix(r.URL.EscapedPath(), "/v1/tenants/") {
		segments := strings.Split(strings.TrimPrefix(r.URL.EscapedPath(), "/v1/tenants/"), "/")
		if len(segments) > 0 {
			tenant, _ = url.PathUnescape(segments[0])
		}
	}
	routeEpoch, proceed := c.routeShardRequest(w, r.WithContext(ctx), body, tenant, shardWrite)
	if !proceed {
		return
	}
	var expectedGeneration int64
	if raw := r.Header.Get("X-GraphDB-Read-Generation"); raw != "" {
		parsed, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || parsed <= 0 || storage.ValidateTenantID(tenant) != nil {
			http.Error(w, "invalid tenant read generation", http.StatusBadRequest)
			return
		}
		expectedGeneration = parsed
	}
	if !mutation {
		response := &raftReadResponse{ResponseWriter: w, cluster: c}
		readCtx, releaseRead := c.App.readContext(r.Context(), response.interrupt)
		defer releaseRead()
		c.serveRead(ctx, response, r.WithContext(readCtx), tenant, routeEpoch, expectedGeneration, next)
		response.finish()
		return
	}
	cmd, err := newCommand("http")
	if err != nil {
		c.writeError(w, err)
		return
	}
	cmd.Method = r.Method
	cmd.URI = r.URL.RequestURI()
	cmd.Body = body
	if r.URL.Path == "/v1/commits" {
		// Avoid replicating JSON framing whitespace. Other Unicode whitespace
		// remains subject to the normal JSON validation.
		cmd.Body = bytes.Trim(body, " \t\r\n")
	}
	cmd.Header = make(http.Header)
	for _, name := range []string{"X-Tenant-ID", "Content-Type", "Idempotency-Key", sharding.TargetEpochHeader} {
		if value := r.Header.Get(name); value != "" {
			cmd.Header.Set(name, value)
		}
	}
	cmd.Tenant = tenant
	cmd.RouteEpoch = routeEpoch
	cmd.ExpectedGeneration = expectedGeneration
	cmd.AdminAuthorized = storage.IsAdminAuthorized(r.Context())
	if r.URL.Path == "/v1/commits" || r.URL.Path == "/v1/ingest/batches" || r.URL.Path == "/v1/imports" {
		if err := c.checkAdmissionDiskSpace(ctx, int64(len(body))*4); err != nil {
			c.writeError(w, err)
			return
		}
	}
	if r.URL.Path == "/v1/ingest/batches" {
		request, err := decodePrepareIngestRequest(cmd.Tenant, body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		cmd.Body, err = json.Marshal(request)
		if err != nil {
			c.writeError(w, err)
			return
		}
		if c.WAL {
			cmd.Kind = "accept"
		}
	}
	data, err := c.propose(ctx, cmd)
	if err != nil {
		if errors.Is(err, replication.ErrNotLeader) {
			c.forward(w, r.WithContext(ctx), body, false, mutation)
			return
		}
		c.writeError(w, err)
		return
	}
	if cmd.Kind == "accept" {
		if strings.Contains(strings.ToLower(r.Header.Get("Prefer")), "wait=committed") {
			if err := c.waitCommitted(ctx, w, data); err != nil {
				c.writeError(w, err)
			}
			return
		}
		writeResult(w, data)
		return
	}
	writeResult(w, data)
}

func (c *Cluster) routeReadBarrier(w http.ResponseWriter, r *http.Request, body []byte, mutation bool) bool {
	err := c.Node.ReadBarrier(r.Context())
	if err == nil {
		return true
	}
	if errors.Is(err, replication.ErrNotLeader) {
		c.forward(w, r, body, false, mutation)
	} else {
		c.writeError(w, err)
	}
	return false
}

func (c *Cluster) serveRead(ctx context.Context, w http.ResponseWriter, r *http.Request, tenant string, routeEpoch uint64, expectedGeneration int64, next http.Handler) {
	graphRead := tenant != "" && (strings.HasPrefix(r.URL.Path, "/v1/query") && r.URL.Path != "/v1/query/templates" ||
		strings.HasPrefix(r.URL.Path, "/v1/entities") || strings.HasPrefix(r.URL.Path, "/v1/edges") || strings.HasPrefix(r.URL.Path, "/v1/export/snapshot"))
	c.App.mu.RLock()
	locked := true
	defer func() {
		if locked {
			c.App.mu.RUnlock()
		}
	}()
	if c.App.ShardID != "" && tenant != "" {
		valid, err := c.App.checkOwnership(ctx, tenant, routeEpoch)
		if err != nil || !valid {
			http.Error(w, "tenant ownership changed before reading", http.StatusConflict)
			return
		}
	}
	if tenant != "" {
		if err := storage.ValidateTenantID(tenant); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		generation, err := c.App.Store.ReplicationTenantGeneration(ctx, tenant)
		if err != nil {
			c.writeError(w, err)
			return
		}
		if expectedGeneration > 0 && generation != expectedGeneration {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusConflict)
			json.NewEncoder(w).Encode(map[string]any{"code": "tenant_generation_changed", "error": "tenant has been replaced; obtain a new read token", "message": "tenant has been replaced; obtain a new read token", "retryable": false})
			return
		}
		w.Header().Set("X-GraphDB-Tenant-Generation", fmt.Sprint(generation))
	}
	if c.WAL && (strings.HasPrefix(r.URL.Path, "/v1/ingest/batches/") || strings.HasPrefix(r.URL.Path, "/v1/ingest/writers/")) {
		c.App.mu.RUnlock()
		locked = false
		c.batchStatus(w, r)
		return
	}
	if graphRead {
		readCtx, release, err := c.App.Store.ReadViewContext(r.Context(), tenant)
		if err != nil {
			c.writeError(w, err)
			return
		}
		defer release()
		r = r.WithContext(readCtx)
	}
	c.App.mu.RUnlock()
	locked = false
	if c.App.ShardID != "" && c.config.Protocol >= 5 && tenant == "" && r.Method == http.MethodGet && r.URL.Path == "/v1/tenants" {
		if c.requireTenantScope && !storage.IsAdminAuthorized(r.Context()) {
			http.Error(w, "tenant scope header X-Tenant-ID is required", http.StatusForbidden)
			return
		}
		values := r.URL.Query()
		if !values.Has("limit") && !values.Has("q") && !values.Has("cursor") {
			c.listShardTenantSummaries(w, r)
			return
		}
	}
	next.ServeHTTP(w, r)
}

func (c *Cluster) writeError(w http.ResponseWriter, err error) {
	if errors.Is(err, replication.ErrOutcomeUnknown) {
		status := http.StatusServiceUnavailable
		if errors.Is(err, context.DeadlineExceeded) {
			status = http.StatusGatewayTimeout
		}
		w.Header().Set("X-GraphDB-Error-Code", "write_outcome_unknown")
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		message := "the write may have committed; check its status or reuse the same idempotency key"
		json.NewEncoder(w).Encode(map[string]any{"code": "write_outcome_unknown", "error": message, "message": message, "retryable": false})
		return
	}

	var pressure *storage.BackpressureError
	if errors.As(err, &pressure) {
		w.Header().Set("X-GraphDB-Error-Code", "write_backpressure")
		w.Header().Set("Retry-After", fmt.Sprint(max(1, int(pressure.RetryAfter.Seconds()))))
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusTooManyRequests)
		json.NewEncoder(w).Encode(map[string]any{"error": "write backpressure", "message": "write backpressure", "code": "write_backpressure", "retryable": true, "reasons": pressure.Reasons, "retry_after_ms": pressure.RetryAfter.Milliseconds()})
		return
	}
	code := http.StatusServiceUnavailable
	if errors.Is(err, context.DeadlineExceeded) {
		code = http.StatusGatewayTimeout
	}
	w.Header().Set("X-GraphDB-Error-Code", "raft_unavailable")
	w.Header().Set("X-GraphDB-Leader-ID", fmt.Sprint(c.Node.LeaderID()))
	w.Header().Set("Retry-After", "1")
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(map[string]any{"error": err.Error(), "message": err.Error(), "code": "raft_unavailable", "retryable": true, "leader_id": c.Node.LeaderID()})
}

func (c *Cluster) Close() error {
	c.closeOnce.Do(func() {
		c.cancel()
		c.background.Wait()
		c.shards.HTTP.CloseIdleConnections()
		c.closeErr = c.Node.Close()
		c.exportMu.Lock()
		c.exportClosed = true
		closing := make([]*tenantExport, 0, len(c.exports))
		for key, transfer := range c.exports {
			closing = append(closing, transfer)
			delete(c.exports, key)
		}
		c.exportMu.Unlock()
		for _, transfer := range closing {
			transfer.close()
		}
	})
	return c.closeErr
}
func (c *Cluster) Status() map[string]any {
	return c.applicationStatus(c.Node.Status())
}

func (c *Cluster) DiagnosticStatus() map[string]any {
	return c.applicationStatus(c.Node.DiagnosticStatus())
}

func (c *Cluster) applicationStatus(status map[string]any) map[string]any {
	status["ingest_queue"] = c.App.queueObservation.Load()
	status["maintenance_writes_paused"] = c.maintenanceWritesPaused()
	if c.App.Catalog {
		status["catalog"] = c.App.catalogObservation.Load()
	}
	return status
}

func (c *Cluster) checkAdmissionDiskSpace(ctx context.Context, additional int64) error {
	if err := c.App.Store.CheckWriteDiskSpace(ctx, additional); err != nil {
		return err
	}
	return storage.CheckDiskSpace(ctx, c.config.Dir, c.diskPolicy, additional)
}
