package ha

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"sort"
	"sync"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
	"gitlab.jiagouyun.com/guance/graphdb/internal/partition"
	"gitlab.jiagouyun.com/guance/graphdb/internal/sharding"
	"gitlab.jiagouyun.com/guance/graphdb/internal/storage"
)

var errPartitionSourceValueBudget = errors.New("partition_source_value_too_large")

func (c *Cluster) graphHome() partition.Group {
	peers := c.config.Peers
	if c.Node != nil {
		if live := c.Node.Peers(); len(live) > 0 {
			peers = live
		}
	}
	return partition.Group{ID: c.App.ShardID, ClusterID: c.config.ClusterID, Peers: peers}
}

func (c *Cluster) enablePartitionedGraph(ctx context.Context, input partition.EnableRequest) (partition.Graph, error) {
	if c.config.Protocol < 5 || c.App.Catalog || c.App.ShardID == "" || storage.ValidateTenantID(input.Tenant) != nil || input.Epoch == 0 || (len(input.Groups) < 2 || len(input.Groups) > 256) {
		return partition.Graph{}, fmt.Errorf("%w: partitioning requires a tenant, epoch and 2 to 256 protocol-5 data groups", storage.ErrInvalidArgument)
	}
	if input.GenerationFloor < 0 || (input.Attempt != 0 && c.config.Protocol < partition.ConversionCancellationProtocol) || (input.GenerationFloor > 0 && input.Attempt == 0) {
		return partition.Graph{}, fmt.Errorf("%w: managed conversion requires Raft protocol %d", storage.ErrConflict, partition.ConversionCancellationProtocol)
	}
	ids := make([]string, 0, len(input.Groups))
	for id, g := range input.Groups {
		shard := sharding.Shard{ID: g.ID, ClusterID: g.ClusterID, Peers: g.Peers}
		if id != g.ID || shard.Validate() != nil {
			return partition.Graph{}, fmt.Errorf("%w: invalid data group", storage.ErrInvalidArgument)
		}
		var identity struct {
			Shard   string `json:"shard_id"`
			Cluster string `json:"cluster_id"`
			Prefix  string `json:"prefix"`
			Format  int    `json:"graph_partition_format"`
		}
		if err := c.shards.JSON(ctx, shard, http.MethodGet, "/cluster/identity", nil, &identity); err != nil {
			return partition.Graph{}, err
		}
		if identity.Shard != id || identity.Cluster != g.ClusterID || identity.Prefix != c.App.Store.Prefix || identity.Format != partition.FormatVersion {
			return partition.Graph{}, fmt.Errorf("%w: data group does not support the graph layout", storage.ErrConflict)
		}
		ids = append(ids, id)
	}
	sort.Strings(ids)
	c.maintenanceMu.Lock()
	maintLocked := true
	unlockMaint := func() {
		if maintLocked {
			maintLocked = false
			c.maintenanceMu.Unlock()
		}
	}
	defer unlockMaint()
	resume, err := c.pauseTenantWrites(ctx, input.Tenant)
	if err != nil {
		return partition.Graph{}, err
	}
	defer resume()
	c.App.mu.RLock()
	store := c.App.partitionStore()
	existing, existingErr := store.GetGraph(ctx, input.Tenant)
	last, markerErr := store.LastConversionCancellation(ctx, input.Tenant)
	c.App.mu.RUnlock()
	if markerErr != nil {
		return partition.Graph{}, markerErr
	}
	if last.Generation != 0 && input.Attempt <= last.Attempt {
		return partition.Graph{}, fmt.Errorf("%w: graph conversion attempt was cancelled", storage.ErrConflict)
	}
	if existingErr == nil {
		if existing.ConversionAttempt != 0 && existing.ConversionAttempt != input.Attempt {
			return partition.Graph{}, fmt.Errorf("%w: graph conversion attempt changed", storage.ErrConflict)
		}
		if existing.State == "active" && existing.SourceRetired {
			return existing, nil
		}
		// Release shard-global maintenanceMu and local write pause before network
		// reservations and copy; the persisted initializing descriptor already
		// fences writes and tasks on this tenant.
		resume()
		unlockMaint()
		if existing.State == "initializing" && existing.ConversionAttempt != 0 && existing.Copy != nil && existing.Copy.Phase == "schema" {
			if err := c.reserveConversionPartitions(ctx, input, ids, existing); err != nil {
				return existing, err
			}
		}
		return c.copyPartitionedGraph(ctx, existing)
	}
	if !errors.Is(existingErr, storage.ErrNotFound) {
		return partition.Graph{}, existingErr
	}
	c.App.mu.RLock()
	err = c.checkPartitionSource(ctx, input.Tenant)
	var schema *graph.Graph
	var manifest storage.Manifest
	if err == nil {
		schema, manifest, err = c.App.Store.ReadCurrentSchema(ctx, input.Tenant)
	}
	c.App.mu.RUnlock()
	if err != nil {
		return partition.Graph{}, err
	}
	if c.config.Protocol >= partition.ConversionPreflightProtocol {
		readCtx, release := c.App.readContext(ctx, func() {})
		err = c.checkPartitionSourceValues(readCtx, input.Tenant, manifest.Version)
		release()
		if err != nil {
			return partition.Graph{}, err
		}
	}
	sourceHash := manifest.DataHash
	if sourceHash == "" && manifest.Version == 0 {
		sourceHash, err = schema.ContentHash()
		if err != nil {
			return partition.Graph{}, err
		}
	}
	if sourceHash == "" {
		return partition.Graph{}, fmt.Errorf("%w: the source requires a verified published logical digest before conversion", storage.ErrConflict)
	}
	c.App.mu.RLock()
	tasks, err := c.App.Store.ListTasks(ctx, input.Tenant, storage.TaskListOptions{})
	var generation int64
	var policy graph.SourcePolicy
	var policyConfigured bool
	var config storage.TenantConfig
	var relationSchemas storage.RelationSchemaCatalog
	if err == nil {
		for _, task := range tasks {
			if task.Status == storage.TaskStatusQueued || task.Status == storage.TaskStatusRunning {
				err = fmt.Errorf("%w: finish tenant tasks before enabling partitions", storage.ErrConflict)
				break
			}
		}
	}
	if err == nil {
		generation, err = c.App.Store.ReplicationTenantGeneration(ctx, input.Tenant)
	}
	if err == nil {
		policy, policyConfigured, err = c.App.Store.GetSourcePolicy(ctx, input.Tenant)
	}
	if err == nil {
		config, _, err = c.App.Store.GetTenantConfig(ctx, input.Tenant)
	}
	if err == nil {
		if c.App.Store.Backpressure != nil {
			limits := c.App.Store.Backpressure.Config()
			if config.Quota.MaxEntitiesPerTenant == nil {
				maximum := limits.MaxEntitiesPerTenant
				config.Quota.MaxEntitiesPerTenant = &maximum
			}
			if config.Quota.MaxEdgesPerTenant == nil {
				maximum := limits.MaxEdgesPerTenant
				config.Quota.MaxEdgesPerTenant = &maximum
			}
		}
		relationSchemas, err = c.App.Store.GetRelationSchemas(ctx, input.Tenant)
	}
	c.App.mu.RUnlock()
	if err != nil {
		return partition.Graph{}, err
	}
	floor := max(generation, input.GenerationFloor, last.Generation)
	if floor == math.MaxInt64 {
		return partition.Graph{}, fmt.Errorf("%w: graph generations exhausted", storage.ErrConflict)
	}
	g := partition.Graph{Format: partition.FormatVersion, Tenant: input.Tenant, Generation: floor + 1, Version: manifest.Version, Groups: input.Groups, SourcePolicy: policy, SourcePolicyConfigured: policyConfigured, LayoutRevision: 1, CITypes: schema.ListCITypes(), RelationTypes: schema.ListRelationTypes(), Config: storage.TenantConfigWithDefaults(config), RelationSchemas: relationSchemas, Copy: &partition.CopyProgress{Phase: "schema", DataHash: sourceHash}}
	if input.Attempt != 0 {
		g.ConversionAttempt, g.ConversionSource = input.Attempt, generation
	}
	for i := range g.Partitions {
		g.Partitions[i] = partition.Placement{Group: ids[i%len(ids)], Epoch: 1}
	}
	remote := sharding.GraphRemote{Client: c.shards}
	initialize := func() error {
		return remote.Action(ctx, c.graphHome(), partition.Action{Operation: "initialize", Tenant: input.Tenant, Generation: g.Generation, Epoch: input.Epoch, Graph: &g}, nil)
	}
	// Record the destination before reserving its partitions so cancellation
	// and restart can find every reservation, including a partial first wave.
	if input.Attempt != 0 {
		if err := initialize(); err != nil {
			return partition.Graph{}, err
		}
		// Once initializing is durable, ordinary writes and tasks on this
		// tenant are already fenced; release shard-wide locks before RPCs.
		resume()
		unlockMaint()
	}
	if err := c.reserveConversionPartitions(ctx, input, ids, g); err != nil {
		return g, err
	}
	if input.Attempt == 0 {
		if err := initialize(); err != nil {
			return partition.Graph{}, err
		}
		resume()
		unlockMaint()
	}
	return c.copyPartitionedGraph(ctx, g)
}

func (c *Cluster) reserveConversionPartitions(ctx context.Context, input partition.EnableRequest, ids []string, g partition.Graph) error {
	remote := sharding.GraphRemote{Client: c.shards}
	for _, id := range ids {
		var buckets []uint8
		for i, p := range g.Partitions {
			if p.Group == id {
				buckets = append(buckets, uint8(i))
			}
		}
		if err := remote.Action(ctx, input.Groups[id], partition.Action{Operation: "reserve_partitions", Tenant: input.Tenant, Generation: g.Generation, Epoch: 1, Participants: buckets}, nil); err != nil {
			return err
		}
	}
	return nil
}

func (c *Cluster) runPartitionBackground(ctx context.Context) {
	const concurrency = 8
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	type result struct {
		tenant string
		err    error
	}
	done := make(chan result, concurrency)
	// Each active tenant can retain one wake until its worker returns. The
	// periodic pass still finds durable work after missed hints or failover.
	active := map[string]bool{}
	failed := map[string]time.Time{}
	failures := map[string]string{}
	var workers sync.WaitGroup
	defer workers.Wait()
	budget := 5 * time.Second
	if c.config.Protocol >= partition.BatchProtocol {
		budget = 15 * time.Second
	}
	start := func(tenant string) {
		active[tenant] = false
		workers.Go(func() {
			operation, cancel := context.WithTimeout(ctx, budget)
			defer cancel()
			done <- result{tenant, c.advancePartitionBackground(operation, tenant)}
		})
	}
	offset := 0

	for {
		var wake string
		select {
		case <-ctx.Done():
			return
		case result := <-done:
			wokeWhileActive := active[result.tenant]
			delete(active, result.tenant)
			if result.err == nil {
				delete(failed, result.tenant)
				delete(failures, result.tenant)
				if wokeWhileActive {
					wake = result.tenant
				}
			} else if ctx.Err() == nil {
				failed[result.tenant] = time.Now().Add(time.Second)
				if failures[result.tenant] != result.err.Error() {
					failures[result.tenant] = result.err.Error()
					slog.Warn("graph background step failed", "tenant", result.tenant, "group", c.App.ShardID, "error", result.err)
				}
			}
			if wake == "" {
				continue
			}
		case wake = <-c.partitionWake:
			if _, running := active[wake]; running {
				active[wake] = true
				continue
			}
		case <-ticker.C:
		}
		if len(active) == concurrency || c.Node.LeaderID() != c.config.ID {
			continue
		}
		// Leave the last slot to the round-robin pass when wakes are frequent.
		if wake != "" && (len(active) == concurrency-1 || time.Now().Before(failed[wake])) {
			continue
		}
		operation, cancel := context.WithTimeout(ctx, time.Second)
		if c.Node.ReadBarrier(operation) != nil {
			cancel()
			continue
		}
		if wake != "" {
			cancel()
			start(wake)
			continue
		}
		c.App.mu.RLock()
		tenants, err := c.App.partitionStore().GraphTenants(operation)
		c.App.mu.RUnlock()
		cancel()
		if err != nil {
			slog.Warn("list graph background work", "group", c.App.ShardID, "error", err)
			continue
		}
		if len(failed) > 0 || len(failures) > 0 {
			present := make(map[string]struct{}, len(tenants))
			for _, tenant := range tenants {
				present[tenant] = struct{}{}
			}
			for tenant := range failed {
				if _, ok := present[tenant]; !ok {
					delete(failed, tenant)
					delete(failures, tenant)
				}
			}
			for tenant := range failures {
				if _, ok := present[tenant]; !ok {
					delete(failures, tenant)
				}
			}
		}
		for count := 0; count < len(tenants) && len(active) < concurrency; count++ {
			offset %= len(tenants)
			tenant := tenants[offset]
			offset++
			if _, running := active[tenant]; running || time.Now().Before(failed[tenant]) {
				continue
			}
			start(tenant)
		}
	}
}

func (c *Cluster) advancePartitionBackground(ctx context.Context, tenant string) error {
	g, err := c.App.graphDescriptor(ctx, tenant)
	if err != nil {
		return err
	}
	remote := sharding.GraphRemote{Client: c.shards}
	if g.GC != nil && g.GC.RecoverySequence != 0 {
		_, err := c.drivePartitionGC(ctx, g)
		return err
	}
	if g.Active != nil {
		if g.Active.Purpose == "ingest" && c.config.Protocol < partition.IngestProtocol {
			return nil
		}
		recovery, cancel := context.WithTimeout(ctx, 8*time.Second)
		batch := c.config.Protocol >= partition.BatchProtocol && (g.Active.State != "preparing" || g.Active.Purpose != "commit")
		_, err := c.partitionEngine(tenant, g.Generation, batch).Resume(recovery)
		cancel()
		if err != nil {
			if errors.Is(err, partition.ErrPrepareSnapshotBudget) {
				return c.recoverPartitionSnapshotBudget(ctx, g, err)
			}
			return err
		}
		g, err = c.App.graphDescriptor(ctx, tenant)
		if err != nil {
			return err
		}
	}
	if g.Move != nil {
		maintenance, cancel := context.WithTimeout(ctx, 5*time.Second)
		err := c.advancePartitionMove(maintenance, g)
		cancel()
		if err != nil {
			return err
		}
		g, err = c.App.graphDescriptor(ctx, tenant)
		if err != nil {
			return err
		}
	}
	if c.config.Protocol >= partition.PlannedGCProtocol && g.State == "active" && g.Move == nil &&
		g.SourceCleanupRevision >= partition.ActionRevision && g.GC != nil && g.GC.Phase == "running" {
		// The WAL driver can plan while one bounded GC step runs. Wait
		// before publishing so maintenance does not consume its write slice.
		done := make(chan error, 1)
		publishAfter := make(chan struct{})
		go func() {
			maintenance, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			defer close(publishAfter)
			done <- c.advancePartitionGC(maintenance, g)
		}()
		_, writeErr := c.advancePartitionIngest(ctx, g, publishAfter)
		return errors.Join(writeErr, <-done)
	}
	if g.GC != nil {
		g, err = c.drivePartitionGC(ctx, g)
		if err != nil {
			return err
		}
	}
	if g.State == "active" && g.SourceCleanupRevision < partition.ActionRevision {
		if err := remote.Action(ctx, c.graphHome(), partition.Action{Operation: "retire_source", Tenant: tenant, Generation: g.Generation}, nil); err != nil {
			return err
		}
		g, err = c.App.graphDescriptor(ctx, tenant)
		if err != nil {
			return err
		}
	}
	if g.State == "active" && g.SourceRetired && g.GC == nil && g.Move == nil {
		interval := g.Config.Maintenance.GCIntervalSeconds
		if interval != nil && *interval > 0 && time.Now().After(g.LastGCAt.Add(time.Duration(*interval)*time.Second)) {
			id, err := newCommand("graph_gc")
			if err != nil {
				return err
			}
			return remote.Action(ctx, c.graphHome(), partition.Action{Operation: "graph_gc_begin", Tenant: tenant, Generation: g.Generation, Txn: id.ID}, nil)
		}
	}
	if c.config.Protocol >= partition.IngestProtocol && g.State == "active" && !g.Move.BlocksWrites() && !g.GC.BlocksWrites() {
		_, err := c.advancePartitionIngest(ctx, g, nil)
		return err
	}
	return nil
}

func (c *Cluster) registerPartitionEnable(mux *http.ServeMux) {
	mux.HandleFunc("GET /cluster/graph/check/{tenant}", c.partitionSourceCheck)
	mux.HandleFunc("POST /cluster/graph/enable", func(w http.ResponseWriter, r *http.Request) {
		if err := c.Node.ReadBarrier(r.Context()); err != nil {
			c.writeError(w, err)
			return
		}
		var input partition.EnableRequest
		decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
		decoder.DisallowUnknownFields()
		if decoder.Decode(&input) != nil {
			http.Error(w, "invalid graph partition configuration", http.StatusBadRequest)
			return
		}
		g, err := c.enablePartitionedGraph(r.Context(), input)
		if err != nil {
			if errors.Is(err, errPartitionSourceValueBudget) {
				data, _ := resultJSON(http.StatusBadRequest, map[string]any{"code": errPartitionSourceValueBudget.Error(), "error": err.Error()})
				writeResult(w, data)
				return
			}
			c.partitionError(w, err)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(g)
	})
}
