package ha

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"net/http"
	"path"
	"slices"
	"sort"
	"sync"

	"github.com/SamuelSupe/graphdb/v2/internal/partition"
	"github.com/SamuelSupe/graphdb/v2/internal/sharding"
	"github.com/SamuelSupe/graphdb/v2/internal/storage"
)

func (a *Application) catalog(ctx context.Context) (sharding.Catalog, error) {
	if cached := a.catalogState.Load(); cached != nil {
		return *cached, nil
	}
	state := sharding.Catalog{Shards: make(map[string]sharding.Shard), Tenants: make(map[string]sharding.Placement)}
	data, err := a.Files.Get(ctx, path.Join(a.Store.Prefix, "control/sharding/catalog.json"))
	if errors.Is(err, storage.ErrNotFound) {
		return state, nil
	}
	if err == nil {
		err = json.Unmarshal(data, &state)
	}
	if err == nil {
		a.catalogState.Store(&state)
	}
	return state, err
}

func (a *Application) applyCatalog(ctx context.Context, action sharding.Action) ([]byte, error) {
	state, err := a.catalog(ctx)
	if err != nil {
		return nil, err
	}
	// Readers retain immutable catalog snapshots after releasing App.mu.
	// Publish the replacement only after the replication journal commits.
	state.Shards = maps.Clone(state.Shards)
	state.Tenants = maps.Clone(state.Tenants)
	conflict := func(message string) ([]byte, error) {
		return resultJSON(http.StatusConflict, map[string]any{"code": "shard_conflict", "error": message})
	}
	var result any
	if action.Operation == "register" {
		if action.Shard == nil || action.Shard.Validate() != nil {
			return conflict("a valid shard definition is required")
		}
		if previous, ok := state.Shards[action.Shard.ID]; ok {
			if previous.ClusterID != action.Shard.ClusterID {
				return conflict("a shard's Raft cluster identity is immutable")
			}
			updated := *action.Shard
			updated.Draining = previous.Draining
			state.Shards[action.Shard.ID] = updated
		} else {
			for _, existing := range state.Shards {
				if existing.ClusterID == action.Shard.ClusterID {
					return conflict("a Raft cluster can only represent one shard")
				}
			}
			state.Shards[action.Shard.ID] = *action.Shard
		}
		result = state.Shards[action.Shard.ID]
	} else if action.Operation == "drain" || action.Operation == "resume" || action.Operation == "unregister" {
		shard, exists := state.Shards[action.Target]
		if !exists {
			if action.Operation == "unregister" {
				return resultJSON(http.StatusOK, map[string]any{"id": action.Target, "removed": true})
			}
			return conflict("shard is not registered")
		}
		if action.Operation == "unregister" {
			if !shard.Draining {
				return conflict("drain the shard before unregistering it")
			}
			for _, placement := range state.Tenants {
				if placement.ConversionCleanup != nil && slices.Contains(placement.ConversionCleanup.Groups, shard.ID) {
					return conflict("shard has cancelled graph data awaiting reclamation")
				}
				for _, group := range placement.GraphGroups {
					if group == shard.ID {
						return conflict("shard still owns graph partitions")
					}
				}
				if placement.Shard == shard.ID || (placement.Move != nil && (placement.Move.Source == shard.ID || placement.Move.Target == shard.ID)) {
					return conflict("shard still owns tenants or participates in a migration")
				}
			}
			delete(state.Shards, shard.ID)
			result = map[string]any{"id": shard.ID, "removed": true}
		} else {
			shard.Draining = action.Operation == "drain"
			state.Shards[shard.ID] = shard
			result = shard
		}
	} else {
		if err := storage.ValidateTenantID(action.Tenant); err != nil {
			return conflict(err.Error())
		}
		placement, exists := state.Tenants[action.Tenant]
		if placement.Move != nil {
			move := *placement.Move
			placement.Move = &move
		}
		switch action.Operation {
		case "begin_partition":
			if !exists || placement.Move != nil || placement.Epoch != action.Epoch {
				return conflict("tenant placement changed before partitioning")
			}
			if placement.Mode == "partitioned" {
				return resultJSON(http.StatusOK, placement)
			}
			if placement.State == "partitioning" {
				return resultJSON(http.StatusOK, placement)
			}
			if placement.ConversionCleanup != nil {
				return conflict("previous graph conversion cleanup is still running")
			}
			if placement.State != "active" || len(action.GraphGroups) < 2 || len(action.GraphGroups) > 256 {
				return conflict("partitioning requires an active tenant and 2 to 256 data groups")
			}
			groups := append([]string(nil), action.GraphGroups...)
			sort.Strings(groups)
			for i, id := range groups {
				shard, ok := state.Shards[id]
				if !ok || shard.Draining || i > 0 && groups[i-1] == id {
					return conflict("partition data groups must be unique registered active groups")
				}
			}
			placement.State = "partitioning"
			placement.GraphGroups = groups
			placement.PartitionError = ""
			if action.PartitionAttempt != 0 {
				placement.PartitionAttempt = state.Version + 1
			}
		case "partition_ready":
			if !exists || placement.State != "partitioning" || placement.Epoch != action.Epoch || placement.PartitionAttempt != action.PartitionAttempt {
				return conflict("tenant is not awaiting partition activation")
			}
			placement.Mode = "partitioned"
			placement.State = "active"
			placement.PartitionError = ""
		case "partition_preflight_rejected":
			if !exists || placement.State != "partitioning" || placement.Epoch != action.Epoch || placement.Mode == "partitioned" || placement.PartitionAttempt != action.PartitionAttempt {
				return conflict("tenant is not awaiting partition activation")
			}
			placement.State = "active"
			placement.GraphGroups = nil
			placement.PartitionError = action.Error
		case "cancel_partition":
			if !exists || placement.Epoch != action.Epoch || placement.PartitionAttempt != action.PartitionAttempt || placement.Mode == "partitioned" || (placement.State != "partitioning" && placement.State != "partition_cancelling") {
				return conflict("tenant is not awaiting graph conversion cancellation")
			}
			if placement.State == "partition_cancelling" {
				return resultJSON(http.StatusOK, placement)
			}
			placement.State = "partition_cancelling"
			placement.PartitionError = action.Error
		case "partition_cancelled", "partition_cancel_lost":
			if !exists || placement.State != "partition_cancelling" || placement.Epoch != action.Epoch || placement.PartitionAttempt != action.PartitionAttempt {
				return conflict("graph conversion cancellation changed")
			}
			if action.Operation == "partition_cancel_lost" {
				placement.State = "partitioning"
				placement.PartitionError = "graph activation was already committed"
				break
			}
			if action.GraphGeneration <= placement.GraphGenerationFloor {
				return conflict("cancelled graph generation is stale")
			}
			groups := append(slices.Clone(placement.GraphGroups), placement.Shard)
			sort.Strings(groups)
			placement.ConversionCleanup = &sharding.ConversionCleanup{Generation: action.GraphGeneration, Groups: slices.Compact(groups)}
			placement.GraphGenerationFloor = action.GraphGeneration
			placement.State = "active"
			placement.GraphGroups = nil
		case "partition_cleanup_group":
			if !exists || placement.ConversionCleanup == nil || placement.ConversionCleanup.Generation != action.GraphGeneration || !slices.Contains(placement.ConversionCleanup.Groups, action.Target) {
				return conflict("graph conversion cleanup changed")
			}
			groups := slices.DeleteFunc(slices.Clone(placement.ConversionCleanup.Groups), func(id string) bool { return id == action.Target })
			if len(groups) == 0 {
				placement.ConversionCleanup = nil
			} else {
				placement.ConversionCleanup = &sharding.ConversionCleanup{Generation: action.GraphGeneration, Groups: groups}
			}
		case "graph_group":
			if !exists || placement.Mode != "partitioned" || placement.State != "active" || placement.Epoch != action.Epoch || state.Shards[action.Target].ID == "" || state.Shards[action.Target].Draining {
				return conflict("graph target group is not available")
			}
			found := false
			for _, id := range placement.GraphGroups {
				found = found || id == action.Target
			}
			if !found {
				placement.GraphGroups = append(append([]string(nil), placement.GraphGroups...), action.Target)
				sort.Strings(placement.GraphGroups)
			}
		case "prune_graph_group":
			if !exists || placement.Mode != "partitioned" || placement.State != "active" || placement.Epoch != action.Epoch ||
				action.Target == "" || action.Target == placement.Shard || !state.Shards[action.Target].Draining ||
				(action.CatalogVersion != 0 && action.CatalogVersion != state.Version) {
				return conflict("graph group cannot be pruned")
			}
			placement.GraphGroups = slices.DeleteFunc(slices.Clone(placement.GraphGroups), func(id string) bool { return id == action.Target })
		case "partition_error":
			if !exists || placement.State != "partitioning" || placement.Epoch != action.Epoch || placement.PartitionAttempt != action.PartitionAttempt {
				return conflict("tenant is not partitioning")
			}
			if placement.PartitionError == action.Error {
				return resultJSON(http.StatusOK, placement)
			}
			placement.PartitionError = action.Error
		case "assign":
			if exists {
				if action.Target != "" && action.Target != placement.Shard {
					return conflict("tenant is already assigned; use a move operation")
				}
				return resultJSON(http.StatusOK, placement)
			}
			if action.Target == "" {
				action.Target = selectPlacementShard(state, a.PlacementStrategy)
			}
			if shard, ok := state.Shards[action.Target]; !ok || shard.Draining {
				return conflict("register a data shard before assigning tenants")
			}
			placement = sharding.Placement{Tenant: action.Tenant, Shard: action.Target, Epoch: 1, State: "assigning"}
		case "assigned":
			if !exists || placement.Epoch != action.Epoch || placement.State != "assigning" {
				return conflict("tenant assignment changed")
			}
			placement.State = "active"
		case "move":
			if placement.Mode == "partitioned" || placement.State == "partitioning" {
				return conflict("use graph partition migration for partitioned tenants")
			}
			if !exists || state.Shards[action.Target].ID == "" || state.Shards[action.Target].Draining || action.Target == placement.Shard {
				return conflict("move requires an existing tenant and a different registered target shard")
			}
			if placement.Move != nil {
				if placement.Move.Target == action.Target {
					return resultJSON(http.StatusOK, placement)
				}
				return conflict("another tenant move is still in progress")
			}
			if placement.State != "active" || placement.Epoch == math.MaxUint64 {
				return conflict("tenant is not ready for migration")
			}
			placement.State = "moving"
			placement.Move = &sharding.Move{ID: action.MoveID, Source: placement.Shard, Target: action.Target, Epoch: placement.Epoch + 1, Phase: "copy"}
		case "cutover":
			if !matchesMove(placement, action, "copy") {
				return conflict("move was cancelled or superseded before cutover")
			}
			placement.Shard, placement.Epoch = placement.Move.Target, placement.Move.Epoch
			placement.State, placement.Move.Phase = "activating", "activate"
		case "activated":
			if !matchesMove(placement, action, "activate") {
				return conflict("move is not awaiting activation")
			}
			placement.State, placement.Move.Phase = "active", "cleanup"
		case "cleaned":
			if !matchesMove(placement, action, "cleanup") {
				return conflict("move is not awaiting cleanup")
			}
			placement.Move = nil
		case "cancel":
			if placement.Move == nil || placement.Move.Phase != "copy" {
				return conflict("only a move before cutover can be cancelled")
			}
			placement.State, placement.Move.Phase = "cancelling", "cancel"
		case "cancelled":
			if !matchesMove(placement, action, "discard") {
				return conflict("move is not awaiting cancellation")
			}
			placement.Epoch, placement.State = placement.Move.Epoch, "active"
			placement.Move = nil
		case "thawed":
			if !matchesMove(placement, action, "cancel") {
				return conflict("move is not awaiting source thaw")
			}
			placement.Epoch, placement.State = placement.Move.Epoch, "active"
			placement.Move.Phase = "discard"
		case "move_error":
			if placement.Move == nil || placement.Move.ID != action.MoveID || placement.Move.Phase != action.Phase {
				return conflict("move progressed before its error was recorded")
			}
			placement.Move.Error = action.Error
		default:
			return conflict("unsupported catalog operation")
		}
		if placement.Move != nil && action.Operation != "move_error" {
			placement.Move.Error = ""
		}
		state.Tenants[action.Tenant] = placement
		result = placement
	}
	state.Version++
	data, err := json.Marshal(state)
	if err != nil {
		return nil, err
	}
	if err := a.Files.Put(ctx, path.Join(a.Store.Prefix, "control/sharding/catalog.json"), data); err != nil {
		return nil, err
	}
	a.catalogPending = summarizeCatalog(state)
	a.catalogStatePending = &state
	return resultJSON(http.StatusOK, result)
}

func matchesMove(p sharding.Placement, action sharding.Action, phase string) bool {
	return p.Move != nil && p.Move.ID == action.MoveID && p.Move.Phase == phase
}

// PlacementStrategyFunc selects a target shard ID for a newly assigned tenant.
type PlacementStrategyFunc func(state sharding.Catalog) string

var (
	placementStrategyMu sync.RWMutex
	placementStrategies = map[string]PlacementStrategyFunc{
		"tenant_count": leastPopulatedShard,
		"round_robin":  roundRobinShard,
	}
)

// RegisterPlacementStrategy registers a custom catalog shard placement strategy.
func RegisterPlacementStrategy(name string, fn PlacementStrategyFunc) {
	if name == "" || fn == nil {
		return
	}
	placementStrategyMu.Lock()
	placementStrategies[name] = fn
	placementStrategyMu.Unlock()
}

func selectPlacementShard(state sharding.Catalog, strategy string) string {
	placementStrategyMu.RLock()
	fn := placementStrategies[strategy]
	placementStrategyMu.RUnlock()
	if fn != nil {
		return fn(state)
	}
	return leastPopulatedShard(state)
}

func roundRobinShard(state sharding.Catalog) string {
	ids := make([]string, 0, len(state.Shards))
	for id, shard := range state.Shards {
		if !shard.Draining {
			ids = append(ids, id)
		}
	}
	if len(ids) == 0 {
		return ""
	}
	sort.Strings(ids)
	return ids[int(state.Version%uint64(len(ids)))]
}

func leastPopulatedShard(state sharding.Catalog) string {
	counts := make(map[string]int)
	ids := make([]string, 0, len(state.Shards))
	for id, shard := range state.Shards {
		if !shard.Draining {
			ids = append(ids, id)
		}
	}
	for _, tenant := range state.Tenants {
		counts[tenant.Shard]++
	}
	sort.Strings(ids)
	selected := ""
	for _, id := range ids {
		if selected == "" || counts[id] < counts[selected] {
			selected = id
		}
	}
	return selected
}

func (c *Cluster) shardAction(ctx context.Context, action sharding.Action) ([]byte, error) {
	switch action.Operation {
	case "prune_graph_group":
		if c.config.Protocol < partition.GroupTopologyProtocol {
			return resultJSON(http.StatusConflict, map[string]any{"error": "graph group pruning requires catalog Raft protocol 13"})
		}
	case "cancel_partition", "partition_cancelled", "partition_cancel_lost", "partition_cleanup_group":
		if c.config.Protocol < partition.ConversionCancellationProtocol {
			return resultJSON(http.StatusConflict, map[string]any{"error": "conversion cancellation requires catalog Raft protocol 13"})
		}
	case "begin_partition":
		if c.config.Protocol >= partition.ConversionCancellationProtocol {
			action.PartitionAttempt = 1 // Apply assigns the catalog revision to the new attempt.
		}
	}
	if c.config.Protocol < partition.ConversionPreflightProtocol && action.Operation == "partition_preflight_rejected" {
		return resultJSON(http.StatusConflict, map[string]any{"error": "partition preflight rollback requires catalog Raft protocol 13"})
	}
	if c.config.Protocol < 5 && (action.Operation == "begin_partition" || action.Operation == "partition_ready" || action.Operation == "partition_error" || action.Operation == "graph_group") {
		return resultJSON(http.StatusConflict, map[string]any{"error": "graph partitions require catalog Raft protocol 5"})
	}

	if (action.Operation == "stage" || action.Operation == "install") && c.App.MaxSnapshotBytes > 0 {
		if action.Bytes > c.App.MaxSnapshotBytes || int64(action.Part)*sharding.ChunkBytes >= c.App.MaxSnapshotBytes {
			return resultJSON(http.StatusConflict, map[string]any{"error": "migration transfer exceeds snapshot budget"})
		}
	}
	if action.Operation == "stage" && action.Part == 0 {
		if err := c.App.Store.CheckWriteDiskSpace(ctx, max(int64(len(action.Data))*4, action.Bytes*2)); err != nil {
			return nil, err
		}
	}
	cmd, err := newCommand("sharding")
	if err != nil {
		return nil, err
	}
	cmd.Tenant = action.Tenant
	if action.Operation == "move" {
		action.MoveID = cmd.ID
	}
	action.ManagedReceiptTransfer = action.Operation == "install" && c.config.Protocol >= ingestQueueCheckpointProtocol
	cmd.Body, err = json.Marshal(action)
	if err != nil {
		return nil, err
	}
	return c.propose(ctx, cmd)
}

func (c *Cluster) catalogStep(ctx context.Context, p sharding.Placement, operation string) error {
	data, err := c.shardAction(ctx, sharding.Action{Operation: operation, Tenant: p.Tenant, Epoch: p.Epoch, MoveID: p.Move.ID})
	if err != nil {
		return err
	}
	var result httpResult
	if err := json.Unmarshal(data, &result); err != nil {
		return err
	}
	if result.Status >= 400 {
		return fmt.Errorf("catalog transition failed: %s", result.Body)
	}
	return nil
}
