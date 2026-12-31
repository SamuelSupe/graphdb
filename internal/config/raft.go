package config

import (
	"encoding/json"
	"fmt"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/SamuelSupe/graphdb/v2/internal/replication"
)

type RaftConfig struct {
	Protocol               int
	Enabled                bool
	ID                     uint64
	ClusterID              string
	Addr                   string
	Dir                    string
	Peers                  map[uint64]string
	Token                  string
	Bootstrap              bool
	AllowSingleNode        bool
	MinVoters              int
	Tick                   time.Duration
	ElectionTicks          int
	SnapshotEntries        uint64
	MaxSnapshotBytes       int64
	MaxSizePerMsg          int64
	MaxInflightMsgs        int
	ApplyLagLimit          int
	RetainLogTail          int
	SnapshotSendTimeout    time.Duration
	SnapshotMinBytesPerSec int64
	ReadRevokeGrace        time.Duration
	PublicRouteTimeout     time.Duration
	PlacementStrategy      string
	StreamSnapshots        bool
	ShardID                string
	Catalog                bool
	AllowLegacyProtocol    bool
}

func loadRaftConfig(dataDir string) (RaftConfig, error) {
	cfg := RaftConfig{
		Bootstrap:              true,
		Tick:                   100 * time.Millisecond,
		ElectionTicks:          30,
		SnapshotEntries:        1000,
		MaxSnapshotBytes:       512 << 20,
		MaxSizePerMsg:          1 << 20,
		MaxInflightMsgs:        64,
		ApplyLagLimit:          1024,
		RetainLogTail:          256,
		SnapshotSendTimeout:    10 * time.Minute,
		SnapshotMinBytesPerSec: 2 << 20,
		ReadRevokeGrace:        time.Second,
		PublicRouteTimeout:     2 * time.Minute,
		PlacementStrategy:      "tenant_count",
		StreamSnapshots:        true,
	}
	raw := strings.TrimSpace(os.Getenv("GRAPHDB_RAFT_NODE_ID"))
	if raw == "" {
		for _, key := range []string{"GRAPHDB_RAFT_CLUSTER_ID", "GRAPHDB_RAFT_ADDR", "GRAPHDB_RAFT_PEERS", "GRAPHDB_RAFT_TOKEN", "GRAPHDB_RAFT_DIR", "GRAPHDB_RAFT_BOOTSTRAP", "GRAPHDB_RAFT_TICK", "GRAPHDB_RAFT_ELECTION_TICKS", "GRAPHDB_RAFT_SNAPSHOT_ENTRIES", "GRAPHDB_RAFT_MAX_SNAPSHOT_BYTES", "GRAPHDB_RAFT_SHARD_ID", "GRAPHDB_RAFT_CATALOG", "GRAPHDB_RAFT_ALLOW_LEGACY_PROTOCOL", "GRAPHDB_RAFT_STREAM_SNAPSHOTS", "GRAPHDB_RAFT_PROTOCOL_VERSION"} {
			if os.Getenv(key) != "" {
				return cfg, fmt.Errorf("GRAPHDB_RAFT_NODE_ID is required with %s", key)
			}
		}
		return cfg, nil
	}
	cfg.Enabled = true
	id, err := strconv.ParseUint(raw, 10, 64)
	if err != nil || id == 0 {
		return cfg, fmt.Errorf("GRAPHDB_RAFT_NODE_ID must be a positive integer")
	}
	cfg.ID = id
	cfg.ShardID = strings.TrimSpace(os.Getenv("GRAPHDB_RAFT_SHARD_ID"))
	if cfg.ShardID != "" && (strings.ContainsAny(cfg.ShardID, "/\\ \t\r\n") || cfg.ShardID == "." || cfg.ShardID == ".." || len(cfg.ShardID) > 128) {
		return cfg, fmt.Errorf("invalid GRAPHDB_RAFT_SHARD_ID")
	}
	if err := loadBoolEnv("GRAPHDB_RAFT_CATALOG", &cfg.Catalog); err != nil {
		return cfg, err
	}
	if cfg.Catalog && cfg.ShardID != "" {
		return cfg, fmt.Errorf("a Raft group must be either catalog or data shard")
	}
	cfg.ClusterID = strings.TrimSpace(os.Getenv("GRAPHDB_RAFT_CLUSTER_ID"))
	if cfg.ClusterID == "" || strings.ContainsAny(cfg.ClusterID, "/\\ \t\r\n") || cfg.ClusterID == "." || cfg.ClusterID == ".." || len(cfg.ClusterID) > 128 {
		return cfg, fmt.Errorf("GRAPHDB_RAFT_CLUSTER_ID must be a nonempty identifier")
	}
	cfg.Addr = strings.TrimSpace(os.Getenv("GRAPHDB_RAFT_ADDR"))
	if _, _, err := net.SplitHostPort(cfg.Addr); err != nil {
		return cfg, fmt.Errorf("GRAPHDB_RAFT_ADDR must be host:port")
	}
	cfg.Token = os.Getenv("GRAPHDB_RAFT_TOKEN")
	if len(cfg.Token) < 32 {
		return cfg, fmt.Errorf("GRAPHDB_RAFT_TOKEN must contain at least 32 bytes")
	}
	cfg.Dir = getenv("GRAPHDB_RAFT_DIR", filepath.Join(dataDir, ".graphdb-raft"))
	if err := loadBoolEnv("GRAPHDB_RAFT_ALLOW_SINGLE_NODE", &cfg.AllowSingleNode); err != nil {
		return cfg, err
	}
	if err := json.Unmarshal([]byte(os.Getenv("GRAPHDB_RAFT_PEERS")), &cfg.Peers); err != nil {
		return cfg, fmt.Errorf("GRAPHDB_RAFT_PEERS must be a JSON object of node IDs to private HTTP origins: %w", err)
	}
	minPeers := 3
	if cfg.AllowSingleNode {
		minPeers = 1
	}
	if len(cfg.Peers) < minPeers {
		return cfg, fmt.Errorf("Raft requires at least %d peer addresses", minPeers)
	}
	addresses := make(map[string]bool)
	for id, address := range cfg.Peers {
		parsed, err := url.Parse(address)
		if id == 0 || err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" || parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" || (parsed.Path != "" && parsed.Path != "/") {
			return cfg, fmt.Errorf("invalid Raft peer origin for node %d", id)
		}
		canonical := strings.ToLower(parsed.Scheme) + "://" + strings.ToLower(parsed.Host)
		if addresses[canonical] {
			return cfg, fmt.Errorf("Raft peer origins must be unique")
		}
		addresses[canonical] = true
	}
	if cfg.Peers[cfg.ID] == "" {
		return cfg, fmt.Errorf("Raft peers must contain this node's ID")
	}
	if err := loadBoolEnv("GRAPHDB_RAFT_BOOTSTRAP", &cfg.Bootstrap); err != nil {
		return cfg, err
	}
	if err := loadBoolEnv("GRAPHDB_RAFT_ALLOW_LEGACY_PROTOCOL", &cfg.AllowLegacyProtocol); err != nil {
		return cfg, err
	}
	if err := loadBoolEnv("GRAPHDB_RAFT_STREAM_SNAPSHOTS", &cfg.StreamSnapshots); err != nil {
		return cfg, err
	}
	cfg.Protocol = replication.ProtocolVersion
	if err := loadIntEnv("GRAPHDB_RAFT_PROTOCOL_VERSION", &cfg.Protocol); err != nil {
		return cfg, err
	}
	if cfg.Protocol < replication.ProtocolVersion || cfg.Protocol > replication.MaxProtocolVersion {
		return cfg, fmt.Errorf("Raft protocol version must be between %d and %d", replication.ProtocolVersion, replication.MaxProtocolVersion)
	}
	if err := loadDurationEnv("GRAPHDB_RAFT_TICK", &cfg.Tick); err != nil {
		return cfg, err
	}
	if cfg.Tick < 10*time.Millisecond {
		return cfg, fmt.Errorf("Raft tick must be at least 10ms")
	}
	if err := loadIntEnv("GRAPHDB_RAFT_ELECTION_TICKS", &cfg.ElectionTicks); err != nil {
		return cfg, err
	}
	if cfg.ElectionTicks < 2 || cfg.ElectionTicks > 1000 {
		return cfg, fmt.Errorf("Raft election ticks must be between 2 and 1000")
	}
	if raw := os.Getenv("GRAPHDB_RAFT_SNAPSHOT_ENTRIES"); raw != "" {
		count, err := strconv.ParseUint(raw, 10, 64)
		if err != nil || count == 0 {
			return cfg, fmt.Errorf("Raft snapshot entries must be positive")
		}
		cfg.SnapshotEntries = count
	}
	if err := loadBytesEnv("GRAPHDB_RAFT_MAX_SNAPSHOT_BYTES", &cfg.MaxSnapshotBytes); err != nil {
		return cfg, err
	}
	if cfg.MaxSnapshotBytes <= 0 || cfg.MaxSnapshotBytes > 1<<40 {
		return cfg, fmt.Errorf("Raft snapshot budget must be positive and cannot exceed 1 TiB")
	}
	if err := loadIntEnv("GRAPHDB_RAFT_MIN_VOTERS", &cfg.MinVoters); err != nil {
		return cfg, err
	}
	if err := loadBytesEnv("GRAPHDB_RAFT_MAX_SIZE_PER_MSG", &cfg.MaxSizePerMsg); err != nil {
		return cfg, err
	}
	if err := loadIntEnv("GRAPHDB_RAFT_MAX_INFLIGHT_MSGS", &cfg.MaxInflightMsgs); err != nil {
		return cfg, err
	}
	if err := loadIntEnv("GRAPHDB_RAFT_APPLY_LAG_LIMIT", &cfg.ApplyLagLimit); err != nil {
		return cfg, err
	}
	if err := loadIntEnv("GRAPHDB_RAFT_RETAIN_LOG_TAIL", &cfg.RetainLogTail); err != nil {
		return cfg, err
	}
	if err := loadDurationEnv("GRAPHDB_RAFT_SNAPSHOT_SEND_TIMEOUT", &cfg.SnapshotSendTimeout); err != nil {
		return cfg, err
	}
	if err := loadBytesEnv("GRAPHDB_RAFT_SNAPSHOT_MIN_BYTES_PER_SEC", &cfg.SnapshotMinBytesPerSec); err != nil {
		return cfg, err
	}
	if err := loadDurationEnv("GRAPHDB_HA_READ_REVOKE_GRACE", &cfg.ReadRevokeGrace); err != nil {
		return cfg, err
	}
	if err := loadDurationEnv("GRAPHDB_HA_PUBLIC_TIMEOUT", &cfg.PublicRouteTimeout); err != nil {
		return cfg, err
	}
	if strategy := strings.ToLower(strings.TrimSpace(os.Getenv("GRAPHDB_SHARD_PLACEMENT_STRATEGY"))); strategy != "" {
		switch strategy {
		case "tenant_count", "round_robin":
			cfg.PlacementStrategy = strategy
		default:
			return cfg, fmt.Errorf("unsupported GRAPHDB_SHARD_PLACEMENT_STRATEGY %q", strategy)
		}
	}
	return cfg, nil
}
