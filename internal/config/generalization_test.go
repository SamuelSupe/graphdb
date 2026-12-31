package config

import (
	"testing"
	"time"
)

func TestGeneralizationConfigPlumbing(t *testing.T) {
	t.Setenv("GRAPHDB_DATA_DIR", t.TempDir())
	t.Setenv("GRAPHDB_INSTANCE_ID", "custom-raft-node-1")
	t.Setenv("GRAPHDB_RAFT_NODE_ID", "1")
	t.Setenv("GRAPHDB_RAFT_CLUSTER_ID", "cluster-a")
	t.Setenv("GRAPHDB_RAFT_ADDR", "127.0.0.1:18081")
	t.Setenv("GRAPHDB_RAFT_TOKEN", "0123456789abcdef0123456789abcdef")
	t.Setenv("GRAPHDB_RAFT_ALLOW_SINGLE_NODE", "true")
	t.Setenv("GRAPHDB_RAFT_PEERS", `{"1":"https://127.0.0.1:18081"}`)
	t.Setenv("GRAPHDB_RAFT_MIN_VOTERS", "1")
	t.Setenv("GRAPHDB_RAFT_SNAPSHOT_SEND_TIMEOUT", "15m")
	t.Setenv("GRAPHDB_HA_READ_REVOKE_GRACE", "5s")
	t.Setenv("GRAPHDB_HA_PUBLIC_TIMEOUT", "4m")
	t.Setenv("GRAPHDB_SHARD_PLACEMENT_STRATEGY", "round_robin")

	t.Setenv("GRAPHDB_INGEST_WAL_COALESCE_WINDOW", "2ms")
	t.Setenv("GRAPHDB_INGEST_RETRY_INTERVAL", "3s")
	t.Setenv("GRAPHDB_WRITE_BACKPRESSURE_RETRY_AFTER", "4s")
	t.Setenv("GRAPHDB_MAINTENANCE_GC_RUN_BUDGET", "5s")
	t.Setenv("GRAPHDB_MAINTENANCE_GC_MAX_DURATION", "1s")
	t.Setenv("GRAPHDB_MAINTENANCE_GC_CANDIDATE_MAX_DELETES", "512")
	t.Setenv("GRAPHDB_MAINTENANCE_TENANT_TIMEOUT", "5m")
	t.Setenv("GRAPHDB_MAINTENANCE_GC_INODE_PRESSURE_MARGIN_PERCENT", "3")

	t.Setenv("GRAPHDB_DEFAULT_SCHEMA_PRESET", "none")
	t.Setenv("GRAPHDB_ALLOW_BANG_OVERRIDE", "false")
	t.Setenv("GRAPHDB_GOVERNANCE_MODE", "minimal")
	t.Setenv("GRAPHDB_STRICT_CONTENT_HASH", "true")
	t.Setenv("GRAPHDB_PARQUET_COMPRESSION", "zstd")
	t.Setenv("GRAPHDB_PARQUET_DICTIONARY", "true")
	t.Setenv("GRAPHDB_TEMP_DIR", "/tmp/graphdb-custom-tmp")
	t.Setenv("GRAPHDB_GRAPH_READ_CACHE_MAX_BYTES", "64MiB")
	t.Setenv("GRAPHDB_CORS_ALLOWED_ORIGINS", "https://app.example.com, https://admin.example.com")
	t.Setenv("GRAPHDB_ALLOW_AUTH_TOKEN_FOR_ADMIN", "true")

	t.Setenv("GRAPHDB_QUERY_MAX_LIMIT", "2500")
	t.Setenv("GRAPHDB_QUERY_MAX_DEPTH", "24")
	t.Setenv("GRAPHDB_QUERY_CLAMP_OVERSIZED", "false")
	t.Setenv("GRAPHDB_QUERY_RANGE_SCAN_SELECTIVITY", "0.25")
	t.Setenv("GRAPHDB_QUERY_SORT_COST_MODEL", "nlogn")

	t.Setenv("GRAPHDB_OTLP_SAMPLE_RATIO", "0.1")
	t.Setenv("GRAPHDB_METRICS_MAX_TENANT_LABELS", "4096")
	t.Setenv("GRAPHDB_METRICS_MAX_SOURCE_LABELS", "512")
	t.Setenv("GRAPHDB_INDEX_HEALTH_MAX_TENANTS", "8192")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() failed: %v", err)
	}
	if cfg.InstanceID != "custom-raft-node-1" {
		t.Fatalf("InstanceID = %q, want custom-raft-node-1 (must not be overwritten by Raft)", cfg.InstanceID)
	}
	if !cfg.Raft.AllowSingleNode || cfg.Raft.MinVoters != 1 || cfg.Raft.ReadRevokeGrace != 5*time.Second || cfg.Raft.PublicRouteTimeout != 4*time.Minute || cfg.Raft.PlacementStrategy != "round_robin" {
		t.Fatalf("unexpected Raft config: %+v", cfg.Raft)
	}
	if cfg.IngestWALCoalesceWindow != 2*time.Millisecond || cfg.IngestRetryInterval != 3*time.Second || cfg.WriteBackpressureRetryAfter != 4*time.Second {
		t.Fatalf("unexpected ingest/backpressure timings: coalesce=%v retry=%v backpressure=%v", cfg.IngestWALCoalesceWindow, cfg.IngestRetryInterval, cfg.WriteBackpressureRetryAfter)
	}
	if cfg.MaintenanceGC.RunBudget != 5*time.Second || cfg.MaintenanceGC.MaxDuration != time.Second || cfg.MaintenanceGC.CandidateMaxDeletes != 512 || cfg.MaintenanceGC.TenantTimeout != 5*time.Minute || cfg.MaintenanceGC.InodePressureMarginPercent != 3 {
		t.Fatalf("unexpected MaintenanceGC: %+v", cfg.MaintenanceGC)
	}
	if cfg.DefaultSchemaPreset != "none" || cfg.AllowBangOverride || cfg.GovernanceMode != "minimal" || !cfg.StrictContentHash || cfg.ParquetCompression != "zstd" || !cfg.ParquetDictionary {
		t.Fatalf("unexpected domain/storage flags: preset=%q bang=%v gov=%q strict=%v comp=%q dict=%v", cfg.DefaultSchemaPreset, cfg.AllowBangOverride, cfg.GovernanceMode, cfg.StrictContentHash, cfg.ParquetCompression, cfg.ParquetDictionary)
	}
	if len(cfg.CORSAllowedOrigins) != 2 || !cfg.AllowAuthTokenForAdmin {
		t.Fatalf("unexpected HTTP security config: cors=%v allowAuthForAdmin=%v", cfg.CORSAllowedOrigins, cfg.AllowAuthTokenForAdmin)
	}
	if cfg.QueryLimits.MaxLimit != 2500 || cfg.QueryLimits.MaxDepth != 24 || cfg.QueryLimits.ClampOversizedRequests == nil || *cfg.QueryLimits.ClampOversizedRequests || cfg.QueryLimits.RangeScanSelectivity != 0.25 || cfg.QueryLimits.SortCostModel != "nlogn" {
		t.Fatalf("unexpected QueryLimits: %+v", cfg.QueryLimits)
	}
	if cfg.OTLPSampleRatio != 0.1 || cfg.MetricsMaxTenantLabels != 4096 || cfg.MetricsMaxSourceLabels != 512 || cfg.IndexHealthMaxTenants != 8192 {
		t.Fatalf("unexpected observability config: sample=%v tenants=%d sources=%d health=%d", cfg.OTLPSampleRatio, cfg.MetricsMaxTenantLabels, cfg.MetricsMaxSourceLabels, cfg.IndexHealthMaxTenants)
	}
}

func TestRouterSupportsHTTPSPeersAndTenantLimits(t *testing.T) {
	t.Setenv("GRAPHDB_ROUTER_TOKEN", "0123456789abcdef0123456789abcdef")
	t.Setenv("GRAPHDB_ROUTER_CATALOG_CLUSTER_ID", "catalog-cluster")
	t.Setenv("GRAPHDB_ROUTER_CATALOG_PEERS", `{"1":"https://c1:8081","2":"https://c2:8081","3":"https://c3:8081"}`)
	t.Setenv("GRAPHDB_ROUTER_GRAPH_TENANT_READS", "16")
	t.Setenv("GRAPHDB_ROUTER_GRAPH_TENANT_WRITES", "4")
	t.Setenv("GRAPHDB_ROUTER_PLACEMENT_CACHE_SIZE", "8192")
	t.Setenv("GRAPHDB_ROUTER_PLACEMENT_TTL", "15s")
	t.Setenv("GRAPHDB_ROUTER_PROXY_CACHE_SIZE", "512")

	cfg, err := LoadRouter()
	if err != nil {
		t.Fatalf("LoadRouter() with HTTPS peers failed: %v", err)
	}
	if cfg.GraphLimits.TenantReads != 16 || cfg.GraphLimits.TenantWrites != 4 || cfg.PlacementCacheSize != 8192 || cfg.PlacementTTL != 15*time.Second || cfg.ProxyCacheSize != 512 {
		t.Fatalf("unexpected router config: %+v", cfg)
	}
}
