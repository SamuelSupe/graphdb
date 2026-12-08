package config

import (
	"strings"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v2/internal/storage"
)

func TestLoadInodeAdmissionPolicy(t *testing.T) {
	setLocalConfigEnv(t)
	t.Setenv("GRAPHDB_DISK_MIN_FREE_INODES", "2048")
	t.Setenv("GRAPHDB_DISK_MIN_FREE_INODES_PERCENT", "8")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	policy := cfg.DiskSpacePolicy()
	if policy.MinFreeInodes != 2048 || policy.MinFreeInodesPercent != 8 || cfg.IngestServiceConfig().WAL.DiskSpace != policy {
		t.Fatalf("inode admission configuration not propagated: %+v", cfg)
	}
	for _, setting := range []struct{ key, value string }{
		{"GRAPHDB_DISK_MIN_FREE_INODES", "-1"},
		{"GRAPHDB_DISK_MIN_FREE_INODES_PERCENT", "-1"},
		{"GRAPHDB_DISK_MIN_FREE_INODES_PERCENT", "100"},
	} {
		t.Run(setting.key+setting.value, func(t *testing.T) {
			t.Setenv(setting.key, setting.value)
			if _, err := Load(); err == nil {
				t.Fatal("invalid inode floor accepted")
			}
		})
	}
}

func TestLoadMaintenanceGCPolicy(t *testing.T) {
	setLocalConfigEnv(t)
	const prefix = "GRAPHDB_MAINTENANCE_GC_"
	t.Setenv(prefix+"MAX_DELETES", "5000")
	t.Setenv(prefix+"RUN_BUDGET", "1500ms")
	t.Setenv(prefix+"CONTINUATION_INTERVAL", "300ms")
	t.Setenv(prefix+"INODE_PRESSURE_INTERVAL", "0")
	t.Setenv(prefix+"INODE_PRESSURE_MULTIPLIER", "3")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	gc := cfg.MaintenanceGC
	if gc.MaxDeletes != 5000 || gc.RunBudget != 1500*time.Millisecond || gc.ContinuationInterval != 300*time.Millisecond || gc.InodePressureInterval != 0 || gc.InodePressureMultiplier != 3 {
		t.Fatalf("unexpected maintenance GC policy: %+v", gc)
	}
	for _, setting := range []struct{ key, value string }{
		{"MAX_DELETES", "0"},
		{"RUN_BUDGET", "0s"},
		{"CONTINUATION_INTERVAL", "0s"},
		{"INODE_PRESSURE_INTERVAL", "-1s"},
		{"INODE_PRESSURE_MULTIPLIER", "0"},
	} {
		t.Run(setting.key, func(t *testing.T) {
			key := prefix + setting.key
			t.Setenv(key, setting.value)
			if _, err := Load(); err == nil || !strings.Contains(err.Error(), key) {
				t.Fatalf("expected validation error for %s: %v", key, err)
			}
		})
	}
}

func TestLoadSupportsStandaloneAndRaftIngestion(t *testing.T) {
	for _, mode := range []string{"direct", "wal"} {
		t.Run(mode, func(t *testing.T) {
			setLocalConfigEnv(t)
			t.Setenv("GRAPHDB_MODE", "")
			t.Setenv("GRAPHDB_INGEST_MODE", mode)
			cfg, err := Load()
			if err != nil || cfg.Raft.Enabled || cfg.Mode != "all" || cfg.IngestMode != mode {
				t.Fatalf("standalone configuration = %+v, %v", cfg.Raft, err)
			}
			t.Setenv("GRAPHDB_RAFT_NODE_ID", "1")
			t.Setenv("GRAPHDB_RAFT_CLUSTER_ID", "test")
			t.Setenv("GRAPHDB_RAFT_ADDR", ":8081")
			t.Setenv("GRAPHDB_RAFT_PEERS", `{"1":"http://node1:8081","2":"http://node2:8081","3":"http://node3:8081"}`)
			t.Setenv("GRAPHDB_RAFT_TOKEN", "01234567890123456789012345678901")
			cfg, err = Load()
			if err != nil || !cfg.Raft.Enabled || cfg.IngestMode != mode {
				t.Fatalf("Raft configuration = %+v, %v", cfg.Raft, err)
			}
			if cfg.Raft.Tick != 100*time.Millisecond || cfg.Raft.ElectionTicks != 30 {
				t.Fatalf("Raft timing defaults = %+v", cfg.Raft)
			}
			t.Setenv("GRAPHDB_DISK_SYNC_MODE", "async")
			if _, err := Load(); err == nil {
				t.Fatal("Raft accepted disabled disk sync")
			}
			t.Setenv("GRAPHDB_DISK_SYNC_MODE", "")
			for _, value := range []string{"0", "1", "1001", "invalid"} {
				t.Setenv("GRAPHDB_RAFT_ELECTION_TICKS", value)
				if _, err := Load(); err == nil {
					t.Fatalf("invalid election ticks %q were accepted", value)
				}
			}
			t.Setenv("GRAPHDB_RAFT_ELECTION_TICKS", "10")
			cfg, err = Load()
			if err != nil || cfg.Raft.ElectionTicks != 10 || cfg.Raft.Tick != 100*time.Millisecond {
				t.Fatalf("independent election tuning = %+v, %v", cfg.Raft, err)
			}
			t.Setenv("GRAPHDB_RAFT_SHARD_ID", "data-a")
			cfg, err = Load()
			if err != nil || cfg.Raft.ShardID != "data-a" || cfg.Raft.Catalog {
				t.Fatalf("data shard configuration = %+v, %v", cfg.Raft, err)
			}
			t.Setenv("GRAPHDB_RAFT_CATALOG", "true")
			if _, err := Load(); err == nil {
				t.Fatal("one group accepted both catalog and data roles")
			}
			t.Setenv("GRAPHDB_RAFT_SHARD_ID", "")
			cfg, err = Load()
			if err != nil || !cfg.Raft.Catalog {
				t.Fatalf("catalog configuration = %+v, %v", cfg.Raft, err)
			}
		})
	}
}

func TestLoadRejectsAsyncDiskModeWithSyncWAL(t *testing.T) {
	setLocalConfigEnv(t)
	t.Setenv("GRAPHDB_DISK_SYNC_MODE", "async")
	t.Setenv("GRAPHDB_INGEST_MODE", "wal")
	t.Setenv("GRAPHDB_INGEST_WAL_DURABILITY", "sync")
	if _, err := Load(); err == nil {
		t.Fatal("sync WAL accepted disabled disk sync")
	}
	t.Setenv("GRAPHDB_INGEST_WAL_DURABILITY", "os")
	if _, err := Load(); err != nil {
		t.Fatalf("standalone OS-acknowledged WAL rejected async disk sync: %v", err)
	}
}

func TestLoadRouterRequiresProtectedCatalog(t *testing.T) {
	setLocalConfigEnv(t)
	t.Setenv("GRAPHDB_ROUTER_TOKEN", "01234567890123456789012345678901")
	t.Setenv("GRAPHDB_ROUTER_CATALOG_CLUSTER_ID", "catalog")
	t.Setenv("GRAPHDB_ROUTER_CATALOG_PEERS", `{"1":"http://meta1:8081","2":"http://meta2:8081","3":"http://meta3:8081"}`)
	if _, err := LoadRouter(); err != nil {
		t.Fatal(err)
	}
	t.Setenv("GRAPHDB_ROUTER_TOKEN", "short")
	if _, err := LoadRouter(); err == nil {
		t.Fatal("router accepted an unprotected catalog connection")
	}
	t.Setenv("GRAPHDB_ROUTER_TOKEN", "01234567890123456789012345678901")
	t.Setenv("GRAPHDB_ROUTER_CATALOG_PEERS", `{"1":"http://meta1:8081","2":"http://meta1:8081/","3":"http://meta3:8081"}`)
	if _, err := LoadRouter(); err == nil {
		t.Fatal("router accepted duplicate catalog origins")
	}
}

func TestLoadRouterGraphAdmissionLimits(t *testing.T) {
	setLocalConfigEnv(t)
	t.Setenv("GRAPHDB_ROUTER_TOKEN", "01234567890123456789012345678901")
	t.Setenv("GRAPHDB_ROUTER_CATALOG_CLUSTER_ID", "catalog")
	t.Setenv("GRAPHDB_ROUTER_CATALOG_PEERS", `{"1":"http://meta1:8081","2":"http://meta2:8081","3":"http://meta3:8081"}`)
	t.Setenv("GRAPHDB_ROUTER_GRAPH_READS_PER_SHARD", "12")
	t.Setenv("GRAPHDB_ROUTER_GRAPH_WRITES_PER_SHARD", "3")
	t.Setenv("GRAPHDB_ROUTER_GRAPH_QUEUE_WAIT", "0s")
	cfg, err := LoadRouter()
	if err != nil || cfg.GraphLimits.Reads != 12 || cfg.GraphLimits.Writes != 3 || cfg.GraphLimits.Wait != 0 {
		t.Fatalf("loaded limits %+v (%v)", cfg.GraphLimits, err)
	}
	t.Setenv("GRAPHDB_ROUTER_GRAPH_QUEUE_WAIT", "2s")
	if _, err := LoadRouter(); err == nil {
		t.Fatal("router accepted an unbounded queue wait")
	}
}

func TestLoadRejectsRaftTuningWithoutNodeIdentity(t *testing.T) {
	for _, setting := range []struct{ key, value string }{{"GRAPHDB_RAFT_TICK", "200ms"}, {"GRAPHDB_RAFT_ELECTION_TICKS", "30"}} {
		t.Run(setting.key, func(t *testing.T) {
			setLocalConfigEnv(t)
			t.Setenv(setting.key, setting.value)
			if _, err := Load(); err == nil {
				t.Fatal("partial Raft configuration silently selected standalone mode")
			}
		})
	}
}

func TestLoadRejectsNegativeQueryAdmissionLimits(t *testing.T) {
	cases := []string{
		"GRAPHDB_QUERY_MAX_CONCURRENT",
		"GRAPHDB_QUERY_MAX_PER_TENANT",
		"GRAPHDB_READ_MAX_CONCURRENT",
		"GRAPHDB_READ_MAX_PER_TENANT",
		"GRAPHDB_READ_OBJECT_MAX_CONCURRENT",
		"GRAPHDB_PARQUET_DECODE_MAX_CONCURRENT",
		"GRAPHDB_READER_CACHE_MAX_TENANTS",
		"GRAPHDB_READER_CACHE_MAX_BYTES",
		"GRAPHDB_WRITE_MAX_CONCURRENT",
		"GRAPHDB_WRITE_MAX_PER_TENANT",
		"GRAPHDB_WRITE_OBJECT_ERROR_THRESHOLD",
		"GRAPHDB_WRITE_CAS_CONFLICT_THRESHOLD",
		"GRAPHDB_WRITE_MAX_COMMIT_TAIL",
		"GRAPHDB_WRITE_MAX_OBJECTS_PER_TENANT",
		"GRAPHDB_WRITE_MAX_BYTES_PER_TENANT",
		"GRAPHDB_WRITE_MAX_ENTITIES_PER_TENANT",
		"GRAPHDB_WRITE_MAX_EDGES_PER_TENANT",
		"GRAPHDB_WRITE_CACHE_MAX_BYTES",
		"GRAPHDB_WRITER_OBJECT_CACHE_MAX_BYTES",
		"GRAPHDB_WRITER_OBJECT_CACHE_MAX_KEYS",
		"GRAPHDB_READER_INDEX_CACHE_ENTRIES",
		"GRAPHDB_READER_INDEX_CACHE_MAX_BYTES",
		"GRAPHDB_ENTITY_PAGE_PACK_MAX_BYTES",
	}
	for _, key := range cases {
		t.Run(key, func(t *testing.T) {
			setLocalConfigEnv(t)
			t.Setenv(key, "-1")
			_, err := Load()
			if err == nil || !strings.Contains(err.Error(), key+" must be >= 0") {
				t.Fatalf("Load err = %v, want %s validation", err, key)
			}
		})
	}
}

func TestLoadParsesReaderCacheCapacity(t *testing.T) {
	setLocalConfigEnv(t)
	t.Setenv("GRAPHDB_READER_CACHE_MAX_TENANTS", "23")
	t.Setenv("GRAPHDB_READER_CACHE_MAX_BYTES", "96MiB")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ReaderCacheMaxTenants != 23 || cfg.ReaderCacheMaxBytes != 96*1024*1024 {
		t.Fatalf("reader cache capacity = %d/%d", cfg.ReaderCacheMaxTenants, cfg.ReaderCacheMaxBytes)
	}
}

func TestLoadKeepsPprofDisabledByDefault(t *testing.T) {
	setLocalConfigEnv(t)
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.PprofEnabled || cfg.AdminAddr != "" {
		t.Fatalf("admin defaults = addr %q pprof %t, want empty/false", cfg.AdminAddr, cfg.PprofEnabled)
	}
}

func TestLoadRejectsSharedDataAndAdminListener(t *testing.T) {
	setLocalConfigEnv(t)
	t.Setenv("GRAPHDB_ADDR", "127.0.0.1:8080")
	t.Setenv("GRAPHDB_ADMIN_ADDR", "127.0.0.1:8080")
	if _, err := Load(); err == nil || !strings.Contains(err.Error(), "must differ") {
		t.Fatalf("Load err = %v, want distinct listener validation", err)
	}
}

func TestLoadAllowsZeroQueryAdmissionLimits(t *testing.T) {
	setLocalConfigEnv(t)
	t.Setenv("GRAPHDB_QUERY_MAX_CONCURRENT", "0")
	t.Setenv("GRAPHDB_QUERY_MAX_PER_TENANT", "0")
	t.Setenv("GRAPHDB_READ_MAX_CONCURRENT", "0")
	t.Setenv("GRAPHDB_READ_MAX_PER_TENANT", "0")
	t.Setenv("GRAPHDB_READ_OBJECT_MAX_CONCURRENT", "0")
	t.Setenv("GRAPHDB_PARQUET_DECODE_MAX_CONCURRENT", "0")
	t.Setenv("GRAPHDB_READER_CACHE_LOAD_MAX_CONCURRENT", "0")
	t.Setenv("GRAPHDB_WRITE_MAX_CONCURRENT", "0")
	t.Setenv("GRAPHDB_WRITE_MAX_PER_TENANT", "0")
	t.Setenv("GRAPHDB_WRITE_OBJECT_ERROR_THRESHOLD", "0")
	t.Setenv("GRAPHDB_WRITE_CAS_CONFLICT_THRESHOLD", "0")
	t.Setenv("GRAPHDB_WRITE_MAX_COMMIT_TAIL", "0")
	t.Setenv("GRAPHDB_WRITE_MAX_OBJECTS_PER_TENANT", "0")
	t.Setenv("GRAPHDB_WRITE_MAX_BYTES_PER_TENANT", "0")
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.QueryMaxConcurrent != 0 || cfg.QueryMaxPerTenant != 0 {
		t.Fatalf("query limits = %d/%d, want 0/0", cfg.QueryMaxConcurrent, cfg.QueryMaxPerTenant)
	}
	if cfg.ReadMaxConcurrent != 0 || cfg.ReadMaxPerTenant != 0 || cfg.ReadObjectMaxConcurrent != 0 || cfg.ParquetDecodeMaxConcurrent != 0 || cfg.ReaderCacheLoadMaxConcurrent != 0 {
		t.Fatalf("read limits = %#v, want zeros", cfg)
	}
	if cfg.WriteMaxConcurrent != 0 || cfg.WriteMaxPerTenant != 0 || cfg.WriteObjectErrorThreshold != 0 || cfg.WriteCASConflictThreshold != 0 || cfg.WriteMaxCommitTail != 0 || cfg.WriteMaxObjectsPerTenant != 0 || cfg.WriteMaxBytesPerTenant != 0 {
		t.Fatalf("write limits = %#v, want zeros", cfg)
	}
}

func TestLoadRejectsNegativeDurations(t *testing.T) {
	cases := []string{
		"GRAPHDB_POLL_INTERVAL",
		"GRAPHDB_READER_CACHE_IDLE_TTL",
		"GRAPHDB_READER_CACHE_LOAD_TIMEOUT",
		"GRAPHDB_READER_CACHE_LOAD_QUEUE_TIMEOUT",
		"GRAPHDB_QUERY_QUEUE_TIMEOUT",
		"GRAPHDB_READ_QUEUE_TIMEOUT",
		"GRAPHDB_WRITE_QUEUE_TIMEOUT",
		"GRAPHDB_WRITE_EXECUTION_TIMEOUT",
		"GRAPHDB_WRITE_OBJECT_LATENCY_THRESHOLD",
		"GRAPHDB_WRITE_OBJECT_ERROR_WINDOW",
		"GRAPHDB_WRITE_CAS_CONFLICT_WINDOW",
		"GRAPHDB_MAINTENANCE_INTERVAL",
		"GRAPHDB_TENANT_USAGE_CACHE_TTL",
		"GRAPHDB_READER_CATCHUP_TIMEOUT",
		"GRAPHDB_READINESS_TIMEOUT",
		"GRAPHDB_FAULT_OBJECT_READ_DELAY",
		"GRAPHDB_WRITER_OBJECT_CACHE_NEGATIVE_TTL",
	}
	for _, key := range cases {
		t.Run(key, func(t *testing.T) {
			setLocalConfigEnv(t)
			t.Setenv(key, "-1s")
			_, err := Load()
			if err == nil || !strings.Contains(err.Error(), key+" must be >= 0") {
				t.Fatalf("Load err = %v, want %s validation", err, key)
			}
		})
	}
}

func TestLoadAllowsZeroDurations(t *testing.T) {
	setLocalConfigEnv(t)
	t.Setenv("GRAPHDB_POLL_INTERVAL", "0")
	t.Setenv("GRAPHDB_READER_CACHE_IDLE_TTL", "0")
	t.Setenv("GRAPHDB_READER_CACHE_LOAD_TIMEOUT", "0")
	t.Setenv("GRAPHDB_READER_CACHE_LOAD_QUEUE_TIMEOUT", "0")
	t.Setenv("GRAPHDB_QUERY_QUEUE_TIMEOUT", "0")
	t.Setenv("GRAPHDB_READ_QUEUE_TIMEOUT", "0")
	t.Setenv("GRAPHDB_WRITE_QUEUE_TIMEOUT", "0")
	t.Setenv("GRAPHDB_WRITE_EXECUTION_TIMEOUT", "0")
	t.Setenv("GRAPHDB_WRITE_OBJECT_LATENCY_THRESHOLD", "0")
	t.Setenv("GRAPHDB_WRITE_OBJECT_ERROR_WINDOW", "0")
	t.Setenv("GRAPHDB_WRITE_CAS_CONFLICT_WINDOW", "0")
	t.Setenv("GRAPHDB_MAINTENANCE_INTERVAL", "0")
	t.Setenv("GRAPHDB_TENANT_USAGE_CACHE_TTL", "0")
	t.Setenv("GRAPHDB_READER_CATCHUP_TIMEOUT", "0")
	t.Setenv("GRAPHDB_FAULT_OBJECT_READ_DELAY", "0")
	t.Setenv("GRAPHDB_WRITER_OBJECT_CACHE_NEGATIVE_TTL", "0")
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.PollInterval != 0 || cfg.ReaderCacheIdleTTL != 0 || cfg.ReaderCacheLoadTimeout != 0 || cfg.ReaderCacheLoadQueueTimeout != 0 || cfg.QueryQueueTimeout != 0 || cfg.ReadQueueTimeout != 0 {
		t.Fatalf("read durations = %#v, want zeros", cfg)
	}
	if cfg.WriteQueueTimeout != 0 || cfg.WriteExecutionTimeout != 0 || cfg.WriteObjectLatencyThreshold != 0 || cfg.WriteObjectErrorWindow != 0 || cfg.WriteCASConflictWindow != 0 {
		t.Fatalf("write durations = %s/%s/%s/%s/%s, want 0/0/0/0/0", cfg.WriteQueueTimeout, cfg.WriteExecutionTimeout, cfg.WriteObjectLatencyThreshold, cfg.WriteObjectErrorWindow, cfg.WriteCASConflictWindow)
	}
	if cfg.MaintenanceInterval != 0 {
		t.Fatalf("maintenance interval = %s, want 0", cfg.MaintenanceInterval)
	}
	if cfg.TenantUsageCacheTTL != 0 {
		t.Fatalf("tenant usage cache ttl = %s, want 0", cfg.TenantUsageCacheTTL)
	}
	if cfg.ReaderCatchupTimeout != 0 {
		t.Fatalf("reader catchup timeout = %s, want 0", cfg.ReaderCatchupTimeout)
	}
	if cfg.WriterObjectCacheNegativeTTL != 0 {
		t.Fatalf("writer object cache negative ttl = %s, want 0", cfg.WriterObjectCacheNegativeTTL)
	}
}

func TestLoadParsesPositiveDurations(t *testing.T) {
	setLocalConfigEnv(t)
	t.Setenv("GRAPHDB_POLL_INTERVAL", "500ms")
	t.Setenv("GRAPHDB_READER_CACHE_IDLE_TTL", "12m")
	t.Setenv("GRAPHDB_READER_CACHE_LOAD_TIMEOUT", "40s")
	t.Setenv("GRAPHDB_READER_CACHE_LOAD_QUEUE_TIMEOUT", "175ms")
	t.Setenv("GRAPHDB_QUERY_QUEUE_TIMEOUT", "3s")
	t.Setenv("GRAPHDB_READ_QUEUE_TIMEOUT", "250ms")
	t.Setenv("GRAPHDB_WRITE_QUEUE_TIMEOUT", "150ms")
	t.Setenv("GRAPHDB_WRITE_EXECUTION_TIMEOUT", "9s")
	t.Setenv("GRAPHDB_WRITE_OBJECT_LATENCY_THRESHOLD", "750ms")
	t.Setenv("GRAPHDB_WRITE_OBJECT_ERROR_WINDOW", "6s")
	t.Setenv("GRAPHDB_WRITE_CAS_CONFLICT_WINDOW", "4s")
	t.Setenv("GRAPHDB_MAINTENANCE_INTERVAL", "7s")
	t.Setenv("GRAPHDB_TENANT_USAGE_CACHE_TTL", "45s")
	t.Setenv("GRAPHDB_READER_CATCHUP_TIMEOUT", "850ms")
	t.Setenv("GRAPHDB_FAULT_OBJECT_READ_DELAY", "25ms")
	t.Setenv("GRAPHDB_WRITER_OBJECT_CACHE_NEGATIVE_TTL", "3m")
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.PollInterval != 500*time.Millisecond || cfg.ReaderCacheIdleTTL != 12*time.Minute || cfg.ReaderCacheLoadTimeout != 40*time.Second || cfg.ReaderCacheLoadQueueTimeout != 175*time.Millisecond || cfg.QueryQueueTimeout != 3*time.Second || cfg.ReadQueueTimeout != 250*time.Millisecond {
		t.Fatalf("read durations = %#v", cfg)
	}
	if cfg.WriteQueueTimeout != 150*time.Millisecond || cfg.WriteExecutionTimeout != 9*time.Second || cfg.WriteObjectLatencyThreshold != 750*time.Millisecond || cfg.WriteObjectErrorWindow != 6*time.Second || cfg.WriteCASConflictWindow != 4*time.Second {
		t.Fatalf("write durations = %s/%s/%s/%s/%s", cfg.WriteQueueTimeout, cfg.WriteExecutionTimeout, cfg.WriteObjectLatencyThreshold, cfg.WriteObjectErrorWindow, cfg.WriteCASConflictWindow)
	}
	if cfg.MaintenanceInterval != 7*time.Second {
		t.Fatalf("maintenance interval = %s, want 7s", cfg.MaintenanceInterval)
	}
	if cfg.TenantUsageCacheTTL != 45*time.Second {
		t.Fatalf("tenant usage cache ttl = %s, want 45s", cfg.TenantUsageCacheTTL)
	}
	if cfg.ReaderCatchupTimeout != 850*time.Millisecond {
		t.Fatalf("reader catchup timeout = %s, want 850ms", cfg.ReaderCatchupTimeout)
	}
	if cfg.FaultObjectReadDelay != 25*time.Millisecond {
		t.Fatalf("fault read delay = %s, want 25ms", cfg.FaultObjectReadDelay)
	}
	if cfg.WriterObjectCacheNegativeTTL != 3*time.Minute {
		t.Fatalf("writer object cache negative ttl = %s, want 3m", cfg.WriterObjectCacheNegativeTTL)
	}
}

func TestLoadParsesWriteBackpressureConfig(t *testing.T) {
	setLocalConfigEnv(t)
	t.Setenv("GRAPHDB_WRITE_MAX_CONCURRENT", "9")
	t.Setenv("GRAPHDB_WRITE_MAX_PER_TENANT", "1")
	t.Setenv("GRAPHDB_WRITE_OBJECT_ERROR_THRESHOLD", "3")
	t.Setenv("GRAPHDB_WRITE_CAS_CONFLICT_THRESHOLD", "7")
	t.Setenv("GRAPHDB_WRITE_MAX_COMMIT_TAIL", "11")
	t.Setenv("GRAPHDB_WRITE_MAX_OBJECTS_PER_TENANT", "303")
	t.Setenv("GRAPHDB_WRITE_MAX_BYTES_PER_TENANT", "4040")
	t.Setenv("GRAPHDB_WRITE_MAX_ENTITIES_PER_TENANT", "101")
	t.Setenv("GRAPHDB_WRITE_MAX_EDGES_PER_TENANT", "202")
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.WriteMaxConcurrent != 9 || cfg.WriteMaxPerTenant != 1 || cfg.WriteObjectErrorThreshold != 3 || cfg.WriteCASConflictThreshold != 7 || cfg.WriteMaxCommitTail != 11 {
		t.Fatalf("write limits = %#v", cfg)
	}
	backpressure := cfg.BackpressureConfig()
	if backpressure.MaxObjectsPerTenant != 303 || backpressure.MaxBytesPerTenant != 4040 || backpressure.MaxEntitiesPerTenant != 101 || backpressure.MaxEdgesPerTenant != 202 {
		t.Fatalf("backpressure config = %#v", backpressure)
	}
}

func TestLoadAllowsWriteRequestPipeliningPerTenant(t *testing.T) {
	setLocalConfigEnv(t)
	t.Setenv("GRAPHDB_WRITE_MAX_PER_TENANT", "4")
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.WriteMaxPerTenant != 4 {
		t.Fatalf("WriteMaxPerTenant = %d, want 4", cfg.WriteMaxPerTenant)
	}
}

func TestLoadParsesWriterObjectCacheConfig(t *testing.T) {
	setLocalConfigEnv(t)
	t.Setenv("GRAPHDB_WRITER_OBJECT_CACHE", "false")
	t.Setenv("GRAPHDB_WRITER_OBJECT_CACHE_MAX_BYTES", "64MiB")
	t.Setenv("GRAPHDB_WRITER_OBJECT_CACHE_MAX_KEYS", "1234")
	t.Setenv("GRAPHDB_WRITER_OBJECT_CACHE_NEGATIVE_TTL", "45s")
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.WriterObjectCache {
		t.Fatalf("writer object cache enabled = true, want false")
	}
	if cfg.WriterObjectCacheMaxBytes != 64*1024*1024 || cfg.WriterObjectCacheMaxKeys != 1234 || cfg.WriterObjectCacheNegativeTTL != 45*time.Second {
		t.Fatalf("writer object cache config = %#v", cfg.WriterObjectCacheConfig())
	}
}

func TestLoadParsesWriteCacheMemoryLimit(t *testing.T) {
	setLocalConfigEnv(t)
	t.Setenv("GRAPHDB_WRITE_CACHE_MAX_BYTES", "96MiB")
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.WriteCacheMaxBytes != 96*1024*1024 {
		t.Fatalf("write cache max bytes = %d, want %d", cfg.WriteCacheMaxBytes, 96*1024*1024)
	}
}

func TestLoadRejectsInvalidWriteCacheMemoryLimit(t *testing.T) {
	setLocalConfigEnv(t)
	t.Setenv("GRAPHDB_WRITE_CACHE_MAX_BYTES", "96XB")
	_, err := Load()
	if err == nil || !strings.Contains(err.Error(), "GRAPHDB_WRITE_CACHE_MAX_BYTES must be a byte size") {
		t.Fatalf("Load err = %v, want write cache byte validation", err)
	}
}

func TestLoadRejectsInvalidWriterObjectCacheToggle(t *testing.T) {
	setLocalConfigEnv(t)
	t.Setenv("GRAPHDB_WRITER_OBJECT_CACHE", "maybe")
	_, err := Load()
	if err == nil || !strings.Contains(err.Error(), "GRAPHDB_WRITER_OBJECT_CACHE must be a boolean") {
		t.Fatalf("Load err = %v, want writer object cache bool validation", err)
	}
}

func TestLoadRejectsInvalidWriterObjectCacheBytes(t *testing.T) {
	setLocalConfigEnv(t)
	t.Setenv("GRAPHDB_WRITER_OBJECT_CACHE_MAX_BYTES", "64XB")
	_, err := Load()
	if err == nil || !strings.Contains(err.Error(), "GRAPHDB_WRITER_OBJECT_CACHE_MAX_BYTES must be a byte size") {
		t.Fatalf("Load err = %v, want writer object cache byte validation", err)
	}
}

func TestLoadParsesReaderIndexCacheConfig(t *testing.T) {
	setLocalConfigEnv(t)
	t.Setenv("GRAPHDB_READ_MAX_CONCURRENT", "17")
	t.Setenv("GRAPHDB_READ_MAX_PER_TENANT", "5")
	t.Setenv("GRAPHDB_READ_OBJECT_MAX_CONCURRENT", "23")
	t.Setenv("GRAPHDB_READ_OBJECT_SINGLEFLIGHT", "false")
	t.Setenv("GRAPHDB_PARQUET_DECODE_MAX_CONCURRENT", "7")
	t.Setenv("GRAPHDB_READER_CACHE_LOAD_MAX_CONCURRENT", "3")
	t.Setenv("GRAPHDB_READER_INDEX_CACHE_ENTRIES", "123")
	t.Setenv("GRAPHDB_READER_INDEX_CACHE_MAX_BYTES", "48MiB")
	t.Setenv("GRAPHDB_READER_INDEX_CACHE_DIR", "/tmp/graphdb-index-cache")
	t.Setenv("GRAPHDB_ENTITY_PAGE_PACK_MAX_BYTES", "12MiB")
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.ReaderIndexCacheEntries != 123 || cfg.ReaderIndexCacheMaxBytes != 48*1024*1024 || cfg.ReaderIndexCacheDir != "/tmp/graphdb-index-cache" {
		t.Fatalf("reader index cache config = %#v", cfg)
	}
	if cfg.ReadMaxConcurrent != 17 || cfg.ReadMaxPerTenant != 5 || cfg.ReadObjectMaxConcurrent != 23 || cfg.ReadObjectSingleflight || cfg.ParquetDecodeMaxConcurrent != 7 || cfg.ReaderCacheLoadMaxConcurrent != 3 {
		t.Fatalf("reader read-path config = %#v", cfg)
	}
	if cfg.EntityPagePackMaxBytes != 12*1024*1024 {
		t.Fatalf("entity page pack max bytes = %d, want %d", cfg.EntityPagePackMaxBytes, 12*1024*1024)
	}
}

func TestLoadParsesIndexEntityRecordsConfig(t *testing.T) {
	setLocalConfigEnv(t)
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load default: %v", err)
	}
	if cfg.IndexEntityRecords {
		t.Fatal("index entity records default enabled = true, want false")
	}

	t.Setenv("GRAPHDB_INDEX_ENTITY_RECORDS", "true")
	cfg, err = Load()
	if err != nil {
		t.Fatalf("Load enabled: %v", err)
	}
	if !cfg.IndexEntityRecords {
		t.Fatal("index entity records enabled = false, want true")
	}
}

func TestLoadRangePagesRequireExplicitEnable(t *testing.T) {
	setLocalConfigEnv(t)
	for _, value := range []string{"", "true", "false", "invalid"} {
		t.Setenv("GRAPHDB_INDEX_RANGE_PAGES", value)
		cfg, err := Load()
		if value == "invalid" {
			if err == nil {
				t.Fatal("invalid range-page rollout toggle accepted")
			}
			continue
		}
		if err != nil || cfg.IndexRangePages != (value == "true") {
			t.Fatalf("range-page toggle %q: enabled=%v err=%v", value, cfg.IndexRangePages, err)
		}
	}
}

func TestLoadAdjacencyPagesRequireIndependentExplicitEnable(t *testing.T) {
	setLocalConfigEnv(t)
	t.Setenv("GRAPHDB_INDEX_RANGE_PAGES", "true")
	for _, value := range []string{"", "true", "false", "invalid"} {
		t.Setenv("GRAPHDB_INDEX_ADJACENCY_PAGES", value)
		cfg, err := Load()
		if value == "invalid" {
			if err == nil {
				t.Fatal("invalid adjacency toggle accepted")
			}
			continue
		}
		if err != nil || cfg.IndexAdjacencyPages != (value == "true") {
			t.Fatalf("adjacency toggle %q: %v %v", value, cfg.IndexAdjacencyPages, err)
		}
	}
	t.Setenv("GRAPHDB_INDEX_ADJACENCY_PAGES", "true")
	t.Setenv("GRAPHDB_INDEX_RANGE_PAGES", "false")
	if _, err := Load(); err == nil {
		t.Fatal("adjacency enabled without range layout")
	}
}

func TestLoadParsesIngestCollectorStatusMaterializedConfig(t *testing.T) {
	setLocalConfigEnv(t)
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load default: %v", err)
	}
	if !cfg.IngestCollectorStatusMaterialized {
		t.Fatal("ingest collector status materialized default enabled = false, want true")
	}

	t.Setenv("GRAPHDB_INGEST_COLLECTOR_STATUS_MATERIALIZED", "false")
	cfg, err = Load()
	if err != nil {
		t.Fatalf("Load enabled: %v", err)
	}
	if cfg.IngestCollectorStatusMaterialized {
		t.Fatal("ingest collector status materialized disabled = true, want false")
	}
}

func TestLoadRejectsInvalidIngestCollectorStatusMaterializedToggle(t *testing.T) {
	setLocalConfigEnv(t)
	t.Setenv("GRAPHDB_INGEST_COLLECTOR_STATUS_MATERIALIZED", "maybe")
	_, err := Load()
	if err == nil || !strings.Contains(err.Error(), "GRAPHDB_INGEST_COLLECTOR_STATUS_MATERIALIZED must be a boolean") {
		t.Fatalf("Load err = %v, want ingest collector status bool validation", err)
	}
}

func TestLoadRejectsInvalidIndexEntityRecordsToggle(t *testing.T) {
	setLocalConfigEnv(t)
	t.Setenv("GRAPHDB_INDEX_ENTITY_RECORDS", "maybe")
	_, err := Load()
	if err == nil || !strings.Contains(err.Error(), "GRAPHDB_INDEX_ENTITY_RECORDS must be a boolean") {
		t.Fatalf("Load err = %v, want index entity records bool validation", err)
	}
}

func TestLoadParsesObservabilityConfig(t *testing.T) {
	setLocalConfigEnv(t)
	t.Setenv("GRAPHDB_SLOW_QUERY_THRESHOLD", "250ms")
	t.Setenv("GRAPHDB_INDEX_HEALTH_INTERVAL", "5s")
	t.Setenv("GRAPHDB_MAINTENANCE_INTERVAL", "9s")
	t.Setenv("GRAPHDB_TENANT_USAGE_CACHE_TTL", "11s")
	t.Setenv("GRAPHDB_OTLP_ENDPOINT", "http://otel:4318/v1/traces")
	t.Setenv("GRAPHDB_OTLP_INSECURE", "true")
	t.Setenv("GRAPHDB_SERVICE_NAME", "graphdb-test")
	t.Setenv("GRAPHDB_INSTANCE_ID", "reader-a")
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.SlowQueryThreshold != 250*time.Millisecond || cfg.IndexHealthInterval != 5*time.Second || cfg.MaintenanceInterval != 9*time.Second {
		t.Fatalf("observability durations = %s/%s/%s", cfg.SlowQueryThreshold, cfg.IndexHealthInterval, cfg.MaintenanceInterval)
	}
	if cfg.TenantUsageCacheTTL != 11*time.Second {
		t.Fatalf("tenant usage cache ttl = %s, want 11s", cfg.TenantUsageCacheTTL)
	}
	if cfg.OTLPEndpoint != "http://otel:4318/v1/traces" || !cfg.OTLPInsecure || cfg.ServiceName != "graphdb-test" {
		t.Fatalf("otlp config = %#v", cfg)
	}
	if cfg.InstanceID != "reader-a" {
		t.Fatalf("instance id = %q, want reader-a", cfg.InstanceID)
	}
}

func TestLoadRejectsInvalidOTLPInsecure(t *testing.T) {
	setLocalConfigEnv(t)
	t.Setenv("GRAPHDB_OTLP_INSECURE", "sometimes")
	_, err := Load()
	if err == nil || !strings.Contains(err.Error(), "GRAPHDB_OTLP_INSECURE must be a boolean") {
		t.Fatalf("Load err = %v, want OTLP bool validation", err)
	}
}

func TestLoadRejectsRetiredS3Configuration(t *testing.T) {
	setLocalConfigEnv(t)
	t.Setenv("S3_PATH_STYLE", "sometimes")
	_, err := Load()
	if err == nil || !strings.Contains(err.Error(), "S3_PATH_STYLE is unsupported") {
		t.Fatalf("Load err = %v, want S3_PATH_STYLE validation", err)
	}
}

func TestLoadNormalizesObjectPrefix(t *testing.T) {
	setLocalConfigEnv(t)
	t.Setenv("GRAPHDB_PREFIX", " /prod/blue/ ")
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Prefix != "prod/blue" {
		t.Fatalf("prefix = %q, want prod/blue", cfg.Prefix)
	}
}

func TestLoadRejectsAmbiguousObjectPrefix(t *testing.T) {
	cases := []string{
		".",
		"prod/../blue",
		"prod//blue",
		`prod\blue`,
	}
	for _, value := range cases {
		t.Run(value, func(t *testing.T) {
			setLocalConfigEnv(t)
			t.Setenv("GRAPHDB_PREFIX", value)
			_, err := Load()
			if err == nil || !strings.Contains(err.Error(), "GRAPHDB_PREFIX") {
				t.Fatalf("Load err = %v, want GRAPHDB_PREFIX validation", err)
			}
		})
	}
}

func setLocalConfigEnv(t *testing.T) {
	t.Helper()
	for _, key := range []string{"GRAPHDB_RAFT_NODE_ID", "GRAPHDB_RAFT_CLUSTER_ID", "GRAPHDB_RAFT_ADDR", "GRAPHDB_RAFT_PEERS", "GRAPHDB_RAFT_TOKEN", "GRAPHDB_RAFT_DIR", "GRAPHDB_RAFT_BOOTSTRAP", "GRAPHDB_RAFT_TICK", "GRAPHDB_RAFT_ELECTION_TICKS", "GRAPHDB_RAFT_SNAPSHOT_ENTRIES", "GRAPHDB_RAFT_MAX_SNAPSHOT_BYTES", "GRAPHDB_RAFT_SHARD_ID", "GRAPHDB_RAFT_CATALOG", "GRAPHDB_RAFT_ALLOW_LEGACY_PROTOCOL"} {
		t.Setenv(key, "")
	}
	t.Setenv("GRAPHDB_STORAGE", "local")
	t.Setenv("GRAPHDB_MODE", "all")
	t.Setenv("GRAPHDB_ADDR", "")
	t.Setenv("GRAPHDB_ADMIN_ADDR", "")
	t.Setenv("GRAPHDB_PPROF_ENABLED", "")
	t.Setenv("GRAPHDB_PREFIX", "")
	t.Setenv("GRAPHDB_QUERY_MAX_CONCURRENT", "")
	t.Setenv("GRAPHDB_QUERY_MAX_PER_TENANT", "")
	t.Setenv("GRAPHDB_QUERY_QUEUE_TIMEOUT", "")
	t.Setenv("GRAPHDB_READ_MAX_CONCURRENT", "")
	t.Setenv("GRAPHDB_READ_MAX_PER_TENANT", "")
	t.Setenv("GRAPHDB_READ_QUEUE_TIMEOUT", "")
	t.Setenv("GRAPHDB_READ_OBJECT_MAX_CONCURRENT", "")
	t.Setenv("GRAPHDB_READ_OBJECT_SINGLEFLIGHT", "")
	t.Setenv("GRAPHDB_PARQUET_DECODE_MAX_CONCURRENT", "")
	t.Setenv("GRAPHDB_WRITE_MAX_CONCURRENT", "")
	t.Setenv("GRAPHDB_WRITE_MAX_PER_TENANT", "")
	t.Setenv("GRAPHDB_WRITE_QUEUE_TIMEOUT", "")
	t.Setenv("GRAPHDB_WRITE_EXECUTION_TIMEOUT", "")
	t.Setenv("GRAPHDB_WRITE_OBJECT_LATENCY_THRESHOLD", "")
	t.Setenv("GRAPHDB_WRITE_OBJECT_ERROR_WINDOW", "")
	t.Setenv("GRAPHDB_WRITE_OBJECT_ERROR_THRESHOLD", "")
	t.Setenv("GRAPHDB_WRITE_CAS_CONFLICT_WINDOW", "")
	t.Setenv("GRAPHDB_WRITE_CAS_CONFLICT_THRESHOLD", "")
	t.Setenv("GRAPHDB_WRITE_CAS_MAX_RETRIES", "")
	t.Setenv("GRAPHDB_COORDINATOR_IDEMPOTENCY_RETENTION", "")
	t.Setenv("GRAPHDB_COORDINATOR_PENDING_RESERVATION_TTL", "")
	t.Setenv("GRAPHDB_COORDINATOR_OUTBOX_RETENTION", "")
	t.Setenv("GRAPHDB_COORDINATOR_CLEANUP_INTERVAL", "")
	t.Setenv("GRAPHDB_COORDINATOR_CLEANUP_BATCH_SIZE", "")
	t.Setenv("GRAPHDB_WRITE_MAX_COMMIT_TAIL", "")
	t.Setenv("GRAPHDB_WRITE_MAX_OBJECTS_PER_TENANT", "")
	t.Setenv("GRAPHDB_WRITE_MAX_BYTES_PER_TENANT", "")
	t.Setenv("GRAPHDB_WRITE_MAX_ENTITIES_PER_TENANT", "")
	t.Setenv("GRAPHDB_WRITE_MAX_EDGES_PER_TENANT", "")
	t.Setenv("GRAPHDB_WRITE_CACHE_MAX_BYTES", "")
	t.Setenv("GRAPHDB_WRITER_OBJECT_CACHE", "")
	t.Setenv("GRAPHDB_WRITER_OBJECT_CACHE_MAX_BYTES", "")
	t.Setenv("GRAPHDB_WRITER_OBJECT_CACHE_MAX_KEYS", "")
	t.Setenv("GRAPHDB_WRITER_OBJECT_CACHE_NEGATIVE_TTL", "")
	t.Setenv("GRAPHDB_INGEST_COLLECTOR_STATUS_MATERIALIZED", "")
	t.Setenv("GRAPHDB_INGEST_MODE", "")
	t.Setenv("GRAPHDB_INGEST_WAL_DIR", "")
	t.Setenv("GRAPHDB_INGEST_WAL_DURABILITY", "")
	t.Setenv("GRAPHDB_INGEST_WAL_BUFFER_BYTES", "")
	t.Setenv("GRAPHDB_INGEST_WAL_FSYNC_INTERVAL", "")
	t.Setenv("GRAPHDB_INGEST_WAL_MAX_BYTES", "")
	t.Setenv("GRAPHDB_INGEST_WAL_SEGMENT_BYTES", "")
	t.Setenv("GRAPHDB_INGEST_WAL_APPEND_QUEUE", "")
	t.Setenv("GRAPHDB_INGEST_QUEUE_MEMORY_MAX_BYTES", "")
	t.Setenv("GRAPHDB_INGEST_FLUSH_INTERVAL", "")
	t.Setenv("GRAPHDB_INGEST_FLUSH_MAX_REQUESTS", "")
	t.Setenv("GRAPHDB_INGEST_FLUSH_MAX_BYTES", "")
	t.Setenv("GRAPHDB_INGEST_FLUSH_WORKERS", "")
	t.Setenv("GRAPHDB_INGEST_SHUTDOWN_TIMEOUT", "")
	t.Setenv("GRAPHDB_POLL_INTERVAL", "")
	t.Setenv("GRAPHDB_READER_CACHE_IDLE_TTL", "")
	t.Setenv("GRAPHDB_READER_CACHE_LOAD_TIMEOUT", "")
	t.Setenv("GRAPHDB_READER_CACHE_LOAD_MAX_CONCURRENT", "")
	t.Setenv("GRAPHDB_READER_CACHE_LOAD_QUEUE_TIMEOUT", "")
	t.Setenv("GRAPHDB_SLOW_QUERY_THRESHOLD", "")
	t.Setenv("GRAPHDB_INDEX_HEALTH_INTERVAL", "")
	t.Setenv("GRAPHDB_MAINTENANCE_INTERVAL", "")
	t.Setenv("GRAPHDB_MAINTENANCE_MAX_BYTES", "")
	t.Setenv("GRAPHDB_MAINTENANCE_MAX_CONCURRENT", "")
	t.Setenv("GRAPHDB_MAINTENANCE_BUILD_MAX_CONCURRENT", "")
	t.Setenv("GRAPHDB_GC_WORKERS", "")
	t.Setenv("GRAPHDB_INGEST_RECEIPT_GC_ENABLED", "")
	t.Setenv("GRAPHDB_INGEST_RECEIPT_MAX_AGE", "")
	t.Setenv("GRAPHDB_EMPTY_DIRECTORY_GC_WORKERS", "")
	t.Setenv("GRAPHDB_EMPTY_DIRECTORY_GC_INTERVAL", "")
	t.Setenv("GRAPHDB_MAINTENANCE_GC_MAX_DELETES", "")
	t.Setenv("GRAPHDB_MAINTENANCE_GC_RUN_BUDGET", "")
	t.Setenv("GRAPHDB_MAINTENANCE_GC_CONTINUATION_INTERVAL", "")
	t.Setenv("GRAPHDB_MAINTENANCE_GC_INODE_PRESSURE_INTERVAL", "")
	t.Setenv("GRAPHDB_MAINTENANCE_GC_INODE_PRESSURE_MULTIPLIER", "")
	t.Setenv("GRAPHDB_TENANT_USAGE_CACHE_TTL", "")
	t.Setenv("GRAPHDB_READER_CATCHUP_TIMEOUT", "")
	t.Setenv("GRAPHDB_READINESS_TIMEOUT", "")
	t.Setenv("GRAPHDB_READER_INDEX_CACHE_ENTRIES", "")
	t.Setenv("GRAPHDB_READER_INDEX_CACHE_MAX_BYTES", "")
	t.Setenv("GRAPHDB_READER_INDEX_CACHE_DIR", "")
	t.Setenv("GRAPHDB_INDEX_ENTITY_RECORDS", "")
	t.Setenv("GRAPHDB_INDEX_FLAT_LAYOUT", "")
	t.Setenv("GRAPHDB_INDEX_INCREMENTAL_PACKING", "")
	t.Setenv("GRAPHDB_ENTITY_PAGE_PACK_MAX_BYTES", "")
	t.Setenv("GRAPHDB_FAULT_OBJECT_READ_DELAY", "")
	t.Setenv("GRAPHDB_OTLP_ENDPOINT", "")
	t.Setenv("GRAPHDB_OTLP_INSECURE", "")
	t.Setenv("GRAPHDB_SERVICE_NAME", "")
	t.Setenv("GRAPHDB_INSTANCE_ID", "")
	t.Setenv("GRAPHDB_COORDINATION", "")
	t.Setenv("GRAPHDB_POSTGRES_DSN", "")
	t.Setenv("GRAPHDB_POSTGRES_SCHEMA", "")
	t.Setenv("GRAPHDB_COORDINATOR_NAMESPACE", "")
	t.Setenv("S3_PATH_STYLE", "")
	t.Setenv("S3_PROVIDER", "")
	t.Setenv("S3_VERSIONING", "")
	t.Setenv("GRAPHDB_WRITER_TOPOLOGY", "")
}

func setPostgresConfigEnv(t *testing.T) {
	t.Helper()
	setLocalConfigEnv(t)
	t.Setenv("GRAPHDB_COORDINATION", "postgres")
	t.Setenv("GRAPHDB_POSTGRES_DSN", "postgres://graphdb:test@postgres/graphdb")
	t.Setenv("GRAPHDB_COORDINATOR_NAMESPACE", "production")
	t.Setenv("GRAPHDB_STORAGE", "s3")
	t.Setenv("S3_PROVIDER", storage.ObjectProviderGenericS3)
	t.Setenv("GRAPHDB_WRITER_TOPOLOGY", storage.WriterTopologyCAS)
}

func TestByteSizesRejectOverflow(t *testing.T) {
	for _, input := range []string{"9223372036854775807gib", "-9223372036854775808kb"} {
		if value, err := parseBytes(input); err == nil {
			t.Errorf("%s overflow accepted as %d", input, value)
		}
	}
	if value, err := parseBytes("4GiB"); err != nil || value != 4<<30 {
		t.Fatalf("valid size: %d %v", value, err)
	}
}

func TestDefaultStreamSnapshotsRetainsExplicitCompatibilityOptOut(t *testing.T) {
	setLocalConfigEnv(t)
	t.Setenv("GRAPHDB_RAFT_NODE_ID", "1")
	t.Setenv("GRAPHDB_RAFT_CLUSTER_ID", "test")
	t.Setenv("GRAPHDB_RAFT_ADDR", ":8081")
	t.Setenv("GRAPHDB_RAFT_PEERS", "{\"1\":\"http://node1:8081\",\"2\":\"http://node2:8081\",\"3\":\"http://node3:8081\"}")
	t.Setenv("GRAPHDB_RAFT_TOKEN", "01234567890123456789012345678901")
	t.Setenv("GRAPHDB_RAFT_STREAM_SNAPSHOTS", "")
	cfg, err := Load()
	if err != nil || !cfg.Raft.StreamSnapshots {
		t.Fatalf("default retains full inline snapshot payloads: %+v %v", cfg.Raft, err)
	}
	t.Setenv("GRAPHDB_RAFT_STREAM_SNAPSHOTS", "false")
	cfg, err = Load()
	if err != nil || cfg.Raft.StreamSnapshots {
		t.Fatalf("explicit compatibility setting lost: %+v %v", cfg.Raft, err)
	}
}

func TestDefaultParquetDecodeMaxConcurrentLeavesBulkCapacity(t *testing.T) {
	setLocalConfigEnv(t)
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ParquetDecodeMaxConcurrent < 4 || cfg.ParquetDecodeMaxConcurrent > 8 {
		t.Fatalf("default ParquetDecodeMaxConcurrent = %d, want in [4, 8]", cfg.ParquetDecodeMaxConcurrent)
	}
	if cfg.ParquetDecodeMaxConcurrent != defaultParquetDecodeMaxConcurrent() {
		t.Fatalf("default ParquetDecodeMaxConcurrent = %d, want %d", cfg.ParquetDecodeMaxConcurrent, defaultParquetDecodeMaxConcurrent())
	}
}

func TestLoadMaintenanceMaxConcurrent(t *testing.T) {
	for _, tt := range []struct {
		value string
		want  int
	}{
		{"", 8}, {"1", 1}, {"2", 2}, {"8", 8}, {"16", 16},
		{"0", 0}, {"-1", 0}, {"1.5", 0}, {"invalid", 0}, {"999999999999999999999999", 0},
	} {
		t.Run(tt.value, func(t *testing.T) {
			setLocalConfigEnv(t)
			t.Setenv("GRAPHDB_MAINTENANCE_MAX_CONCURRENT", tt.value)
			cfg, err := Load()
			if tt.want == 0 {
				if err == nil || !strings.Contains(err.Error(), "GRAPHDB_MAINTENANCE_MAX_CONCURRENT") {
					t.Fatalf("invalid maintenance capacity accepted: %v", err)
				}
				return
			}
			if err != nil || cfg.MaintenanceMaxConcurrent != tt.want {
				t.Fatalf("capacity=%d err=%v want=%d", cfg.MaintenanceMaxConcurrent, err, tt.want)
			}
			if cfg.GCWorkers != 6 {
				t.Fatalf("maintenance capacity changed GC worker default: %d", cfg.GCWorkers)
			}
		})
	}
}

func TestLoadGCWorkers(t *testing.T) {
	for _, tt := range []struct {
		value string
		want  int
	}{
		{"", 6}, {"1", 1}, {"2", 2}, {"3", 3}, {"4", 4}, {"6", 6}, {"16", 16},
		{"0", 0}, {"-1", 0}, {"1.5", 0}, {"invalid", 0},
	} {
		t.Run(tt.value, func(t *testing.T) {
			setLocalConfigEnv(t)
			t.Setenv("GRAPHDB_GC_WORKERS", tt.value)
			cfg, err := Load()
			if tt.want == 0 {
				if err == nil || !strings.Contains(err.Error(), "GRAPHDB_GC_WORKERS") {
					t.Fatalf("invalid workers accepted: %v", err)
				}
				return
			}
			if err != nil || cfg.GCWorkers != tt.want {
				t.Fatalf("workers=%d err=%v want=%d", cfg.GCWorkers, err, tt.want)
			}
		})
	}
}

func TestLoadEmptyDirectoryGCWorkers(t *testing.T) {
	for _, tt := range []struct {
		value string
		want  int
	}{
		{"", 6}, {"1", 1}, {"4", 4}, {"6", 6}, {"8", 8}, {"16", 16}, {"32", 32},
		{"0", 0}, {"-1", 0}, {"33", 0}, {"1.5", 0}, {"invalid", 0},
	} {
		t.Run(tt.value, func(t *testing.T) {
			setLocalConfigEnv(t)
			t.Setenv("GRAPHDB_EMPTY_DIRECTORY_GC_WORKERS", tt.value)
			cfg, err := Load()
			if tt.want == 0 {
				if err == nil || !strings.Contains(err.Error(), "GRAPHDB_EMPTY_DIRECTORY_GC_WORKERS") {
					t.Fatalf("invalid workers accepted: %v", err)
				}
				return
			}
			if err != nil || cfg.EmptyDirectoryGCWorkers != tt.want || cfg.GCWorkers != 6 {
				t.Fatalf("empty workers=%d object workers=%d err=%v", cfg.EmptyDirectoryGCWorkers, cfg.GCWorkers, err)
			}
		})
	}
}

func TestLoadEmptyDirectoryGCInterval(t *testing.T) {
	for _, tt := range []struct {
		value   string
		want    time.Duration
		invalid bool
	}{
		{"", 250 * time.Millisecond, false}, {"0", 0, false},
		{"1s", time.Second, false}, {"-1s", 0, true}, {"invalid", 0, true},
	} {
		t.Run(tt.value, func(t *testing.T) {
			setLocalConfigEnv(t)
			t.Setenv("GRAPHDB_EMPTY_DIRECTORY_GC_INTERVAL", tt.value)
			cfg, err := Load()
			if tt.invalid {
				if err == nil || !strings.Contains(err.Error(), "GRAPHDB_EMPTY_DIRECTORY_GC_INTERVAL") {
					t.Fatalf("invalid interval accepted: %v", err)
				}
				return
			}
			if err != nil || cfg.EmptyDirectoryGCInterval != tt.want {
				t.Fatalf("interval=%s want=%s err=%v", cfg.EmptyDirectoryGCInterval, tt.want, err)
			}
		})
	}
}

func TestLoadMaintenanceBuildMaxConcurrent(t *testing.T) {
	for _, tt := range []struct {
		value string
		want  int
	}{
		{"", 4}, {"1", 1}, {"2", 2}, {"4", 4}, {"8", 8},
		{"0", 0}, {"-1", 0}, {"1.5", 0}, {"invalid", 0}, {"999999999999999999999999", 0},
	} {
		t.Run(tt.value, func(t *testing.T) {
			setLocalConfigEnv(t)
			t.Setenv("GRAPHDB_MAINTENANCE_BUILD_MAX_CONCURRENT", tt.value)
			cfg, err := Load()
			if tt.want == 0 {
				if err == nil || !strings.Contains(err.Error(), "GRAPHDB_MAINTENANCE_BUILD_MAX_CONCURRENT") {
					t.Fatalf("invalid build capacity accepted: %v", err)
				}
				return
			}
			if err != nil || cfg.MaintenanceBuildMaxConcurrent != tt.want {
				t.Fatalf("capacity=%d err=%v want=%d", cfg.MaintenanceBuildMaxConcurrent, err, tt.want)
			}
			if cfg.GCWorkers != 6 || cfg.MaintenanceMaxConcurrent != 8 {
				t.Fatal("build capacity changed GC/execution capacity defaults")
			}
			if cfg.MaintenanceMaxBytes != 1<<30 {
				t.Fatalf("maintenance memory budget = %d, want 1 GiB", cfg.MaintenanceMaxBytes)
			}
		})
	}
}

func TestLoadFlatIndexLayoutDefaultsEnabledAndAllowsOptOut(t *testing.T) {
	setLocalConfigEnv(t)
	for _, value := range []string{"", "true", "false", "invalid"} {
		t.Setenv("GRAPHDB_INDEX_FLAT_LAYOUT", value)
		cfg, err := Load()
		if value == "invalid" {
			if err == nil {
				t.Fatal("invalid flat-layout toggle accepted")
			}
			continue
		}
		if err != nil || cfg.IndexFlatLayout != (value != "false") {
			t.Fatalf("flat-layout toggle %q: enabled=%v err=%v", value, cfg.IndexFlatLayout, err)
		}
	}
}

func TestLoadIndexIncrementalPackingIndependentDefaults(t *testing.T) {
	setLocalConfigEnv(t)
	for _, flat := range []string{"", "false", "true"} {
		for _, packing := range []string{"", "false", "true", "invalid"} {
			t.Run("flat="+flat+"/packing="+packing, func(t *testing.T) {
				t.Setenv("GRAPHDB_INDEX_FLAT_LAYOUT", flat)
				t.Setenv("GRAPHDB_INDEX_INCREMENTAL_PACKING", packing)
				cfg, err := Load()
				if packing == "invalid" {
					if err == nil {
						t.Fatal("invalid incremental-packing toggle accepted")
					}
					return
				}
				if err != nil {
					t.Fatal(err)
				}
				if cfg.IndexFlatLayout != (flat != "false") || cfg.IndexIncrementalPacking != (packing == "true") {
					t.Fatalf("flat=%v packing=%v", cfg.IndexFlatLayout, cfg.IndexIncrementalPacking)
				}
			})
		}
	}
}
