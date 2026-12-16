package config

import (
	"strings"
	"testing"
	"time"
)

func TestLoadCloudNativeObjectStorageDefaultsAndS3Config(t *testing.T) {
	setMemoryConfigEnv(t)
	t.Setenv("GRAPHDB_STORAGE", "")
	if _, err := Load(); err == nil || !strings.Contains(err.Error(), "GRAPHDB_S3_BUCKET") {
		t.Fatalf("default s3 storage without bucket err = %v, want missing bucket validation", err)
	}

	t.Setenv("GRAPHDB_S3_BUCKET", "graphdb-prod")
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load default s3: %v", err)
	}
	if cfg.StoreKind != "s3" || cfg.S3.Bucket != "graphdb-prod" || cfg.S3.Region != "us-east-1" || cfg.S3.PathStyle {
		t.Fatalf("unexpected default S3 config: %+v", cfg.S3)
	}
	if cfg.WriterLeaseTTL != 30*time.Second || cfg.GCGracePeriod != 5*time.Minute {
		t.Fatalf("unexpected s3 lease/GC defaults: lease=%s grace=%s", cfg.WriterLeaseTTL, cfg.GCGracePeriod)
	}

	// Custom S3 endpoint defaults PathStyle=true unless overridden.
	t.Setenv("GRAPHDB_S3_ENDPOINT", "http://minio:9000")
	t.Setenv("GRAPHDB_S3_REGION", "ap-northeast-1")
	t.Setenv("GRAPHDB_S3_DISABLE_INGEST_OPTIMIZATIONS", "true")
	t.Setenv("GRAPHDB_S3_DISABLE_INDEX_OPTIMIZATIONS", "true")
	t.Setenv("GRAPHDB_S3_DISABLE_RECEIPT_DIRECTORY", "true")
	t.Setenv("GRAPHDB_S3_ACCESS_KEY_ID", "ak")
	t.Setenv("GRAPHDB_S3_SECRET_ACCESS_KEY", "sk")
	t.Setenv("GRAPHDB_S3_RANGE_BLOCK_BYTES", "512KiB")
	t.Setenv("GRAPHDB_S3_MAX_INLINE_OBJECT_BYTES", "1MiB")
	t.Setenv("GRAPHDB_WRITER_LEASE_TTL", "15s")
	t.Setenv("GRAPHDB_GC_GRACE_PERIOD", "2m")
	cfg, err = Load()
	if err != nil {
		t.Fatalf("Load custom endpoint s3: %v", err)
	}
	if !cfg.S3.PathStyle || cfg.S3.Endpoint != "http://minio:9000" || cfg.S3.Region != "ap-northeast-1" || cfg.S3.RangeBlockBytes != 512<<10 || cfg.S3.MaxInlineObjectBytes != 1<<20 {
		t.Fatalf("unexpected custom S3 config: %+v", cfg.S3)
	}
	if !cfg.S3.DisableIngestOptimizations || !cfg.S3.DisableIndexOptimizations || !cfg.S3.DisableReceiptDirectory {
		t.Fatal("S3 rollback settings ignored")
	}
	if cfg.WriterLeaseTTL != 15*time.Second || cfg.GCGracePeriod != 2*time.Minute {
		t.Fatalf("unexpected custom lease/GC config: lease=%s grace=%s", cfg.WriterLeaseTTL, cfg.GCGracePeriod)
	}

	// Fallback to S3_* environment variables.
	setMemoryConfigEnv(t)
	t.Setenv("GRAPHDB_STORAGE", "s3")
	t.Setenv("S3_BUCKET", "fallback-bucket")
	t.Setenv("S3_ENDPOINT", "http://s3.local:9000")
	t.Setenv("S3_PATH_STYLE", "false")
	cfg, err = Load()
	if err != nil {
		t.Fatalf("Load fallback S3_* env: %v", err)
	}
	if cfg.S3.Bucket != "fallback-bucket" || cfg.S3.Endpoint != "http://s3.local:9000" || cfg.S3.PathStyle {
		t.Fatalf("unexpected fallback S3 config: %+v", cfg.S3)
	}
}

func TestLoadSupportsRoleSeparationAndIngestModes(t *testing.T) {
	for _, mode := range []string{"all", "writer", "reader"} {
		for _, ingest := range []string{"direct", "wal"} {
			t.Run(mode+"/"+ingest, func(t *testing.T) {
				setMemoryConfigEnv(t)
				t.Setenv("GRAPHDB_MODE", mode)
				t.Setenv("GRAPHDB_INGEST_MODE", ingest)
				cfg, err := Load()
				if err != nil {
					t.Fatalf("Load(%s, %s): %v", mode, ingest, err)
				}
				if cfg.Mode != mode || cfg.IngestMode != ingest {
					t.Fatalf("mode=%q ingest=%q", cfg.Mode, cfg.IngestMode)
				}
				if cfg.GCGracePeriod != 0 {
					t.Fatalf("memory store GCGracePeriod = %s, want 0", cfg.GCGracePeriod)
				}
			})
		}
	}

	setMemoryConfigEnv(t)
	t.Setenv("GRAPHDB_MODE", "router")
	if _, err := Load(); err == nil || !strings.Contains(err.Error(), "GRAPHDB_MODE") {
		t.Fatalf("expected invalid GRAPHDB_MODE error, got %v", err)
	}
}

func TestLoadRejectsRetiredLocalDiskRaftAndPostgresSettings(t *testing.T) {
	setMemoryConfigEnv(t)
	t.Setenv("GRAPHDB_STORAGE", "local")
	if _, err := Load(); err == nil || !strings.Contains(err.Error(), "GRAPHDB_STORAGE=local is unsupported") {
		t.Fatalf("expected GRAPHDB_STORAGE=local error, got %v", err)
	}

	for _, retired := range []struct{ key, val string }{
		{"GRAPHDB_DATA_DIR", "/var/lib/graphdb"},
		{"GRAPHDB_DISK_SYNC_MODE", "async"},
		{"GRAPHDB_WRITER_TOPOLOGY", "cas"},
		{"GRAPHDB_RAFT_NODE_ID", "1"},
		{"GRAPHDB_RAFT_PEERS", `{"1":"http://node1:8081"}`},
		{"GRAPHDB_POSTGRES_DSN", "postgres://localhost/graphdb"},
		{"GRAPHDB_COORDINATOR_NAMESPACE", "prod"},
	} {
		t.Run(retired.key, func(t *testing.T) {
			setMemoryConfigEnv(t)
			t.Setenv(retired.key, retired.val)
			if _, err := Load(); err == nil || !strings.Contains(err.Error(), "unsupported") {
				t.Fatalf("%s accepted: %v", retired.key, err)
			}
		})
	}

	setMemoryConfigEnv(t)
	t.Setenv("GRAPHDB_WRITER_LEASE_TTL", "500ms")
	if _, err := Load(); err == nil || !strings.Contains(err.Error(), "GRAPHDB_WRITER_LEASE_TTL") {
		t.Fatalf("sub-second lease TTL accepted: %v", err)
	}
}

func TestLoadMaintenanceGCPolicy(t *testing.T) {
	setMemoryConfigEnv(t)
	const prefix = "GRAPHDB_MAINTENANCE_GC_"
	t.Setenv(prefix+"MAX_DELETES", "5000")
	t.Setenv(prefix+"RUN_BUDGET", "1500ms")
	t.Setenv(prefix+"CONTINUATION_INTERVAL", "300ms")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	gc := cfg.MaintenanceGC
	if gc.MaxDeletes != 5000 || gc.RunBudget != 1500*time.Millisecond || gc.ContinuationInterval != 300*time.Millisecond {
		t.Fatalf("unexpected maintenance GC policy: %+v", gc)
	}
	for _, setting := range []struct{ key, value string }{
		{"MAX_DELETES", "0"},
		{"RUN_BUDGET", "0s"},
		{"CONTINUATION_INTERVAL", "0s"},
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
			setMemoryConfigEnv(t)
			t.Setenv(key, "-1")
			_, err := Load()
			if err == nil || !strings.Contains(err.Error(), key+" must be >= 0") {
				t.Fatalf("Load err = %v, want %s validation", err, key)
			}
		})
	}
}

func TestLoadParsesReaderCacheCapacity(t *testing.T) {
	setMemoryConfigEnv(t)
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
	setMemoryConfigEnv(t)
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.PprofEnabled || cfg.AdminAddr != "" {
		t.Fatalf("admin defaults = addr %q pprof %t, want empty/false", cfg.AdminAddr, cfg.PprofEnabled)
	}
}

func TestLoadRejectsSharedDataAndAdminListener(t *testing.T) {
	setMemoryConfigEnv(t)
	t.Setenv("GRAPHDB_ADDR", "127.0.0.1:8080")
	t.Setenv("GRAPHDB_ADMIN_ADDR", "127.0.0.1:8080")
	if _, err := Load(); err == nil || !strings.Contains(err.Error(), "must differ") {
		t.Fatalf("Load err = %v, want distinct listener validation", err)
	}
}

func TestLoadAllowsZeroQueryAdmissionLimits(t *testing.T) {
	setMemoryConfigEnv(t)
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
		"GRAPHDB_GC_GRACE_PERIOD",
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
			setMemoryConfigEnv(t)
			t.Setenv(key, "-1s")
			_, err := Load()
			if err == nil || !strings.Contains(err.Error(), key+" must be >= 0") {
				t.Fatalf("Load err = %v, want %s validation", err, key)
			}
		})
	}
}

func TestLoadAllowsZeroDurations(t *testing.T) {
	setMemoryConfigEnv(t)
	t.Setenv("GRAPHDB_POLL_INTERVAL", "0")
	t.Setenv("GRAPHDB_READER_CACHE_IDLE_TTL", "0")
	t.Setenv("GRAPHDB_READER_CACHE_LOAD_TIMEOUT", "0")
	t.Setenv("GRAPHDB_READER_CACHE_LOAD_QUEUE_TIMEOUT", "0")
	t.Setenv("GRAPHDB_GC_GRACE_PERIOD", "0")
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
	if cfg.MaintenanceInterval != 0 || cfg.TenantUsageCacheTTL != 0 || cfg.ReaderCatchupTimeout != 0 || cfg.WriterObjectCacheNegativeTTL != 0 {
		t.Fatalf("durations not zeroed: %#v", cfg)
	}
}

func TestLoadParsesPositiveDurations(t *testing.T) {
	setMemoryConfigEnv(t)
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
	if cfg.MaintenanceInterval != 7*time.Second || cfg.TenantUsageCacheTTL != 45*time.Second || cfg.ReaderCatchupTimeout != 850*time.Millisecond || cfg.FaultObjectReadDelay != 25*time.Millisecond || cfg.WriterObjectCacheNegativeTTL != 3*time.Minute {
		t.Fatalf("durations mismatch: %#v", cfg)
	}
}

func TestLoadParsesWriteBackpressureConfig(t *testing.T) {
	setMemoryConfigEnv(t)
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
	setMemoryConfigEnv(t)
	t.Setenv("GRAPHDB_WRITE_MAX_PER_TENANT", "")
	t.Setenv("GRAPHDB_INGEST_WAL_MAX_PER_TENANT", "")
	t.Setenv("GRAPHDB_INGEST_MODE", "wal")
	cfg, err := Load()
	if err != nil || cfg.WriteMaxPerTenant != 1 || cfg.IngestWALMaxPerTenant != 2 || !cfg.IngestServiceConfig().AdaptiveFlush {
		t.Fatalf("default windows: writes=%d wal=%d err=%v", cfg.WriteMaxPerTenant, cfg.IngestWALMaxPerTenant, err)
	}
	t.Setenv("GRAPHDB_WRITE_MAX_PER_TENANT", "4")
	cfg, err = Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.WriteMaxPerTenant != 4 || cfg.IngestWALMaxPerTenant != 0 || cfg.IngestServiceConfig().AdaptiveFlush {
		t.Fatalf("explicit write window must remain shared: writes=%d wal=%d", cfg.WriteMaxPerTenant, cfg.IngestWALMaxPerTenant)
	}
	t.Setenv("GRAPHDB_INGEST_WAL_MAX_PER_TENANT", "3")
	cfg, err = Load()
	if err != nil || cfg.WriteMaxPerTenant != 4 || cfg.IngestWALMaxPerTenant != 3 {
		t.Fatalf("independent windows: writes=%d wal=%d err=%v", cfg.WriteMaxPerTenant, cfg.IngestWALMaxPerTenant, err)
	}
	t.Setenv("GRAPHDB_INGEST_WAL_MAX_PER_TENANT", "5")
	if _, err := Load(); err == nil {
		t.Fatal("unbounded WAL acceptance concurrency")
	}
}

func TestLoadParsesWriterObjectCacheConfig(t *testing.T) {
	setMemoryConfigEnv(t)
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
	setMemoryConfigEnv(t)
	t.Setenv("GRAPHDB_WRITE_CACHE_MAX_BYTES", "96MiB")
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.WriteCacheMaxBytes != 96*1024*1024 {
		t.Fatalf("write cache max bytes = %d, want %d", cfg.WriteCacheMaxBytes, 96*1024*1024)
	}
}

func TestLoadRejectsInvalidWriteCacheAndWriterObjectCacheSettings(t *testing.T) {
	setMemoryConfigEnv(t)
	t.Setenv("GRAPHDB_WRITE_CACHE_MAX_BYTES", "96XB")
	if _, err := Load(); err == nil || !strings.Contains(err.Error(), "GRAPHDB_WRITE_CACHE_MAX_BYTES must be a byte size") {
		t.Fatalf("Load err = %v, want write cache byte validation", err)
	}

	setMemoryConfigEnv(t)
	t.Setenv("GRAPHDB_WRITER_OBJECT_CACHE", "maybe")
	if _, err := Load(); err == nil || !strings.Contains(err.Error(), "GRAPHDB_WRITER_OBJECT_CACHE must be a boolean") {
		t.Fatalf("Load err = %v, want writer object cache bool validation", err)
	}

	setMemoryConfigEnv(t)
	t.Setenv("GRAPHDB_WRITER_OBJECT_CACHE_MAX_BYTES", "64XB")
	if _, err := Load(); err == nil || !strings.Contains(err.Error(), "GRAPHDB_WRITER_OBJECT_CACHE_MAX_BYTES must be a byte size") {
		t.Fatalf("Load err = %v, want writer object cache byte validation", err)
	}
}

func TestLoadParsesReaderIndexCacheConfig(t *testing.T) {
	setMemoryConfigEnv(t)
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

func TestLoadParsesIndexLayoutAndObservabilityToggles(t *testing.T) {
	setMemoryConfigEnv(t)
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load default: %v", err)
	}
	if cfg.IndexEntityRecords || !cfg.IngestCollectorStatusMaterialized || !cfg.IndexFlatLayout {
		t.Fatalf("unexpected defaults: %+v", cfg)
	}

	t.Setenv("GRAPHDB_INDEX_ENTITY_RECORDS", "true")
	t.Setenv("GRAPHDB_INGEST_COLLECTOR_STATUS_MATERIALIZED", "false")
	t.Setenv("GRAPHDB_INDEX_RANGE_PAGES", "true")
	t.Setenv("GRAPHDB_INDEX_ADJACENCY_PAGES", "true")
	t.Setenv("GRAPHDB_SLOW_QUERY_THRESHOLD", "250ms")
	t.Setenv("GRAPHDB_INDEX_HEALTH_INTERVAL", "5s")
	t.Setenv("GRAPHDB_OTLP_ENDPOINT", "http://otel:4318/v1/traces")
	t.Setenv("GRAPHDB_OTLP_INSECURE", "true")
	t.Setenv("GRAPHDB_SERVICE_NAME", "graphdb-test")
	t.Setenv("GRAPHDB_INSTANCE_ID", "reader-a")
	cfg, err = Load()
	if err != nil {
		t.Fatalf("Load enabled: %v", err)
	}
	if !cfg.IndexEntityRecords || cfg.IngestCollectorStatusMaterialized || !cfg.IndexRangePages || !cfg.IndexAdjacencyPages {
		t.Fatalf("toggles not parsed: %+v", cfg)
	}
	if cfg.OTLPEndpoint != "http://otel:4318/v1/traces" || !cfg.OTLPInsecure || cfg.ServiceName != "graphdb-test" || cfg.InstanceID != "reader-a" {
		t.Fatalf("observability not parsed: %+v", cfg)
	}

	t.Setenv("GRAPHDB_INDEX_RANGE_PAGES", "false")
	if _, err := Load(); err == nil {
		t.Fatal("adjacency enabled without range layout")
	}

	setMemoryConfigEnv(t)
	t.Setenv("S3_PATH_STYLE", "sometimes")
	if _, err := Load(); err == nil || !strings.Contains(err.Error(), "S3_PATH_STYLE must be a boolean") {
		t.Fatalf("Load err = %v, want S3_PATH_STYLE boolean validation", err)
	}
}

func TestLoadNormalizesAndValidatesObjectPrefix(t *testing.T) {
	setMemoryConfigEnv(t)
	t.Setenv("GRAPHDB_PREFIX", " /prod/blue/ ")
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Prefix != "prod/blue" {
		t.Fatalf("prefix = %q, want prod/blue", cfg.Prefix)
	}

	for _, value := range []string{".", "prod/../blue", "prod//blue", `prod\blue`} {
		t.Run(value, func(t *testing.T) {
			setMemoryConfigEnv(t)
			t.Setenv("GRAPHDB_PREFIX", value)
			if _, err := Load(); err == nil || !strings.Contains(err.Error(), "GRAPHDB_PREFIX") {
				t.Fatalf("Load err = %v, want GRAPHDB_PREFIX validation", err)
			}
		})
	}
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

func TestDefaultParquetDecodeMaxConcurrentLeavesBulkCapacity(t *testing.T) {
	setMemoryConfigEnv(t)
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

func TestLoadMaintenanceAndGCWorkerConcurrency(t *testing.T) {
	for _, tt := range []struct {
		value string
		want  int
	}{
		{"", 8}, {"1", 1}, {"2", 2}, {"8", 8}, {"16", 16},
		{"0", 0}, {"-1", 0}, {"1.5", 0}, {"invalid", 0}, {"999999999999999999999999", 0},
	} {
		t.Run("maint_"+tt.value, func(t *testing.T) {
			setMemoryConfigEnv(t)
			t.Setenv("GRAPHDB_MAINTENANCE_MAX_CONCURRENT", tt.value)
			cfg, err := Load()
			if tt.want == 0 {
				if err == nil || !strings.Contains(err.Error(), "GRAPHDB_MAINTENANCE_MAX_CONCURRENT") {
					t.Fatalf("invalid maintenance capacity accepted: %v", err)
				}
				return
			}
			if err != nil || cfg.MaintenanceMaxConcurrent != tt.want || cfg.GCWorkers != 6 {
				t.Fatalf("capacity=%d gc=%d err=%v want=%d", cfg.MaintenanceMaxConcurrent, cfg.GCWorkers, err, tt.want)
			}
		})
	}

	for _, tt := range []struct {
		value string
		want  int
	}{
		{"", 6}, {"1", 1}, {"6", 6}, {"16", 16},
		{"0", 0}, {"-1", 0}, {"1.5", 0}, {"invalid", 0},
	} {
		t.Run("gc_"+tt.value, func(t *testing.T) {
			setMemoryConfigEnv(t)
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

func TestLoadFlatIndexLayoutAndIncrementalPacking(t *testing.T) {
	setMemoryConfigEnv(t)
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

func setLocalConfigEnv(t *testing.T) {
	t.Helper()
	setMemoryConfigEnv(t)
}

func setMemoryConfigEnv(t *testing.T) {
	t.Setenv("GRAPHDB_MEMORY_BUDGET_BYTES", "")
	t.Helper()
	for _, key := range []string{
		"GRAPHDB_RAFT_NODE_ID", "GRAPHDB_RAFT_CLUSTER_ID", "GRAPHDB_RAFT_ADDR", "GRAPHDB_RAFT_PEERS",
		"GRAPHDB_RAFT_TOKEN", "GRAPHDB_RAFT_DIR", "GRAPHDB_RAFT_BOOTSTRAP", "GRAPHDB_RAFT_TICK",
		"GRAPHDB_RAFT_ELECTION_TICKS", "GRAPHDB_RAFT_SNAPSHOT_ENTRIES", "GRAPHDB_RAFT_MAX_SNAPSHOT_BYTES",
		"GRAPHDB_RAFT_SHARD_ID", "GRAPHDB_RAFT_CATALOG", "GRAPHDB_RAFT_ALLOW_LEGACY_PROTOCOL",
		"GRAPHDB_DATA_DIR", "GRAPHDB_DISK_SYNC_MODE", "GRAPHDB_WRITER_TOPOLOGY",
		"GRAPHDB_POSTGRES_DSN", "GRAPHDB_POSTGRES_SCHEMA", "GRAPHDB_COORDINATOR_NAMESPACE",
		"GRAPHDB_COORDINATION", "GRAPHDB_WRITE_CAS_MAX_RETRIES",
		"GRAPHDB_S3_BUCKET", "GRAPHDB_S3_ENDPOINT", "GRAPHDB_S3_REGION",
		"GRAPHDB_S3_ACCESS_KEY_ID", "GRAPHDB_S3_SECRET_ACCESS_KEY", "GRAPHDB_S3_SESSION_TOKEN",
		"GRAPHDB_S3_PATH_STYLE", "GRAPHDB_S3_RANGE_BLOCK_BYTES", "GRAPHDB_S3_MAX_INLINE_OBJECT_BYTES",
		"S3_BUCKET", "S3_ENDPOINT", "S3_REGION", "S3_ACCESS_KEY_ID", "S3_SECRET_ACCESS_KEY", "S3_SESSION_TOKEN", "S3_PATH_STYLE",
		"GRAPHDB_WRITER_LEASE_TTL", "GRAPHDB_GC_GRACE_PERIOD",
		"GRAPHDB_ADDR", "GRAPHDB_ADMIN_ADDR", "GRAPHDB_PPROF_ENABLED", "GRAPHDB_PREFIX",
		"GRAPHDB_QUERY_MAX_CONCURRENT", "GRAPHDB_QUERY_MAX_PER_TENANT", "GRAPHDB_QUERY_QUEUE_TIMEOUT",
		"GRAPHDB_READ_MAX_CONCURRENT", "GRAPHDB_READ_MAX_PER_TENANT", "GRAPHDB_READ_QUEUE_TIMEOUT",
		"GRAPHDB_READ_OBJECT_MAX_CONCURRENT", "GRAPHDB_READ_OBJECT_SINGLEFLIGHT", "GRAPHDB_PARQUET_DECODE_MAX_CONCURRENT",
		"GRAPHDB_WRITE_MAX_CONCURRENT", "GRAPHDB_WRITE_MAX_PER_TENANT", "GRAPHDB_WRITE_QUEUE_TIMEOUT", "GRAPHDB_WRITE_EXECUTION_TIMEOUT",
		"GRAPHDB_WRITE_OBJECT_LATENCY_THRESHOLD", "GRAPHDB_WRITE_OBJECT_ERROR_WINDOW", "GRAPHDB_WRITE_OBJECT_ERROR_THRESHOLD",
		"GRAPHDB_WRITE_CAS_CONFLICT_WINDOW", "GRAPHDB_WRITE_CAS_CONFLICT_THRESHOLD", "GRAPHDB_WRITE_MAX_COMMIT_TAIL",
		"GRAPHDB_WRITE_MAX_OBJECTS_PER_TENANT", "GRAPHDB_WRITE_MAX_BYTES_PER_TENANT", "GRAPHDB_WRITE_MAX_ENTITIES_PER_TENANT", "GRAPHDB_WRITE_MAX_EDGES_PER_TENANT",
		"GRAPHDB_WRITE_CACHE_MAX_BYTES", "GRAPHDB_WRITER_OBJECT_CACHE", "GRAPHDB_WRITER_OBJECT_CACHE_MAX_BYTES",
		"GRAPHDB_WRITER_OBJECT_CACHE_MAX_KEYS", "GRAPHDB_WRITER_OBJECT_CACHE_NEGATIVE_TTL",
		"GRAPHDB_INGEST_COLLECTOR_STATUS_MATERIALIZED", "GRAPHDB_INGEST_MODE", "GRAPHDB_INGEST_WAL_DURABILITY",
		"GRAPHDB_INGEST_WAL_BUFFER_BYTES", "GRAPHDB_INGEST_WAL_FSYNC_INTERVAL", "GRAPHDB_INGEST_WAL_MAX_BYTES",
		"GRAPHDB_INGEST_WAL_SEGMENT_BYTES", "GRAPHDB_INGEST_WAL_APPEND_QUEUE", "GRAPHDB_INGEST_QUEUE_MEMORY_MAX_BYTES",
		"GRAPHDB_INGEST_FLUSH_INTERVAL", "GRAPHDB_INGEST_FLUSH_MAX_REQUESTS", "GRAPHDB_INGEST_FLUSH_MAX_BYTES",
		"GRAPHDB_INGEST_FLUSH_WORKERS", "GRAPHDB_INGEST_SHUTDOWN_TIMEOUT",
		"GRAPHDB_POLL_INTERVAL", "GRAPHDB_READER_CACHE_IDLE_TTL", "GRAPHDB_READER_CACHE_LOAD_TIMEOUT",
		"GRAPHDB_READER_CACHE_LOAD_MAX_CONCURRENT", "GRAPHDB_READER_CACHE_LOAD_QUEUE_TIMEOUT",
		"GRAPHDB_SLOW_QUERY_THRESHOLD", "GRAPHDB_INDEX_HEALTH_INTERVAL", "GRAPHDB_MAINTENANCE_INTERVAL",
		"GRAPHDB_MAINTENANCE_MAX_BYTES", "GRAPHDB_MAINTENANCE_MAX_CONCURRENT", "GRAPHDB_MAINTENANCE_BUILD_MAX_CONCURRENT",
		"GRAPHDB_GC_WORKERS", "GRAPHDB_INGEST_RECEIPT_GC_ENABLED", "GRAPHDB_INGEST_RECEIPT_MAX_AGE",
		"GRAPHDB_MAINTENANCE_GC_MAX_DELETES", "GRAPHDB_MAINTENANCE_GC_RUN_BUDGET", "GRAPHDB_MAINTENANCE_GC_CONTINUATION_INTERVAL",
		"GRAPHDB_TENANT_USAGE_CACHE_TTL", "GRAPHDB_READER_CATCHUP_TIMEOUT", "GRAPHDB_READINESS_TIMEOUT",
		"GRAPHDB_READER_INDEX_CACHE_ENTRIES", "GRAPHDB_READER_INDEX_CACHE_MAX_BYTES", "GRAPHDB_READER_INDEX_CACHE_DIR",
		"GRAPHDB_INDEX_ENTITY_RECORDS", "GRAPHDB_INDEX_FLAT_LAYOUT", "GRAPHDB_INDEX_INCREMENTAL_PACKING",
		"GRAPHDB_INDEX_RANGE_PAGES", "GRAPHDB_INDEX_ADJACENCY_PAGES", "GRAPHDB_ENTITY_PAGE_PACK_MAX_BYTES",
		"GRAPHDB_FAULT_OBJECT_READ_DELAY", "GRAPHDB_OTLP_ENDPOINT", "GRAPHDB_OTLP_INSECURE", "GRAPHDB_SERVICE_NAME", "GRAPHDB_INSTANCE_ID",
	} {
		t.Setenv(key, "")
	}
	t.Setenv("GRAPHDB_STORAGE", "memory")
	t.Setenv("GRAPHDB_MODE", "all")
}

func TestProcessMemoryBudgetSharesLimitsWithoutExpandingSmallPools(t *testing.T) {
	setMemoryConfigEnv(t)
	t.Setenv("GRAPHDB_INGEST_MODE", "wal")
	t.Setenv("GRAPHDB_MEMORY_BUDGET_BYTES", "1GiB")
	t.Setenv("GRAPHDB_READER_CACHE_MAX_BYTES", "1")
	t.Setenv("GRAPHDB_BLOCK_CACHE_MAX_MEMORY_BYTES", "0")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	managed := cfg.ReaderCacheMaxBytes + cfg.WriteCacheMaxBytes + cfg.WriterObjectCacheMaxBytes + cfg.BlockCacheMaxMemoryBytes + cfg.ReaderIndexCacheMaxBytes + cfg.ReaderEntityPageCacheMaxBytes + cfg.IngestQueueMemoryBytes + cfg.MaintenanceMaxBytes
	if cfg.ReaderCacheMaxBytes != 1 || cfg.BlockCacheMaxMemoryBytes != 0 || managed > 768<<20 || cfg.IngestQueueMemoryBytes <= 0 || cfg.MaintenanceMaxBytes <= 0 {
		t.Fatalf("read=%d block=%d managed=%d wal=%d maintenance=%d", cfg.ReaderCacheMaxBytes, cfg.BlockCacheMaxMemoryBytes, managed, cfg.IngestQueueMemoryBytes, cfg.MaintenanceMaxBytes)
	}
	t.Setenv("GRAPHDB_MEMORY_BUDGET_BYTES", "12MiB")
	if _, err := Load(); err == nil {
		t.Fatal("accepted unusable process budget")
	}
}
