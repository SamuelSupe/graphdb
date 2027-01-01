package config

import (
	"testing"
	"time"
)

func TestGeneralizationConfigPlumbing(t *testing.T) {
	t.Setenv("GRAPHDB_STORAGE", "s3")
	t.Setenv("GRAPHDB_S3_BUCKET", "test-bucket")
	t.Setenv("GRAPHDB_S3_MAX_CONNS", "256")
	t.Setenv("GRAPHDB_S3_MAX_ATTEMPTS", "5")
	t.Setenv("GRAPHDB_S3_RESPONSE_HEADER_TIMEOUT", "90s")
	t.Setenv("GRAPHDB_S3_DELETE_BATCH_LIMIT", "500")
	t.Setenv("GRAPHDB_S3_RANGE_READER_MAX_BLOCKS", "32")
	t.Setenv("GRAPHDB_S3_MAX_PREALLOC_READ_BYTES", "128MiB")
	t.Setenv("GRAPHDB_S3_THROTTLE_RETRY_BUDGET", "3s")
	t.Setenv("GRAPHDB_S3_DISABLE_BATCH_DELETE", "true")
	t.Setenv("GRAPHDB_S3_DISABLE_DELIMITER", "true")
	t.Setenv("GRAPHDB_S3_DISABLE_CONDITIONAL_GET", "true")
	t.Setenv("GRAPHDB_S3_DISABLE_BUCKET_HEAD", "true")

	t.Setenv("GRAPHDB_BACKUP_S3_PART_SIZE", "16MiB")
	t.Setenv("GRAPHDB_BACKUP_S3_CONCURRENCY", "8")
	t.Setenv("GRAPHDB_BACKUP_S3_CLEANUP_TIMEOUT", "45s")
	t.Setenv("GRAPHDB_BACKUP_S3_HTTP_TIMEOUT", "2m")

	t.Setenv("GRAPHDB_AUTH_TOKEN", "tok-primary")
	t.Setenv("GRAPHDB_AUTH_TOKENS", "tok-secondary, tok-tertiary")
	t.Setenv("GRAPHDB_ADMIN_TOKENS", "adm-1, adm-2")
	t.Setenv("GRAPHDB_ALLOW_AUTH_TOKEN_FOR_ADMIN", "true")
	t.Setenv("GRAPHDB_CORS_ALLOWED_ORIGINS", "https://app.example.com, https://admin.example.com")
	t.Setenv("GRAPHDB_HTTP_READ_HEADER_TIMEOUT", "8s")
	t.Setenv("GRAPHDB_HTTP_READ_TIMEOUT", "45s")
	t.Setenv("GRAPHDB_HTTP_WRITE_TIMEOUT", "5m")
	t.Setenv("GRAPHDB_HTTP_IDLE_TIMEOUT", "90s")
	t.Setenv("GRAPHDB_HTTP_SHUTDOWN_TIMEOUT", "15s")
	t.Setenv("GRAPHDB_HTTP_MAX_WRITE_BODY_BYTES", "64MiB")
	t.Setenv("GRAPHDB_HTTP_MAX_QUERY_BODY_BYTES", "8MiB")
	t.Setenv("GRAPHDB_HTTP_STREAM_MAX_LIFETIME", "45m")
	t.Setenv("GRAPHDB_ACCEPTED_INGEST_LOG_SAMPLE_RATE", "256")

	t.Setenv("GRAPHDB_WRITER_FORWARD_MAX_BODY_BYTES", "48MiB")
	t.Setenv("GRAPHDB_WRITER_FORWARD_BLOCKED_CIDRS", "10.0.0.0/8,172.16.0.0/12")
	t.Setenv("GRAPHDB_WRITER_FORWARD_BLOCKED_HOSTS", "metadata.internal,internal.local")

	t.Setenv("GRAPHDB_DEFAULT_SCHEMA_PRESET", "none")
	t.Setenv("GRAPHDB_ALLOW_BANG_OVERRIDE", "false")
	t.Setenv("GRAPHDB_GOVERNANCE_MODE", "minimal")
	t.Setenv("GRAPHDB_STRICT_CONTENT_HASH", "true")
	t.Setenv("GRAPHDB_PARQUET_COMPRESSION", "zstd")
	t.Setenv("GRAPHDB_PARQUET_COMPACT_COMPRESSION", "gzip")
	t.Setenv("GRAPHDB_PARQUET_COMPACT_LEVEL", "3")
	t.Setenv("GRAPHDB_PARQUET_DICTIONARY", "true")
	t.Setenv("GRAPHDB_TEMP_DIR", "/tmp/graphdb-custom-tmp")
	t.Setenv("GRAPHDB_GRAPH_READ_CACHE_MAX_BYTES", "64MiB")

	t.Setenv("GRAPHDB_MEMORY_BUDGET_BYTES", "1GiB")
	t.Setenv("GRAPHDB_MEMORY_BUDGET_POOL_RATIO", "0.8")

	t.Setenv("GRAPHDB_INGEST_WAL_COALESCE_WINDOW", "2ms")
	t.Setenv("GRAPHDB_INGEST_WAL_CONTROL_RESERVE_BYTES", "16MiB")
	t.Setenv("GRAPHDB_INGEST_WAL_MAX_PAYLOAD_BYTES", "96MiB")
	t.Setenv("GRAPHDB_INGEST_RETRY_INTERVAL", "3s")
	t.Setenv("GRAPHDB_WRITE_BACKPRESSURE_RETRY_AFTER", "4s")

	t.Setenv("GRAPHDB_MAINTENANCE_GC_RUN_BUDGET", "5s")
	t.Setenv("GRAPHDB_MAINTENANCE_GC_MAX_DURATION", "1s")
	t.Setenv("GRAPHDB_MAINTENANCE_GC_CANDIDATE_MAX_DELETES", "512")
	t.Setenv("GRAPHDB_MAINTENANCE_TENANT_TIMEOUT", "5m")
	t.Setenv("GRAPHDB_MAINTENANCE_GC_INODE_PRESSURE_MARGIN_PERCENT", "3")

	t.Setenv("GRAPHDB_QUERY_MAX_LIMIT", "2500")
	t.Setenv("GRAPHDB_QUERY_MAX_DEPTH", "24")
	t.Setenv("GRAPHDB_QUERY_CLAMP_OVERSIZED", "false")
	t.Setenv("GRAPHDB_QUERY_RANGE_SCAN_SELECTIVITY", "0.25")
	t.Setenv("GRAPHDB_QUERY_SORT_COST_MODEL", "nlogn")

	t.Setenv("GRAPHDB_OTLP_SAMPLE_RATIO", "0.1")
	t.Setenv("GRAPHDB_OTLP_EXPORT_TIMEOUT", "12s")
	t.Setenv("GRAPHDB_METRICS_MAX_TENANT_LABELS", "4096")
	t.Setenv("GRAPHDB_METRICS_MAX_SOURCE_LABELS", "512")
	t.Setenv("GRAPHDB_INDEX_HEALTH_MAX_TENANTS", "8192")

	t.Setenv("GRAPHDB_COORD_BLOB_THRESHOLD_BYTES", "128KiB")
	t.Setenv("GRAPHDB_COORD_ARCHIVER_WORKERS", "6")
	t.Setenv("GRAPHDB_COORD_ARCHIVER_MAX_QUEUE", "8192")
	t.Setenv("GRAPHDB_COORD_ARCHIVER_MAX_ATTEMPTS", "20")
	t.Setenv("GRAPHDB_COORD_OWNER_TTL", "90s")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() failed: %v", err)
	}
	if cfg.S3.MaxConns != 256 || cfg.S3.MaxAttempts != 5 || cfg.S3.ResponseHeaderTimeout != 90*time.Second ||
		cfg.S3.DeleteBatchLimit != 500 || cfg.S3.RangeReaderMaxCachedBlocks != 32 ||
		cfg.S3.MaxPreallocReadBytes != 128<<20 || cfg.S3.ThrottleRetryBudget != 3*time.Second ||
		!cfg.S3.DisableBatchDelete || !cfg.S3.DisableDelimiter || !cfg.S3.DisableConditionalGet || !cfg.S3.DisableBucketHead {
		t.Fatalf("unexpected S3 config: %+v", cfg.S3)
	}
	if cfg.Backup.PartSize != 16<<20 || cfg.Backup.Concurrency != 8 || cfg.Backup.CleanupTimeout != 45*time.Second || cfg.Backup.HTTPTimeout != 2*time.Minute {
		t.Fatalf("unexpected Backup config: %+v", cfg.Backup)
	}
	if cfg.AuthToken != "tok-primary,tok-secondary,tok-tertiary" || cfg.AdminToken != "adm-1,adm-2" {
		t.Fatalf("unexpected merged tokens: auth=%q admin=%q", cfg.AuthToken, cfg.AdminToken)
	}
	if !cfg.AllowAuthTokenForAdmin || len(cfg.CORSAllowedOrigins) != 2 ||
		cfg.HTTPReadHeaderTimeout != 8*time.Second || cfg.HTTPReadTimeout != 45*time.Second ||
		cfg.HTTPWriteTimeout != 5*time.Minute || cfg.HTTPIdleTimeout != 90*time.Second ||
		cfg.HTTPShutdownTimeout != 15*time.Second || cfg.HTTPMaxWriteBodyBytes != 64<<20 ||
		cfg.HTTPMaxQueryBodyBytes != 8<<20 || cfg.HTTPStreamMaxLifetime != 45*time.Minute ||
		cfg.AcceptedIngestLogEvery != 256 {
		t.Fatalf("unexpected HTTP config: %+v", cfg)
	}
	if cfg.WriterForwardMaxBodyBytes != 48<<20 || len(cfg.WriterForwardBlockedCIDRs) != 2 || len(cfg.WriterForwardBlockedHosts) != 2 {
		t.Fatalf("unexpected writer forwarding config: max=%d cidrs=%v hosts=%v", cfg.WriterForwardMaxBodyBytes, cfg.WriterForwardBlockedCIDRs, cfg.WriterForwardBlockedHosts)
	}
	if cfg.DefaultSchemaPreset != "none" || cfg.AllowBangOverride || !cfg.AllowBangOverrideSet ||
		cfg.GovernanceMode != "minimal" || !cfg.StrictContentHash ||
		cfg.ParquetCompression != "zstd" || cfg.ParquetCompactCompression != "gzip" || cfg.ParquetCompactLevel != 3 || !cfg.ParquetDictionary ||
		cfg.TempDir != "/tmp/graphdb-custom-tmp" || cfg.GraphReadCacheMaxBytes != 64<<20 || cfg.MemoryBudgetPoolRatio != 0.8 {
		t.Fatalf("unexpected domain/storage config: preset=%q bang=%v gov=%q strict=%v comp=%q/%q/%d dict=%v ratio=%v",
			cfg.DefaultSchemaPreset, cfg.AllowBangOverride, cfg.GovernanceMode, cfg.StrictContentHash,
			cfg.ParquetCompression, cfg.ParquetCompactCompression, cfg.ParquetCompactLevel, cfg.ParquetDictionary, cfg.MemoryBudgetPoolRatio)
	}
	ingestCfg := cfg.IngestServiceConfig()
	if ingestCfg.WAL.CoalesceWindow != 2*time.Millisecond || ingestCfg.WAL.ControlReserveBytes != 16<<20 ||
		ingestCfg.WAL.MaxPayloadBytes != 96<<20 || ingestCfg.WAL.ThrottleRetryBudget != 3*time.Second ||
		ingestCfg.WAL.ThrottleMaxAttempts != 5 || ingestCfg.RetryInterval != 3*time.Second {
		t.Fatalf("unexpected ingest service config: %+v", ingestCfg)
	}
	if bp := cfg.BackpressureConfig(); bp.RetryAfter != 4*time.Second {
		t.Fatalf("unexpected backpressure RetryAfter: %v", bp.RetryAfter)
	}
	if cfg.MaintenanceGC.RunBudget != 5*time.Second || cfg.MaintenanceGC.MaxDuration != time.Second ||
		cfg.MaintenanceGC.CandidateMaxDeletes != 512 || cfg.MaintenanceGC.TenantTimeout != 5*time.Minute ||
		cfg.MaintenanceGC.InodePressureMarginPercent != 3 {
		t.Fatalf("unexpected MaintenanceGC: %+v", cfg.MaintenanceGC)
	}
	if cfg.QueryLimits.MaxLimit != 2500 || cfg.QueryLimits.MaxDepth != 24 ||
		cfg.QueryLimits.ClampOversizedRequests == nil || *cfg.QueryLimits.ClampOversizedRequests ||
		cfg.QueryLimits.RangeScanSelectivity != 0.25 || cfg.QueryLimits.SortCostModel != "nlogn" {
		t.Fatalf("unexpected QueryLimits: %+v", cfg.QueryLimits)
	}
	if cfg.OTLPSampleRatio != 0.1 || cfg.OTLPExportTimeout != 12*time.Second ||
		cfg.MetricsMaxTenantLabels != 4096 || cfg.MetricsMaxSourceLabels != 512 || cfg.IndexHealthMaxTenants != 8192 {
		t.Fatalf("unexpected observability config: sample=%v timeout=%v tenants=%d sources=%d health=%d",
			cfg.OTLPSampleRatio, cfg.OTLPExportTimeout, cfg.MetricsMaxTenantLabels, cfg.MetricsMaxSourceLabels, cfg.IndexHealthMaxTenants)
	}
	if cfg.CoordBlobThresholdBytes != 128<<10 || cfg.CoordArchiverWorkers != 6 ||
		cfg.CoordArchiverMaxQueue != 8192 || cfg.CoordArchiverMaxAttempts != 20 || cfg.CoordOwnerTTL != 90*time.Second {
		t.Fatalf("unexpected coord config: blob=%d workers=%d queue=%d attempts=%d ttl=%v",
			cfg.CoordBlobThresholdBytes, cfg.CoordArchiverWorkers, cfg.CoordArchiverMaxQueue, cfg.CoordArchiverMaxAttempts, cfg.CoordOwnerTTL)
	}
}

func TestGeneralizationConfigDefaultsMatchV29(t *testing.T) {
	t.Setenv("GRAPHDB_STORAGE", "memory")
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() failed: %v", err)
	}
	if cfg.DefaultSchemaPreset != "cmdb-v1" {
		t.Fatalf("DefaultSchemaPreset = %q, want cmdb-v1", cfg.DefaultSchemaPreset)
	}
	if cfg.AllowAuthTokenForAdmin {
		t.Fatalf("AllowAuthTokenForAdmin should default to false (fail closed)")
	}
	if cfg.QueryLimits.ClampOversizedRequests == nil || !*cfg.QueryLimits.ClampOversizedRequests {
		t.Fatalf("QueryLimits.ClampOversizedRequests should default to true")
	}
	if cfg.GovernanceMode != "reconciliation" || cfg.StrictContentHash || !cfg.AllowBangOverride {
		t.Fatalf("unexpected defaults: gov=%q strict=%v bang=%v", cfg.GovernanceMode, cfg.StrictContentHash, cfg.AllowBangOverride)
	}
}
