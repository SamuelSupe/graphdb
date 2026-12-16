package config

import (
	"fmt"
	"math"
	"math/bits"
	"net/url"
	"os"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/backupstore"
	"github.com/SamuelSupe/graphdb/v3/internal/maintenance"
	"github.com/SamuelSupe/graphdb/v3/internal/storage"
)

type Config struct {
	MemoryBudgetBytes                 int64
	S3                                storage.S3Config
	Backup                            backupstore.Config
	Addr                              string
	AdminAddr                         string
	AuthToken                         string
	AdminToken                        string
	RequireTenantScope                bool
	PprofEnabled                      bool
	Mode                              string
	Prefix                            string
	PollInterval                      time.Duration
	ReaderCacheIdleTTL                time.Duration
	ReaderCacheMaxTenants             int
	ReaderCacheMaxBytes               int64
	ReaderCacheLoadTimeout            time.Duration
	ReaderCacheLoadMaxConcurrent      int
	ReaderCacheLoadQueueTimeout       time.Duration
	StoreKind                         string
	WriterLeaseTTL                    time.Duration
	GCGracePeriod                     time.Duration
	QueryMaxConcurrent                int
	QueryMaxPerTenant                 int
	QueryQueueTimeout                 time.Duration
	ReadMaxConcurrent                 int
	ReadMaxPerTenant                  int
	ReadQueueTimeout                  time.Duration
	ReadObjectMaxConcurrent           int
	ReadObjectSingleflight            bool
	ParquetDecodeMaxConcurrent        int
	WriteMaxConcurrent                int
	WriteMaxPerTenant                 int
	WriteQueueTimeout                 time.Duration
	WriteExecutionTimeout             time.Duration
	WriteObjectLatencyThreshold       time.Duration
	WriteObjectErrorWindow            time.Duration
	WriteObjectErrorThreshold         int
	WriteCASConflictWindow            time.Duration
	WriteCASConflictThreshold         int
	WriteMaxCommitTail                int
	WriteMaxObjectsPerTenant          int
	WriteMaxBytesPerTenant            int64
	WriteMaxEntitiesPerTenant         int
	WriteMaxEdgesPerTenant            int
	WriteCacheMaxTenants              int
	MaintenanceMaxBytes               int64
	WriteCacheMaxBytes                int64
	WriterObjectCache                 bool
	WriterObjectCacheMaxBytes         int64
	WriterObjectCacheMaxKeys          int
	WriterObjectCacheNegativeTTL      time.Duration
	IngestCollectorStatusMaterialized bool
	IngestMode                        string
	IngestWALDurability               string
	IngestWALBufferBytes              int64
	IngestWALFsyncInterval            time.Duration
	IngestWALMaxBytes                 int64
	IngestWALSegmentBytes             int64
	IngestWALAppendQueue              int
	IngestWALShards                   int
	IngestWALMaxPerTenant             int
	IngestQueueMemoryBytes            int64
	IngestFlushInterval               time.Duration
	IngestFlushMaxRequests            int
	IngestFlushMaxBytes               int64
	IngestFlushWorkers                int
	IngestFlushTimeout                time.Duration
	IngestShutdownTimeout             time.Duration
	SlowQueryThreshold                time.Duration
	IndexHealthInterval               time.Duration
	MaintenanceInterval               time.Duration
	MaintenanceMaxConcurrent          int
	MaintenanceBuildMaxConcurrent     int
	GCWorkers                         int
	IngestReceiptGCEnabled            bool
	IngestReceiptMaxAge               time.Duration
	MaintenanceGC                     maintenance.GCConfig
	TenantUsageCacheTTL               time.Duration
	ReaderCatchupTimeout              time.Duration
	ReadinessTimeout                  time.Duration
	ReaderIndexCacheEntries           int
	ReaderIndexCacheMaxBytes          int64
	ReaderIndexCacheDir               string
	BlockCacheDir                     string
	BlockCacheMaxMemoryBytes          int64
	BlockCacheMaxDiskBytes            int64
	ReaderEntityPageCacheEntries      int
	ReaderEntityPageCacheMaxBytes     int64
	IndexRangePages                   bool
	IndexFlatLayout                   bool
	IndexIncrementalPacking           bool
	IndexAdjacencyPages               bool
	IndexEntityRecords                bool
	SnapshotLoadConcurrency           int
	CommitSegmentLoadConcurrency      int
	EntityPagePackMaxBytes            int64
	FaultObjectReadDelay              time.Duration
	OTLPEndpoint                      string
	OTLPInsecure                      bool
	ServiceName                       string
	InstanceID                        string
	AdvertiseURL                      string
	WriterForwarding                  bool
	WriterForwardAllowlist            []string
	WriterForwardTimeout              time.Duration
	Coordination                      string
	CoordMode                         string
	CoordStorage                      string
	CoordDataDir                      string
	CoordEndpoints                    []string
	CoordAuthToken                    string
	CoordTLSCAFile                    string
	CoordTLSCertFile                  string
	CoordTLSKeyFile                   string
	CoordTLSServerName                string
	CoordSnapshotInterval             time.Duration
	CoordSnapshotRetention            int
	CoordFsyncInterval                time.Duration
	CoordFsyncIntervalSet             bool
	PostgresDSN                       string
	PostgresSchema                    string
	CoordinatorNamespace              string
}

func defaultParquetDecodeMaxConcurrent() int {
	return min(8, max(4, runtime.GOMAXPROCS(0)))
}

func Load() (Config, error) {
	backup, err := loadBackupConfig()
	if err != nil {
		return Config{}, err
	}
	for _, env := range os.Environ() {
		key, value, _ := strings.Cut(env, "=")
		if value != "" && (strings.HasPrefix(key, "GRAPHDB_POSTGRES_") || strings.HasPrefix(key, "GRAPHDB_COORDINATOR_") || strings.HasPrefix(key, "GRAPHDB_RAFT_")) {
			return Config{}, fmt.Errorf("%s is unsupported in the 3.0 object-storage edition", key)
		}
	}
	s3Cfg, err := loadPrimaryS3Config()
	if err != nil {
		return Config{}, err
	}
	storeKind := strings.ToLower(strings.TrimSpace(os.Getenv("GRAPHDB_STORAGE")))
	if storeKind == "" {
		storeKind = "s3"
	}
	defaultGCGrace := time.Duration(0)
	if storeKind == "s3" {
		defaultGCGrace = 5 * time.Minute
	}
	cfg := Config{
		S3:                                s3Cfg,
		Backup:                            backup,
		Addr:                              getenv("GRAPHDB_ADDR", ":8080"),
		AdminAddr:                         strings.TrimSpace(os.Getenv("GRAPHDB_ADMIN_ADDR")),
		AuthToken:                         strings.TrimSpace(os.Getenv("GRAPHDB_AUTH_TOKEN")),
		AdminToken:                        strings.TrimSpace(os.Getenv("GRAPHDB_ADMIN_TOKEN")),
		Mode:                              strings.ToLower(strings.TrimSpace(getenv("GRAPHDB_MODE", "all"))),
		Prefix:                            getenv("GRAPHDB_PREFIX", "graphdb"),
		PollInterval:                      2 * time.Second,
		ReaderCacheIdleTTL:                15 * time.Minute,
		ReaderCacheMaxTenants:             64,
		ReaderCacheMaxBytes:               512 * 1024 * 1024,
		ReaderCacheLoadTimeout:            time.Minute,
		ReaderCacheLoadMaxConcurrent:      4,
		ReaderCacheLoadQueueTimeout:       2 * time.Second,
		StoreKind:                         storeKind,
		WriterLeaseTTL:                    storage.DefaultWriterLeaseTTL,
		GCGracePeriod:                     defaultGCGrace,
		QueryMaxConcurrent:                64,
		QueryMaxPerTenant:                 32,
		QueryQueueTimeout:                 5 * time.Second,
		ReadMaxConcurrent:                 128,
		ReadMaxPerTenant:                  64,
		ReadQueueTimeout:                  500 * time.Millisecond,
		ReadObjectMaxConcurrent:           128,
		ReadObjectSingleflight:            true,
		ParquetDecodeMaxConcurrent:        defaultParquetDecodeMaxConcurrent(),
		WriteMaxConcurrent:                32,
		WriteMaxPerTenant:                 1,
		WriteQueueTimeout:                 2 * time.Second,
		WriteExecutionTimeout:             90 * time.Second,
		WriteObjectLatencyThreshold:       2 * time.Second,
		WriteObjectErrorWindow:            30 * time.Second,
		WriteObjectErrorThreshold:         1,
		WriteCASConflictWindow:            30 * time.Second,
		WriteCASConflictThreshold:         5,
		WriteCacheMaxTenants:              128,
		WriteMaxCommitTail:                1500,
		MaintenanceMaxBytes:               1 << 30,
		WriteCacheMaxBytes:                512 * 1024 * 1024,
		WriterObjectCache:                 true,
		WriterObjectCacheMaxBytes:         512 * 1024 * 1024,
		WriterObjectCacheMaxKeys:          200000,
		WriterObjectCacheNegativeTTL:      5 * time.Minute,
		IngestCollectorStatusMaterialized: true,
		IngestMode:                        strings.ToLower(strings.TrimSpace(getenv("GRAPHDB_INGEST_MODE", "direct"))),
		IngestWALDurability:               strings.ToLower(strings.TrimSpace(getenv("GRAPHDB_INGEST_WAL_DURABILITY", storage.IngestWALDurabilitySync))),
		IngestWALBufferBytes:              4 * 1024 * 1024,
		IngestWALFsyncInterval:            15 * time.Millisecond,
		IngestWALMaxBytes:                 10 * 1024 * 1024 * 1024,
		IngestWALSegmentBytes:             64 * 1024 * 1024,
		IngestWALAppendQueue:              4096,
		IngestWALShards:                   1,
		IngestQueueMemoryBytes:            256 * 1024 * 1024,
		IngestFlushInterval:               10 * time.Second,
		IngestFlushMaxRequests:            256,
		IngestFlushMaxBytes:               8 * 1024 * 1024,
		IngestFlushWorkers:                1,
		IngestFlushTimeout:                90 * time.Second,
		IngestShutdownTimeout:             30 * time.Second,
		SlowQueryThreshold:                500 * time.Millisecond,
		IndexHealthInterval:               30 * time.Second,
		MaintenanceInterval:               30 * time.Second,
		MaintenanceMaxConcurrent:          8,
		MaintenanceBuildMaxConcurrent:     4,
		GCWorkers:                         6,
		IngestReceiptGCEnabled:            true,
		IngestReceiptMaxAge:               storage.DefaultIngestReceiptMaxAge,
		MaintenanceGC:                     maintenance.DefaultGCConfig(),
		TenantUsageCacheTTL:               60 * time.Second,
		ReaderCatchupTimeout:              20 * time.Second,
		ReadinessTimeout:                  2 * time.Second,
		ReaderIndexCacheEntries:           4096,
		ReaderIndexCacheMaxBytes:          384 * 1024 * 1024,
		BlockCacheMaxMemoryBytes:          128 * 1024 * 1024,
		BlockCacheMaxDiskBytes:            4 * 1024 * 1024 * 1024,
		ReaderEntityPageCacheEntries:      8192,
		ReaderEntityPageCacheMaxBytes:     1 << 30,
		IndexFlatLayout:                   true,
		IndexEntityRecords:                false,
		SnapshotLoadConcurrency:           8,
		CommitSegmentLoadConcurrency:      8,
		EntityPagePackMaxBytes:            32 * 1024 * 1024,
		OTLPEndpoint:                      os.Getenv("GRAPHDB_OTLP_ENDPOINT"),
		ServiceName:                       getenv("GRAPHDB_SERVICE_NAME", "graphdb"),
		InstanceID:                        strings.TrimSpace(os.Getenv("GRAPHDB_INSTANCE_ID")),
		AdvertiseURL:                      strings.TrimRight(strings.TrimSpace(os.Getenv("GRAPHDB_ADVERTISE_URL")), "/"),
		WriterForwardAllowlist:            parseCSVEnv("GRAPHDB_WRITER_FORWARD_ALLOWLIST"),
		WriterForwardTimeout:              30 * time.Second,
		Coordination:                      normalizeCoordination(os.Getenv("GRAPHDB_COORDINATION")),
		CoordMode:                         normalizeCoordMode(os.Getenv("GRAPHDB_COORD_MODE")),
		CoordStorage:                      strings.ToLower(strings.TrimSpace(getenv("GRAPHDB_COORD_STORAGE", "local"))),
		CoordDataDir:                      strings.TrimSpace(getenv("GRAPHDB_COORD_DATA_DIR", "./coord-data")),
		CoordEndpoints:                    parseCSVEnv("GRAPHDB_COORD_ENDPOINTS"),
		CoordAuthToken:                    strings.TrimSpace(os.Getenv("GRAPHDB_COORD_AUTH_TOKEN")),
		CoordTLSCAFile:                    strings.TrimSpace(os.Getenv("GRAPHDB_COORD_TLS_CA_FILE")),
		CoordTLSCertFile:                  strings.TrimSpace(os.Getenv("GRAPHDB_COORD_TLS_CERT_FILE")),
		CoordTLSKeyFile:                   strings.TrimSpace(os.Getenv("GRAPHDB_COORD_TLS_KEY_FILE")),
		CoordTLSServerName:                strings.TrimSpace(os.Getenv("GRAPHDB_COORD_TLS_SERVER_NAME")),
		CoordSnapshotInterval:             30 * time.Second,
		CoordSnapshotRetention:            10,
		CoordFsyncInterval:                2 * time.Millisecond,
		PostgresDSN:                       strings.TrimSpace(os.Getenv("GRAPHDB_POSTGRES_DSN")),
		PostgresSchema:                    strings.TrimSpace(os.Getenv("GRAPHDB_POSTGRES_SCHEMA")),
		CoordinatorNamespace:              strings.TrimSpace(os.Getenv("GRAPHDB_COORDINATOR_NAMESPACE")),
	}
	type boolEnv struct {
		key    string
		target *bool
	}
	type intEnv struct {
		key    string
		target *int
	}
	type int64Env struct {
		key    string
		target *int64
	}
	type bytesEnv struct {
		key    string
		target *int64
	}
	type durationEnv struct {
		key    string
		target *time.Duration
	}
	for _, e := range []boolEnv{
		{"GRAPHDB_S3_DISABLE_INGEST_OPTIMIZATIONS", &cfg.S3.DisableIngestOptimizations},
		{"GRAPHDB_S3_DISABLE_INDEX_OPTIMIZATIONS", &cfg.S3.DisableIndexOptimizations},
		{"GRAPHDB_S3_DISABLE_RECEIPT_DIRECTORY", &cfg.S3.DisableReceiptDirectory},
		{"GRAPHDB_INGEST_RECEIPT_GC_ENABLED", &cfg.IngestReceiptGCEnabled},
		{"GRAPHDB_INDEX_FLAT_LAYOUT", &cfg.IndexFlatLayout},
		{"GRAPHDB_INDEX_INCREMENTAL_PACKING", &cfg.IndexIncrementalPacking},
		{"GRAPHDB_PPROF_ENABLED", &cfg.PprofEnabled},
		{"GRAPHDB_REQUIRE_TENANT_SCOPE", &cfg.RequireTenantScope},
		{"GRAPHDB_READ_OBJECT_SINGLEFLIGHT", &cfg.ReadObjectSingleflight},
		{"GRAPHDB_WRITER_OBJECT_CACHE", &cfg.WriterObjectCache},
		{"GRAPHDB_WRITER_FORWARDING", &cfg.WriterForwarding},
		{"GRAPHDB_INGEST_COLLECTOR_STATUS_MATERIALIZED", &cfg.IngestCollectorStatusMaterialized},
		{"GRAPHDB_INDEX_RANGE_PAGES", &cfg.IndexRangePages},
		{"GRAPHDB_INDEX_ADJACENCY_PAGES", &cfg.IndexAdjacencyPages},
		{"GRAPHDB_INDEX_ENTITY_RECORDS", &cfg.IndexEntityRecords},
		{"GRAPHDB_OTLP_INSECURE", &cfg.OTLPInsecure},
	} {
		if err := loadBoolEnv(e.key, e.target); err != nil {
			return Config{}, err
		}
	}
	// Keep an explicitly configured shared write limit unless the operator
	// selects a separate WAL acceptance window.
	if os.Getenv("GRAPHDB_WRITE_MAX_PER_TENANT") == "" {
		cfg.IngestWALMaxPerTenant = 2
	}
	for _, e := range []intEnv{
		{"GRAPHDB_WRITE_CACHE_MAX_TENANTS", &cfg.WriteCacheMaxTenants},
		{"GRAPHDB_MAINTENANCE_MAX_CONCURRENT", &cfg.MaintenanceMaxConcurrent},
		{"GRAPHDB_MAINTENANCE_BUILD_MAX_CONCURRENT", &cfg.MaintenanceBuildMaxConcurrent},
		{"GRAPHDB_GC_WORKERS", &cfg.GCWorkers},
		{"GRAPHDB_READER_ENTITY_PAGE_CACHE_ENTRIES", &cfg.ReaderEntityPageCacheEntries},
		{"GRAPHDB_READER_CACHE_MAX_TENANTS", &cfg.ReaderCacheMaxTenants},
		{"GRAPHDB_READER_CACHE_LOAD_MAX_CONCURRENT", &cfg.ReaderCacheLoadMaxConcurrent},
		{"GRAPHDB_QUERY_MAX_CONCURRENT", &cfg.QueryMaxConcurrent},
		{"GRAPHDB_QUERY_MAX_PER_TENANT", &cfg.QueryMaxPerTenant},
		{"GRAPHDB_READ_MAX_CONCURRENT", &cfg.ReadMaxConcurrent},
		{"GRAPHDB_READ_MAX_PER_TENANT", &cfg.ReadMaxPerTenant},
		{"GRAPHDB_READ_OBJECT_MAX_CONCURRENT", &cfg.ReadObjectMaxConcurrent},
		{"GRAPHDB_PARQUET_DECODE_MAX_CONCURRENT", &cfg.ParquetDecodeMaxConcurrent},
		{"GRAPHDB_WRITE_MAX_CONCURRENT", &cfg.WriteMaxConcurrent},
		{"GRAPHDB_WRITE_MAX_PER_TENANT", &cfg.WriteMaxPerTenant},
		{"GRAPHDB_WRITE_OBJECT_ERROR_THRESHOLD", &cfg.WriteObjectErrorThreshold},
		{"GRAPHDB_WRITE_CAS_CONFLICT_THRESHOLD", &cfg.WriteCASConflictThreshold},
		{"GRAPHDB_WRITE_MAX_COMMIT_TAIL", &cfg.WriteMaxCommitTail},
		{"GRAPHDB_WRITE_MAX_OBJECTS_PER_TENANT", &cfg.WriteMaxObjectsPerTenant},
		{"GRAPHDB_WRITE_MAX_ENTITIES_PER_TENANT", &cfg.WriteMaxEntitiesPerTenant},
		{"GRAPHDB_WRITE_MAX_EDGES_PER_TENANT", &cfg.WriteMaxEdgesPerTenant},
		{"GRAPHDB_WRITER_OBJECT_CACHE_MAX_KEYS", &cfg.WriterObjectCacheMaxKeys},
		{"GRAPHDB_INGEST_WAL_APPEND_QUEUE", &cfg.IngestWALAppendQueue},
		{"GRAPHDB_INGEST_WAL_SHARDS", &cfg.IngestWALShards},
		{"GRAPHDB_INGEST_WAL_MAX_PER_TENANT", &cfg.IngestWALMaxPerTenant},
		{"GRAPHDB_INGEST_FLUSH_MAX_REQUESTS", &cfg.IngestFlushMaxRequests},
		{"GRAPHDB_INGEST_FLUSH_WORKERS", &cfg.IngestFlushWorkers},
		{"GRAPHDB_READER_INDEX_CACHE_ENTRIES", &cfg.ReaderIndexCacheEntries},
		{"GRAPHDB_SNAPSHOT_LOAD_CONCURRENCY", &cfg.SnapshotLoadConcurrency},
		{"GRAPHDB_COMMIT_SEGMENT_LOAD_CONCURRENCY", &cfg.CommitSegmentLoadConcurrency},
		{"GRAPHDB_COORD_SNAPSHOT_RETENTION", &cfg.CoordSnapshotRetention},
	} {
		if err := loadIntEnv(e.key, e.target); err != nil {
			return Config{}, err
		}
	}
	if cfg.IngestWALMaxPerTenant > 4 {
		return Config{}, fmt.Errorf("GRAPHDB_INGEST_WAL_MAX_PER_TENANT must be between 0 and 4")
	}
	for _, e := range []int64Env{
		{"GRAPHDB_WRITE_MAX_BYTES_PER_TENANT", &cfg.WriteMaxBytesPerTenant},
	} {
		if err := loadInt64Env(e.key, e.target); err != nil {
			return Config{}, err
		}
	}
	for _, e := range []bytesEnv{
		{"GRAPHDB_MEMORY_BUDGET_BYTES", &cfg.MemoryBudgetBytes},
		{"GRAPHDB_READER_ENTITY_PAGE_CACHE_MAX_BYTES", &cfg.ReaderEntityPageCacheMaxBytes},
		{"GRAPHDB_READER_CACHE_MAX_BYTES", &cfg.ReaderCacheMaxBytes},
		{"GRAPHDB_MAINTENANCE_MAX_BYTES", &cfg.MaintenanceMaxBytes},
		{"GRAPHDB_WRITE_CACHE_MAX_BYTES", &cfg.WriteCacheMaxBytes},
		{"GRAPHDB_WRITER_OBJECT_CACHE_MAX_BYTES", &cfg.WriterObjectCacheMaxBytes},
		{"GRAPHDB_INGEST_WAL_BUFFER_BYTES", &cfg.IngestWALBufferBytes},
		{"GRAPHDB_INGEST_WAL_MAX_BYTES", &cfg.IngestWALMaxBytes},
		{"GRAPHDB_INGEST_WAL_SEGMENT_BYTES", &cfg.IngestWALSegmentBytes},
		{"GRAPHDB_INGEST_QUEUE_MEMORY_MAX_BYTES", &cfg.IngestQueueMemoryBytes},
		{"GRAPHDB_INGEST_FLUSH_MAX_BYTES", &cfg.IngestFlushMaxBytes},
		{"GRAPHDB_READER_INDEX_CACHE_MAX_BYTES", &cfg.ReaderIndexCacheMaxBytes},
		{"GRAPHDB_BLOCK_CACHE_MAX_MEMORY_BYTES", &cfg.BlockCacheMaxMemoryBytes},
		{"GRAPHDB_BLOCK_CACHE_MAX_DISK_BYTES", &cfg.BlockCacheMaxDiskBytes},
		{"GRAPHDB_ENTITY_PAGE_PACK_MAX_BYTES", &cfg.EntityPagePackMaxBytes},
	} {
		if err := loadBytesEnv(e.key, e.target); err != nil {
			return Config{}, err
		}
	}
	for _, e := range []durationEnv{
		{"GRAPHDB_INGEST_RECEIPT_MAX_AGE", &cfg.IngestReceiptMaxAge},
		{"GRAPHDB_POLL_INTERVAL", &cfg.PollInterval},
		{"GRAPHDB_READER_CACHE_IDLE_TTL", &cfg.ReaderCacheIdleTTL},
		{"GRAPHDB_READER_CACHE_LOAD_TIMEOUT", &cfg.ReaderCacheLoadTimeout},
		{"GRAPHDB_READER_CACHE_LOAD_QUEUE_TIMEOUT", &cfg.ReaderCacheLoadQueueTimeout},
		{"GRAPHDB_WRITER_LEASE_TTL", &cfg.WriterLeaseTTL},
		{"GRAPHDB_GC_GRACE_PERIOD", &cfg.GCGracePeriod},
		{"GRAPHDB_QUERY_QUEUE_TIMEOUT", &cfg.QueryQueueTimeout},
		{"GRAPHDB_READ_QUEUE_TIMEOUT", &cfg.ReadQueueTimeout},
		{"GRAPHDB_WRITE_QUEUE_TIMEOUT", &cfg.WriteQueueTimeout},
		{"GRAPHDB_WRITE_EXECUTION_TIMEOUT", &cfg.WriteExecutionTimeout},
		{"GRAPHDB_WRITE_OBJECT_LATENCY_THRESHOLD", &cfg.WriteObjectLatencyThreshold},
		{"GRAPHDB_WRITE_OBJECT_ERROR_WINDOW", &cfg.WriteObjectErrorWindow},
		{"GRAPHDB_WRITE_CAS_CONFLICT_WINDOW", &cfg.WriteCASConflictWindow},
		{"GRAPHDB_WRITER_OBJECT_CACHE_NEGATIVE_TTL", &cfg.WriterObjectCacheNegativeTTL},
		{"GRAPHDB_INGEST_WAL_FSYNC_INTERVAL", &cfg.IngestWALFsyncInterval},
		{"GRAPHDB_INGEST_FLUSH_INTERVAL", &cfg.IngestFlushInterval},
		{"GRAPHDB_INGEST_FLUSH_TIMEOUT", &cfg.IngestFlushTimeout},
		{"GRAPHDB_INGEST_SHUTDOWN_TIMEOUT", &cfg.IngestShutdownTimeout},
		{"GRAPHDB_SLOW_QUERY_THRESHOLD", &cfg.SlowQueryThreshold},
		{"GRAPHDB_INDEX_HEALTH_INTERVAL", &cfg.IndexHealthInterval},
		{"GRAPHDB_MAINTENANCE_INTERVAL", &cfg.MaintenanceInterval},
		{"GRAPHDB_TENANT_USAGE_CACHE_TTL", &cfg.TenantUsageCacheTTL},
		{"GRAPHDB_READER_CATCHUP_TIMEOUT", &cfg.ReaderCatchupTimeout},
		{"GRAPHDB_READINESS_TIMEOUT", &cfg.ReadinessTimeout},
		{"GRAPHDB_FAULT_OBJECT_READ_DELAY", &cfg.FaultObjectReadDelay},
		{"GRAPHDB_COORD_SNAPSHOT_INTERVAL", &cfg.CoordSnapshotInterval},
		{"GRAPHDB_COORD_FSYNC_INTERVAL", &cfg.CoordFsyncInterval},
		{"GRAPHDB_WRITER_FORWARD_TIMEOUT", &cfg.WriterForwardTimeout},
	} {
		if err := loadDurationEnv(e.key, e.target); err != nil {
			return Config{}, err
		}
	}
	if os.Getenv("GRAPHDB_COORD_FSYNC_INTERVAL") != "" {
		cfg.CoordFsyncIntervalSet = true
	}
	if os.Getenv("GRAPHDB_S3_DISABLE_CAS") != "" {
		cfg.S3.DisableConditionalWritesSet = true
	}
	if cfg.CoordMode != "s3cas" {
		if !cfg.S3.DisableConditionalWritesSet {
			cfg.S3.DisableConditionalWrites = true
		}
	}
	if cfg.MaintenanceMaxConcurrent < 1 {
		return Config{}, fmt.Errorf("GRAPHDB_MAINTENANCE_MAX_CONCURRENT must be >= 1")
	}
	if cfg.MaintenanceBuildMaxConcurrent < 1 {
		return Config{}, fmt.Errorf("GRAPHDB_MAINTENANCE_BUILD_MAX_CONCURRENT must be >= 1")
	}
	if cfg.IngestReceiptMaxAge < time.Second || cfg.IngestReceiptMaxAge%time.Second != 0 {
		return Config{}, fmt.Errorf("GRAPHDB_INGEST_RECEIPT_MAX_AGE must be a positive whole number of seconds")
	}
	if cfg.GCWorkers < 1 {
		return Config{}, fmt.Errorf("GRAPHDB_GC_WORKERS must be >= 1")
	}
	if cfg.IndexAdjacencyPages && !cfg.IndexRangePages {
		return Config{}, fmt.Errorf("GRAPHDB_INDEX_ADJACENCY_PAGES requires GRAPHDB_INDEX_RANGE_PAGES")
	}
	if cfg.WriterLeaseTTL < time.Second {
		return Config{}, fmt.Errorf("GRAPHDB_WRITER_LEASE_TTL must be >= 1s")
	}
	cfg.ReaderIndexCacheDir = strings.TrimSpace(os.Getenv("GRAPHDB_READER_INDEX_CACHE_DIR"))
	cfg.BlockCacheDir = strings.TrimSpace(os.Getenv("GRAPHDB_BLOCK_CACHE_DIR"))
	if err := loadMaintenanceGCConfig(&cfg.MaintenanceGC); err != nil {
		return Config{}, err
	}
	prefix, err := normalizeObjectPrefix(cfg.Prefix)
	if err != nil {
		return Config{}, err
	}
	cfg.Prefix = prefix

	switch cfg.Mode {
	case "all", "writer", "reader":
	default:
		return Config{}, fmt.Errorf("unsupported GRAPHDB_MODE %q (expected all, writer, or reader)", cfg.Mode)
	}
	if err := cfg.validateObjectStore(); err != nil {
		return Config{}, err
	}
	if err := cfg.ValidateCoordination(); err != nil {
		return Config{}, err
	}
	if err := cfg.applyMemoryBudget(); err != nil {
		return Config{}, err
	}
	if err := cfg.validateIngest(); err != nil {
		return Config{}, err
	}
	if cfg.PprofEnabled && cfg.AdminAddr == "" {
		return Config{}, fmt.Errorf("GRAPHDB_ADMIN_ADDR is required when GRAPHDB_PPROF_ENABLED=true")
	}
	if cfg.AdminAddr != "" && cfg.AdminAddr == cfg.Addr {
		return Config{}, fmt.Errorf("GRAPHDB_ADMIN_ADDR must differ from GRAPHDB_ADDR")
	}
	return cfg, nil
}

func loadPrimaryS3Config() (storage.S3Config, error) {
	endpoint := firstNonEmptyEnv("GRAPHDB_S3_ENDPOINT", "S3_ENDPOINT")
	cfg := storage.S3Config{
		Bucket:          firstNonEmptyEnv("GRAPHDB_S3_BUCKET", "S3_BUCKET"),
		Endpoint:        endpoint,
		Region:          firstNonEmptyEnv("GRAPHDB_S3_REGION", "S3_REGION"),
		AccessKeyID:     firstNonEmptyEnv("GRAPHDB_S3_ACCESS_KEY_ID", "S3_ACCESS_KEY_ID"),
		SecretAccessKey: firstNonEmptyEnv("GRAPHDB_S3_SECRET_ACCESS_KEY", "S3_SECRET_ACCESS_KEY"),
		SessionToken:    firstNonEmptyEnv("GRAPHDB_S3_SESSION_TOKEN", "S3_SESSION_TOKEN"),
		PathStyle:       endpoint != "",
	}
	if cfg.Region == "" {
		cfg.Region = "us-east-1"
	}
	if os.Getenv("GRAPHDB_S3_PATH_STYLE") != "" {
		if err := loadBoolEnv("GRAPHDB_S3_PATH_STYLE", &cfg.PathStyle); err != nil {
			return cfg, err
		}
	} else if os.Getenv("S3_PATH_STYLE") != "" {
		if err := loadBoolEnv("S3_PATH_STYLE", &cfg.PathStyle); err != nil {
			return cfg, err
		}
	}
	if err := loadBytesEnv("GRAPHDB_S3_RANGE_BLOCK_BYTES", &cfg.RangeBlockBytes); err != nil {
		return cfg, err
	}
	if err := loadBytesEnv("GRAPHDB_S3_MAX_INLINE_OBJECT_BYTES", &cfg.MaxInlineObjectBytes); err != nil {
		return cfg, err
	}
	if err := loadBoolEnv("GRAPHDB_S3_DISABLE_CAS", &cfg.DisableConditionalWrites); err != nil {
		return cfg, err
	}
	return cfg, nil
}

func firstNonEmptyEnv(keys ...string) string {
	for _, key := range keys {
		if v := strings.TrimSpace(os.Getenv(key)); v != "" {
			return v
		}
	}
	return ""
}

// Reserve a quarter for transient work like decoding, queries and checkpoint
// encoding. These are pool admission estimates, not a bound on process RSS.
// Never increase a smaller operator limit or turn a disabled cache back on.
func (cfg *Config) applyMemoryBudget() error {
	if cfg.MemoryBudgetBytes == 0 {
		return nil
	}
	if cfg.MemoryBudgetBytes < 64<<20 {
		return fmt.Errorf("GRAPHDB_MEMORY_BUDGET_BYTES must be zero or at least 64 MiB")
	}
	pools := []*int64{&cfg.ReaderCacheMaxBytes, &cfg.ReaderIndexCacheMaxBytes, &cfg.ReaderEntityPageCacheMaxBytes, &cfg.BlockCacheMaxMemoryBytes, &cfg.MaintenanceMaxBytes}
	if cfg.Mode != "reader" {
		pools = append(pools, &cfg.WriteCacheMaxBytes)
		if cfg.WriterObjectCache {
			if cfg.WriterObjectCacheMaxBytes == 0 {
				cfg.WriterObjectCacheMaxBytes = 512 << 20
			}
			pools = append(pools, &cfg.WriterObjectCacheMaxBytes)
		}
		if cfg.IngestMode == "wal" {
			pools = append(pools, &cfg.IngestQueueMemoryBytes)
		}
	}
	// Zero on these pools selects a built-in default rather than disabling it.
	if cfg.ReaderCacheMaxBytes == 0 {
		cfg.ReaderCacheMaxBytes = 512 << 20
	}
	if cfg.MaintenanceMaxBytes == 0 {
		cfg.MaintenanceMaxBytes = 1 << 30
	}
	if cfg.ReaderIndexCacheMaxBytes == 0 {
		cfg.ReaderIndexCacheMaxBytes = 384 << 20
	}
	if cfg.ReaderEntityPageCacheMaxBytes == 0 {
		cfg.ReaderEntityPageCacheMaxBytes = 1 << 30
	}
	var total int64
	for _, p := range pools {
		if *p > math.MaxInt64-total {
			return fmt.Errorf("configured memory pools exceed int64 capacity")
		}
		total += *p
	}
	limit := cfg.MemoryBudgetBytes/4*3 - int64(len(pools))
	if total > limit {
		// Allocate proportionally without overflowing when multiplying byte counts.
		for _, p := range pools {
			if *p == 0 {
				continue
			}
			hi, lo := bits.Mul64(uint64(*p), uint64(limit))
			n, _ := bits.Div64(hi, lo, uint64(total))
			*p = max(1, int64(n))
		}
	}
	return nil
}

func (cfg Config) validateIngest() error {
	if cfg.Mode == "reader" {
		if cfg.IngestMode == "" || cfg.IngestMode == "direct" || cfg.IngestMode == "wal" {
			return nil
		}
		return fmt.Errorf("unsupported GRAPHDB_INGEST_MODE %q", cfg.IngestMode)
	}
	switch cfg.IngestMode {
	case "direct":
		return nil
	case "wal":
		return cfg.IngestServiceConfig().Validate()
	default:
		return fmt.Errorf("unsupported GRAPHDB_INGEST_MODE %q", cfg.IngestMode)
	}
}

func (cfg Config) IngestServiceConfig() storage.IngestServiceConfig {
	return storage.IngestServiceConfig{
		OwnerID:   cfg.InstanceID,
		WALShards: cfg.IngestWALShards,
		WAL: storage.IngestWALConfig{
			Durability:    cfg.IngestWALDurability,
			BufferBytes:   int(cfg.IngestWALBufferBytes),
			FsyncInterval: cfg.IngestWALFsyncInterval,
			AcceptWindow:  cfg.IngestWALMaxPerTenant,
			MaxBytes:      cfg.IngestWALMaxBytes,
			SegmentBytes:  cfg.IngestWALSegmentBytes,
			AppendQueue:   cfg.IngestWALAppendQueue,
			LeaseTTL:      cfg.WriterLeaseTTL,
		},
		QueueMemoryBytes: cfg.IngestQueueMemoryBytes,
		AdaptiveFlush:    cfg.IngestWALMaxPerTenant > 1,
		FlushInterval:    cfg.IngestFlushInterval,
		FlushMaxRequests: cfg.IngestFlushMaxRequests,
		FlushMaxBytes:    cfg.IngestFlushMaxBytes,
		FlushWorkers:     cfg.IngestFlushWorkers,
		FlushTimeout:     cfg.IngestFlushTimeout,
		RetryInterval:    time.Second,
	}
}

func (cfg Config) ValidateCoordination() error {
	mode := cfg.coordinationMode()
	if mode != storage.CoordinationLocal && mode != "object" {
		return fmt.Errorf("GRAPHDB_COORDINATION=%s is unsupported in 3.0; use object (or default local/object CAS)", cfg.Coordination)
	}
	for _, key := range []string{"GRAPHDB_WRITE_CAS_MAX_RETRIES", "GRAPHDB_COORDINATOR_IDEMPOTENCY_RETENTION", "GRAPHDB_COORDINATOR_PENDING_RESERVATION_TTL", "GRAPHDB_COORDINATOR_OUTBOX_RETENTION", "GRAPHDB_COORDINATOR_CLEANUP_INTERVAL", "GRAPHDB_COORDINATOR_CLEANUP_BATCH_SIZE"} {
		if os.Getenv(key) != "" {
			return fmt.Errorf("%s is unsupported in the 3.0 object-storage edition", key)
		}
	}
	if cfg.PostgresDSN != "" || cfg.CoordinatorNamespace != "" || cfg.PostgresSchema != "" {
		return fmt.Errorf("PostgreSQL coordinator configuration is unsupported")
	}
	coordMode := normalizeCoordMode(cfg.CoordMode)
	switch coordMode {
	case "s3cas":
		if cfg.S3.DisableConditionalWrites {
			return fmt.Errorf("GRAPHDB_S3_DISABLE_CAS=true cannot be used with GRAPHDB_COORD_MODE=s3cas; set GRAPHDB_COORD_MODE=embedded or remote")
		}
	case "embedded":
		if strings.EqualFold(strings.TrimSpace(cfg.Mode), "reader") {
			return fmt.Errorf("GRAPHDB_MODE=reader cannot use GRAPHDB_COORD_MODE=embedded; use remote or s3cas")
		}
		coordStorage := strings.ToLower(strings.TrimSpace(cfg.CoordStorage))
		if coordStorage == "" {
			coordStorage = "local"
		}
		switch coordStorage {
		case "local":
			if strings.TrimSpace(cfg.CoordDataDir) == "" {
				return fmt.Errorf("GRAPHDB_COORD_DATA_DIR is required when GRAPHDB_COORD_MODE=embedded and GRAPHDB_COORD_STORAGE=local")
			}
		case "memory":
		default:
			return fmt.Errorf("unsupported GRAPHDB_COORD_STORAGE %q (expected local or memory)", cfg.CoordStorage)
		}
	case "remote":
		if len(cfg.CoordEndpoints) == 0 {
			return fmt.Errorf("GRAPHDB_COORD_ENDPOINTS is required when GRAPHDB_COORD_MODE=remote")
		}
		if (strings.TrimSpace(cfg.CoordTLSCertFile) == "") != (strings.TrimSpace(cfg.CoordTLSKeyFile) == "") {
			return fmt.Errorf("GRAPHDB_COORD_TLS_CERT_FILE and GRAPHDB_COORD_TLS_KEY_FILE must both be set for mTLS")
		}
		requireHTTPS := strings.TrimSpace(cfg.CoordTLSCAFile) != "" || strings.TrimSpace(cfg.CoordTLSCertFile) != "" ||
			strings.TrimSpace(cfg.CoordTLSKeyFile) != "" || strings.TrimSpace(cfg.CoordTLSServerName) != ""
		for _, ep := range cfg.CoordEndpoints {
			u, err := url.Parse(strings.TrimRight(strings.TrimSpace(ep), "/"))
			if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
				return fmt.Errorf("invalid GRAPHDB_COORD_ENDPOINTS entry %q (expected clean http:// or https:// URL)", ep)
			}
			if requireHTTPS && u.Scheme != "https" {
				return fmt.Errorf("GRAPHDB_COORD_ENDPOINTS entry %q must use https:// when Coord TLS is configured", ep)
			}
		}
	default:
		return fmt.Errorf("unsupported GRAPHDB_COORD_MODE %q (expected s3cas, embedded, or remote)", cfg.CoordMode)
	}
	return nil
}

func normalizeCoordMode(value string) string {
	value = strings.ToLower(strings.TrimSpace(value))
	if value == "" {
		return "s3cas"
	}
	return value
}

func parseCSVEnv(key string) []string {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if trimmed := strings.TrimSpace(p); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}

func (cfg Config) coordinationMode() string {
	return normalizeCoordination(cfg.Coordination)
}

func normalizeCoordination(value string) string {
	value = strings.ToLower(strings.TrimSpace(value))
	if value == "" {
		return storage.CoordinationLocal
	}
	return value
}

func (cfg Config) BackpressureConfig() storage.BackpressureConfig {
	return storage.BackpressureConfig{
		ObjectLatencyThreshold: cfg.WriteObjectLatencyThreshold,
		ObjectErrorWindow:      cfg.WriteObjectErrorWindow,
		ObjectErrorThreshold:   cfg.WriteObjectErrorThreshold,
		CASConflictWindow:      cfg.WriteCASConflictWindow,
		CASConflictThreshold:   cfg.WriteCASConflictThreshold,
		MaxCommitTail:          cfg.WriteMaxCommitTail,
		MaxObjectsPerTenant:    cfg.WriteMaxObjectsPerTenant,
		MaxBytesPerTenant:      cfg.WriteMaxBytesPerTenant,
		MaxEntitiesPerTenant:   cfg.WriteMaxEntitiesPerTenant,
		MaxEdgesPerTenant:      cfg.WriteMaxEdgesPerTenant,
		RetryAfter:             2 * time.Second,
	}
}

func (cfg Config) WriterObjectCacheConfig() storage.WriterObjectCacheConfig {
	return storage.WriterObjectCacheConfig{
		MaxBytes:    cfg.WriterObjectCacheMaxBytes,
		MaxKeys:     cfg.WriterObjectCacheMaxKeys,
		NegativeTTL: cfg.WriterObjectCacheNegativeTTL,
	}
}

func loadMaintenanceGCConfig(gc *maintenance.GCConfig) error {
	const prefix = "GRAPHDB_MAINTENANCE_GC_"
	if err := loadIntEnv(prefix+"MAX_DELETES", &gc.MaxDeletes); err != nil {
		return err
	}
	if gc.MaxDeletes == 0 {
		return fmt.Errorf("%sMAX_DELETES must be > 0", prefix)
	}
	for _, setting := range []struct {
		name   string
		value  *time.Duration
		zeroOK bool
	}{
		{"RUN_BUDGET", &gc.RunBudget, false},
		{"CONTINUATION_INTERVAL", &gc.ContinuationInterval, false},
	} {
		key := prefix + setting.name
		if err := loadDurationEnv(key, setting.value); err != nil {
			return err
		}
		if !setting.zeroOK && *setting.value == 0 {
			return fmt.Errorf("%s must be > 0", key)
		}
	}
	return nil
}

func loadBoolEnv(key string, target *bool) error {
	raw := os.Getenv(key)
	if raw == "" {
		return nil
	}
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "1", "true", "yes", "y", "on":
		*target = true
	case "0", "false", "no", "n", "off":
		*target = false
	default:
		return fmt.Errorf("%s must be a boolean", key)
	}
	return nil
}

func loadIntEnv(key string, target *int) error {
	raw := os.Getenv(key)
	if raw == "" {
		return nil
	}
	value, err := strconv.Atoi(raw)
	if err != nil {
		return fmt.Errorf("%s must be an integer: %w", key, err)
	}
	if value < 0 {
		return fmt.Errorf("%s must be >= 0", key)
	}
	*target = value
	return nil
}

func loadInt64Env(key string, target *int64) error {
	raw := os.Getenv(key)
	if raw == "" {
		return nil
	}
	value, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return fmt.Errorf("%s must be an integer: %w", key, err)
	}
	if value < 0 {
		return fmt.Errorf("%s must be >= 0", key)
	}
	*target = value
	return nil
}

func loadBytesEnv(key string, target *int64) error {
	raw := os.Getenv(key)
	if raw == "" {
		return nil
	}
	value, err := parseBytes(raw)
	if err != nil {
		return fmt.Errorf("%s must be a byte size: %w", key, err)
	}
	if value < 0 {
		return fmt.Errorf("%s must be >= 0", key)
	}
	*target = value
	return nil
}

func loadDurationEnv(key string, target *time.Duration) error {
	raw := os.Getenv(key)
	if raw == "" {
		return nil
	}
	value, err := time.ParseDuration(raw)
	if err != nil {
		return fmt.Errorf("%s must be a duration: %w", key, err)
	}
	if value < 0 {
		return fmt.Errorf("%s must be >= 0", key)
	}
	*target = value
	return nil
}

func parseBytes(raw string) (int64, error) {
	value := strings.TrimSpace(raw)
	if value == "" {
		return 0, fmt.Errorf("empty value")
	}
	lower := strings.ToLower(value)
	multipliers := []struct {
		suffix string
		mul    int64
	}{
		{"kib", 1024},
		{"mib", 1024 * 1024},
		{"gib", 1024 * 1024 * 1024},
		{"kb", 1000},
		{"mb", 1000 * 1000},
		{"gb", 1000 * 1000 * 1000},
		{"b", 1},
	}
	for _, multiplier := range multipliers {
		if strings.HasSuffix(lower, multiplier.suffix) {
			number := strings.TrimSpace(value[:len(value)-len(multiplier.suffix)])
			parsed, err := strconv.ParseInt(number, 10, 64)
			if err != nil {
				return 0, err
			}
			if parsed > math.MaxInt64/multiplier.mul || parsed < math.MinInt64/multiplier.mul {
				return 0, fmt.Errorf("byte size overflows int64")
			}
			return parsed * multiplier.mul, nil
		}
	}
	return strconv.ParseInt(value, 10, 64)
}

func (cfg Config) validateObjectStore() error {
	kind := strings.ToLower(strings.TrimSpace(cfg.StoreKind))
	if kind == "" {
		kind = "s3"
	}
	switch kind {
	case "s3":
		if strings.TrimSpace(cfg.S3.Bucket) == "" {
			return fmt.Errorf("GRAPHDB_S3_BUCKET (or S3_BUCKET) is required when GRAPHDB_STORAGE=s3")
		}
		if err := cfg.S3.Validate(); err != nil {
			return err
		}
	case "memory":
	default:
		return fmt.Errorf("GRAPHDB_STORAGE=%s is unsupported in 3.0; use s3 or memory", cfg.StoreKind)
	}
	for _, key := range []string{"GRAPHDB_DATA_DIR", "GRAPHDB_DISK_SYNC_MODE", "GRAPHDB_WRITER_TOPOLOGY"} {
		if os.Getenv(key) != "" {
			return fmt.Errorf("%s is unsupported in the 3.0 object-storage edition", key)
		}
	}
	return nil
}

func (cfg Config) ValidateObjectStore() error {
	return cfg.validateObjectStore()
}

func normalizeObjectPrefix(prefix string) (string, error) {
	prefix = strings.Trim(strings.TrimSpace(prefix), "/")
	if prefix == "" {
		return "", nil
	}
	if strings.Contains(prefix, "\\") {
		return "", fmt.Errorf("GRAPHDB_PREFIX contains invalid path separator")
	}
	for _, part := range strings.Split(prefix, "/") {
		if part == "" || part == "." || part == ".." {
			return "", fmt.Errorf("GRAPHDB_PREFIX contains invalid path segment %q", part)
		}
	}
	return prefix, nil
}

func getenv(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}
