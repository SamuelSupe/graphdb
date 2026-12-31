package config

import (
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/SamuelSupe/graphdb/v2/internal/backupstore"
	"github.com/SamuelSupe/graphdb/v2/internal/graph"
	"github.com/SamuelSupe/graphdb/v2/internal/maintenance"
	"github.com/SamuelSupe/graphdb/v2/internal/query"
	"github.com/SamuelSupe/graphdb/v2/internal/storage"
)

type Config struct {
	Raft                              RaftConfig
	Backup                            backupstore.Config
	Addr                              string
	AdminAddr                         string
	AuthToken                         string
	AdminToken                        string
	AllowAuthTokenForAdmin            bool
	CORSAllowedOrigins                []string
	RequireTenantScope                bool
	HTTPReadHeaderTimeout             time.Duration
	HTTPReadTimeout                   time.Duration
	HTTPWriteTimeout                  time.Duration
	HTTPIdleTimeout                   time.Duration
	HTTPShutdownTimeout               time.Duration
	HTTPMaxWriteBodyBytes             int64
	HTTPMaxQueryBodyBytes             int64
	HTTPStreamMaxLifetime             time.Duration
	AcceptedIngestLogEvery            int
	DefaultSchemaPreset               string
	AllowBangOverride                 bool
	GovernanceMode                    string
	StrictContentHash                 bool
	ParquetCompression                string
	ParquetDictionary                 bool
	TempDir                           string
	GraphReadCacheMaxBytes            int64
	QueryLimits                       query.LimitsConfig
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
	DataDir                           string
	DiskSyncMode                      string
	DiskMinFreeBytes                  int64
	DiskMinFreePercent                int
	DiskMinFreeInodes                 int64
	DiskMinFreeInodesPercent          int
	StoreKind                         string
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
	WriteBackpressureRetryAfter       time.Duration
	IngestCollectorStatusMaterialized bool
	IngestMode                        string
	IngestWALDir                      string
	IngestWALDurability               string
	IngestWALBufferBytes              int64
	IngestWALFsyncInterval            time.Duration
	IngestWALCoalesceWindow           time.Duration
	IngestWALControlReserveBytes      int64
	IngestWALMaxBytes                 int64
	IngestWALSegmentBytes             int64
	IngestWALAppendQueue              int
	IngestQueueMemoryBytes            int64
	HAIngestReceiptRetention          time.Duration
	PartitionIngestReceiptRetention   time.Duration
	IngestFlushInterval               time.Duration
	IngestFlushMaxRequests            int
	IngestFlushMaxBytes               int64
	IngestFlushWorkers                int
	IngestFlushTimeout                time.Duration
	IngestRetryInterval               time.Duration
	IngestShutdownTimeout             time.Duration
	SlowQueryThreshold                time.Duration
	IndexHealthInterval               time.Duration
	MaintenanceInterval               time.Duration
	MaintenanceMaxConcurrent          int
	MaintenanceBuildMaxConcurrent     int
	GCWorkers                         int
	IngestReceiptGCEnabled            bool
	IngestReceiptMaxAge               time.Duration
	EmptyDirectoryGCInterval          time.Duration
	EmptyDirectoryGCWorkers           int
	MaintenanceGC                     maintenance.GCConfig
	TenantUsageCacheTTL               time.Duration
	ReaderCatchupTimeout              time.Duration
	ReadinessTimeout                  time.Duration
	ReaderIndexCacheEntries           int
	ReaderIndexCacheMaxBytes          int64
	ReaderIndexCacheDir               string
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
	OTLPSampleRatio                   float64
	OTLPExportTimeout                 time.Duration
	MetricsMaxTenantLabels            int
	MetricsMaxSourceLabels            int
	IndexHealthMaxTenants             int
	ServiceName                       string
	InstanceID                        string
	Coordination                      string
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
		if value != "" && (strings.HasPrefix(key, "GRAPHDB_POSTGRES_") || strings.HasPrefix(key, "GRAPHDB_COORDINATOR_")) {
			return Config{}, fmt.Errorf("%s is unsupported in the local disk edition", key)
		}
	}
	cfg := Config{
		Backup:                            backup,
		Addr:                              getenv("GRAPHDB_ADDR", ":8080"),
		AdminAddr:                         strings.TrimSpace(os.Getenv("GRAPHDB_ADMIN_ADDR")),
		AuthToken:                         strings.TrimSpace(os.Getenv("GRAPHDB_AUTH_TOKEN")),
		AdminToken:                        strings.TrimSpace(os.Getenv("GRAPHDB_ADMIN_TOKEN")),
		HTTPReadHeaderTimeout:             5 * time.Second,
		HTTPReadTimeout:                   60 * time.Second,
		HTTPWriteTimeout:                  10 * time.Minute,
		HTTPIdleTimeout:                   2 * time.Minute,
		HTTPShutdownTimeout:               10 * time.Second,
		HTTPMaxWriteBodyBytes:             32 << 20,
		HTTPMaxQueryBodyBytes:             4 << 20,
		HTTPStreamMaxLifetime:             30 * time.Minute,
		AcceptedIngestLogEvery:            1024,
		DefaultSchemaPreset:               string(graph.SchemaPresetCMDBV1),
		AllowBangOverride:                 true,
		GovernanceMode:                    storage.GovernanceModeReconciliation,
		ParquetCompression:                "snappy",
		TempDir:                           strings.TrimSpace(os.Getenv("GRAPHDB_TEMP_DIR")),
		GraphReadCacheMaxBytes:            32 << 20,
		QueryLimits:                       query.DefaultLimitsConfig(),
		Mode:                              getenv("GRAPHDB_MODE", "all"),
		Prefix:                            getenv("GRAPHDB_PREFIX", "graphdb"),
		PollInterval:                      2 * time.Second,
		ReaderCacheIdleTTL:                15 * time.Minute,
		ReaderCacheMaxTenants:             64,
		ReaderCacheMaxBytes:               512 * 1024 * 1024,
		ReaderCacheLoadTimeout:            time.Minute,
		ReaderCacheLoadMaxConcurrent:      4,
		ReaderCacheLoadQueueTimeout:       2 * time.Second,
		DataDir:                           getenv("GRAPHDB_DATA_DIR", ".graphdb"),
		DiskSyncMode:                      strings.ToLower(strings.TrimSpace(os.Getenv("GRAPHDB_DISK_SYNC_MODE"))),
		DiskMinFreeBytes:                  256 << 20,
		DiskMinFreePercent:                5,
		DiskMinFreeInodes:                 1024,
		DiskMinFreeInodesPercent:          5,
		StoreKind:                         os.Getenv("GRAPHDB_STORAGE"),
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
		WriteBackpressureRetryAfter:       2 * time.Second,
		IngestCollectorStatusMaterialized: true,
		IngestMode:                        strings.ToLower(strings.TrimSpace(getenv("GRAPHDB_INGEST_MODE", "direct"))),
		IngestWALDurability:               strings.ToLower(strings.TrimSpace(getenv("GRAPHDB_INGEST_WAL_DURABILITY", storage.IngestWALDurabilitySync))),
		IngestWALBufferBytes:              4 * 1024 * 1024,
		IngestWALFsyncInterval:            5 * time.Millisecond,
		IngestWALCoalesceWindow:           200 * time.Microsecond,
		IngestWALMaxBytes:                 10 * 1024 * 1024 * 1024,
		IngestWALSegmentBytes:             256 * 1024 * 1024,
		IngestWALAppendQueue:              4096,
		IngestQueueMemoryBytes:            256 * 1024 * 1024,
		IngestFlushInterval:               10 * time.Second,
		IngestFlushMaxRequests:            256,
		IngestFlushMaxBytes:               8 * 1024 * 1024,
		IngestFlushWorkers:                1,
		IngestFlushTimeout:                90 * time.Second,
		IngestRetryInterval:               time.Second,
		IngestShutdownTimeout:             30 * time.Second,
		SlowQueryThreshold:                500 * time.Millisecond,
		IndexHealthInterval:               30 * time.Second,
		MaintenanceInterval:               30 * time.Second,
		MaintenanceMaxConcurrent:          8,
		MaintenanceBuildMaxConcurrent:     4,
		GCWorkers:                         6,
		IngestReceiptGCEnabled:            true,
		IngestReceiptMaxAge:               storage.DefaultIngestReceiptMaxAge,
		EmptyDirectoryGCInterval:          250 * time.Millisecond,
		EmptyDirectoryGCWorkers:           6,
		MaintenanceGC:                     maintenance.DefaultGCConfig(),
		TenantUsageCacheTTL:               60 * time.Second,
		ReaderCatchupTimeout:              20 * time.Second,
		ReadinessTimeout:                  2 * time.Second,
		ReaderIndexCacheEntries:           4096,
		ReaderIndexCacheMaxBytes:          384 * 1024 * 1024,
		ReaderEntityPageCacheEntries:      8192,
		ReaderEntityPageCacheMaxBytes:     1 << 30,
		IndexFlatLayout:                   true,
		IndexEntityRecords:                false,
		SnapshotLoadConcurrency:           8,
		CommitSegmentLoadConcurrency:      8,
		EntityPagePackMaxBytes:            32 * 1024 * 1024,
		OTLPEndpoint:                      os.Getenv("GRAPHDB_OTLP_ENDPOINT"),
		OTLPSampleRatio:                   1.0,
		MetricsMaxTenantLabels:            1024,
		MetricsMaxSourceLabels:            256,
		IndexHealthMaxTenants:             4096,
		ServiceName:                       getenv("GRAPHDB_SERVICE_NAME", "graphdb"),
		InstanceID:                        strings.TrimSpace(os.Getenv("GRAPHDB_INSTANCE_ID")),
		Coordination:                      normalizeCoordination(os.Getenv("GRAPHDB_COORDINATION")),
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
	if err := loadIntEnv("GRAPHDB_WRITE_CACHE_MAX_TENANTS", &cfg.WriteCacheMaxTenants); err != nil {
		return Config{}, err
	}
	if err := loadIntEnv("GRAPHDB_MAINTENANCE_MAX_CONCURRENT", &cfg.MaintenanceMaxConcurrent); err != nil {
		return Config{}, err
	}
	if err := loadIntEnv("GRAPHDB_MAINTENANCE_BUILD_MAX_CONCURRENT", &cfg.MaintenanceBuildMaxConcurrent); err != nil {
		return Config{}, err
	}
	if err := loadBoolEnv("GRAPHDB_INGEST_RECEIPT_GC_ENABLED", &cfg.IngestReceiptGCEnabled); err != nil {
		return Config{}, err
	}
	if err := loadDurationEnv("GRAPHDB_INGEST_RECEIPT_MAX_AGE", &cfg.IngestReceiptMaxAge); err != nil {
		return Config{}, err
	}
	if err := loadIntEnv("GRAPHDB_GC_WORKERS", &cfg.GCWorkers); err != nil {
		return Config{}, err
	}
	if err := loadDurationEnv("GRAPHDB_EMPTY_DIRECTORY_GC_INTERVAL", &cfg.EmptyDirectoryGCInterval); err != nil {
		return Config{}, err
	}
	if err := loadIntEnv("GRAPHDB_EMPTY_DIRECTORY_GC_WORKERS", &cfg.EmptyDirectoryGCWorkers); err != nil {
		return Config{}, err
	}
	if err := loadIntEnv("GRAPHDB_READER_ENTITY_PAGE_CACHE_ENTRIES", &cfg.ReaderEntityPageCacheEntries); err != nil {
		return Config{}, err
	}
	if err := loadBytesEnv("GRAPHDB_READER_ENTITY_PAGE_CACHE_MAX_BYTES", &cfg.ReaderEntityPageCacheMaxBytes); err != nil {
		return Config{}, err
	}
	if err := loadBoolEnv("GRAPHDB_INDEX_FLAT_LAYOUT", &cfg.IndexFlatLayout); err != nil {
		return Config{}, err
	}
	if err := loadBoolEnv("GRAPHDB_INDEX_INCREMENTAL_PACKING", &cfg.IndexIncrementalPacking); err != nil {
		return Config{}, err
	}
	for _, e := range []boolEnv{
		{"GRAPHDB_ALLOW_AUTH_TOKEN_FOR_ADMIN", &cfg.AllowAuthTokenForAdmin},
		{"GRAPHDB_ALLOW_BANG_OVERRIDE", &cfg.AllowBangOverride},
		{"GRAPHDB_STRICT_CONTENT_HASH", &cfg.StrictContentHash},
		{"GRAPHDB_PARQUET_DICTIONARY", &cfg.ParquetDictionary},
		{"GRAPHDB_PPROF_ENABLED", &cfg.PprofEnabled},
		{"GRAPHDB_REQUIRE_TENANT_SCOPE", &cfg.RequireTenantScope},
		{"GRAPHDB_READ_OBJECT_SINGLEFLIGHT", &cfg.ReadObjectSingleflight},
		{"GRAPHDB_WRITER_OBJECT_CACHE", &cfg.WriterObjectCache},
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
	if rawOrigins := strings.TrimSpace(os.Getenv("GRAPHDB_CORS_ALLOWED_ORIGINS")); rawOrigins != "" {
		for _, item := range strings.Split(rawOrigins, ",") {
			if trimmed := strings.TrimSpace(item); trimmed != "" {
				cfg.CORSAllowedOrigins = append(cfg.CORSAllowedOrigins, trimmed)
			}
		}
	}
	if rawPreset := strings.TrimSpace(os.Getenv("GRAPHDB_DEFAULT_SCHEMA_PRESET")); rawPreset != "" {
		preset, err := graph.ParseSchemaPreset(rawPreset)
		if err != nil {
			return Config{}, fmt.Errorf("GRAPHDB_DEFAULT_SCHEMA_PRESET: %w", err)
		}
		cfg.DefaultSchemaPreset = string(preset)
	}
	if rawGov := strings.ToLower(strings.TrimSpace(os.Getenv("GRAPHDB_GOVERNANCE_MODE"))); rawGov != "" {
		switch rawGov {
		case storage.GovernanceModeReconciliation, storage.GovernanceModeMinimal:
			cfg.GovernanceMode = rawGov
		default:
			return Config{}, fmt.Errorf("unsupported GRAPHDB_GOVERNANCE_MODE %q", rawGov)
		}
	}
	if rawComp := strings.ToLower(strings.TrimSpace(os.Getenv("GRAPHDB_PARQUET_COMPRESSION"))); rawComp != "" {
		switch rawComp {
		case "snappy", "zstd", "gzip", "none", "uncompressed":
			cfg.ParquetCompression = rawComp
		default:
			return Config{}, fmt.Errorf("unsupported GRAPHDB_PARQUET_COMPRESSION %q", rawComp)
		}
	}
	if rawRatio := strings.TrimSpace(os.Getenv("GRAPHDB_OTLP_SAMPLE_RATIO")); rawRatio != "" {
		ratio, err := strconv.ParseFloat(rawRatio, 64)
		if err != nil || math.IsNaN(ratio) || math.IsInf(ratio, 0) || ratio < -1 || ratio > 1 {
			return Config{}, fmt.Errorf("GRAPHDB_OTLP_SAMPLE_RATIO must be a number between -1 and 1")
		}
		cfg.OTLPSampleRatio = ratio
	}
	if err := loadQueryLimitsEnv(&cfg.QueryLimits); err != nil {
		return Config{}, err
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
	if cfg.EmptyDirectoryGCWorkers < 1 || cfg.EmptyDirectoryGCWorkers > storage.MaxEmptyDirectoryGCWorkers {
		return Config{}, fmt.Errorf("GRAPHDB_EMPTY_DIRECTORY_GC_WORKERS must be between 1 and %d", storage.MaxEmptyDirectoryGCWorkers)
	}
	if cfg.GCWorkers < 1 {
		return Config{}, fmt.Errorf("GRAPHDB_GC_WORKERS must be >= 1")
	}
	if cfg.IndexAdjacencyPages && !cfg.IndexRangePages {
		return Config{}, fmt.Errorf("GRAPHDB_INDEX_ADJACENCY_PAGES requires GRAPHDB_INDEX_RANGE_PAGES")
	}
	for _, e := range []intEnv{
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
		{"GRAPHDB_DISK_MIN_FREE_PERCENT", &cfg.DiskMinFreePercent},
		{"GRAPHDB_DISK_MIN_FREE_INODES_PERCENT", &cfg.DiskMinFreeInodesPercent},
		{"GRAPHDB_WRITE_MAX_ENTITIES_PER_TENANT", &cfg.WriteMaxEntitiesPerTenant},
		{"GRAPHDB_WRITE_MAX_EDGES_PER_TENANT", &cfg.WriteMaxEdgesPerTenant},
		{"GRAPHDB_WRITER_OBJECT_CACHE_MAX_KEYS", &cfg.WriterObjectCacheMaxKeys},
		{"GRAPHDB_INGEST_WAL_APPEND_QUEUE", &cfg.IngestWALAppendQueue},
		{"GRAPHDB_INGEST_FLUSH_MAX_REQUESTS", &cfg.IngestFlushMaxRequests},
		{"GRAPHDB_INGEST_FLUSH_WORKERS", &cfg.IngestFlushWorkers},
		{"GRAPHDB_READER_INDEX_CACHE_ENTRIES", &cfg.ReaderIndexCacheEntries},
		{"GRAPHDB_ACCEPTED_INGEST_LOG_SAMPLE_RATE", &cfg.AcceptedIngestLogEvery},
		{"GRAPHDB_METRICS_MAX_TENANT_LABELS", &cfg.MetricsMaxTenantLabels},
		{"GRAPHDB_METRICS_MAX_SOURCE_LABELS", &cfg.MetricsMaxSourceLabels},
		{"GRAPHDB_INDEX_HEALTH_MAX_TENANTS", &cfg.IndexHealthMaxTenants},
	} {
		if err := loadIntEnv(e.key, e.target); err != nil {
			return Config{}, err
		}
	}
	for _, e := range []int64Env{
		{"GRAPHDB_WRITE_MAX_BYTES_PER_TENANT", &cfg.WriteMaxBytesPerTenant},
		{"GRAPHDB_DISK_MIN_FREE_INODES", &cfg.DiskMinFreeInodes},
	} {
		if err := loadInt64Env(e.key, e.target); err != nil {
			return Config{}, err
		}
	}
	for _, e := range []bytesEnv{
		{"GRAPHDB_READER_CACHE_MAX_BYTES", &cfg.ReaderCacheMaxBytes},
		{"GRAPHDB_DISK_MIN_FREE_BYTES", &cfg.DiskMinFreeBytes},
		{"GRAPHDB_MAINTENANCE_MAX_BYTES", &cfg.MaintenanceMaxBytes},
		{"GRAPHDB_WRITE_CACHE_MAX_BYTES", &cfg.WriteCacheMaxBytes},
		{"GRAPHDB_WRITER_OBJECT_CACHE_MAX_BYTES", &cfg.WriterObjectCacheMaxBytes},
		{"GRAPHDB_INGEST_WAL_BUFFER_BYTES", &cfg.IngestWALBufferBytes},
		{"GRAPHDB_INGEST_WAL_CONTROL_RESERVE_BYTES", &cfg.IngestWALControlReserveBytes},
		{"GRAPHDB_INGEST_WAL_MAX_BYTES", &cfg.IngestWALMaxBytes},
		{"GRAPHDB_INGEST_WAL_SEGMENT_BYTES", &cfg.IngestWALSegmentBytes},
		{"GRAPHDB_INGEST_QUEUE_MEMORY_MAX_BYTES", &cfg.IngestQueueMemoryBytes},
		{"GRAPHDB_INGEST_FLUSH_MAX_BYTES", &cfg.IngestFlushMaxBytes},
		{"GRAPHDB_READER_INDEX_CACHE_MAX_BYTES", &cfg.ReaderIndexCacheMaxBytes},
		{"GRAPHDB_ENTITY_PAGE_PACK_MAX_BYTES", &cfg.EntityPagePackMaxBytes},
		{"GRAPHDB_HTTP_MAX_WRITE_BODY_BYTES", &cfg.HTTPMaxWriteBodyBytes},
		{"GRAPHDB_HTTP_MAX_QUERY_BODY_BYTES", &cfg.HTTPMaxQueryBodyBytes},
		{"GRAPHDB_GRAPH_READ_CACHE_MAX_BYTES", &cfg.GraphReadCacheMaxBytes},
	} {
		if err := loadBytesEnv(e.key, e.target); err != nil {
			return Config{}, err
		}
	}
	for _, e := range []durationEnv{
		{"GRAPHDB_POLL_INTERVAL", &cfg.PollInterval},
		{"GRAPHDB_READER_CACHE_IDLE_TTL", &cfg.ReaderCacheIdleTTL},
		{"GRAPHDB_READER_CACHE_LOAD_TIMEOUT", &cfg.ReaderCacheLoadTimeout},
		{"GRAPHDB_READER_CACHE_LOAD_QUEUE_TIMEOUT", &cfg.ReaderCacheLoadQueueTimeout},
		{"GRAPHDB_QUERY_QUEUE_TIMEOUT", &cfg.QueryQueueTimeout},
		{"GRAPHDB_READ_QUEUE_TIMEOUT", &cfg.ReadQueueTimeout},
		{"GRAPHDB_WRITE_QUEUE_TIMEOUT", &cfg.WriteQueueTimeout},
		{"GRAPHDB_WRITE_EXECUTION_TIMEOUT", &cfg.WriteExecutionTimeout},
		{"GRAPHDB_WRITE_OBJECT_LATENCY_THRESHOLD", &cfg.WriteObjectLatencyThreshold},
		{"GRAPHDB_WRITE_OBJECT_ERROR_WINDOW", &cfg.WriteObjectErrorWindow},
		{"GRAPHDB_WRITE_CAS_CONFLICT_WINDOW", &cfg.WriteCASConflictWindow},
		{"GRAPHDB_WRITER_OBJECT_CACHE_NEGATIVE_TTL", &cfg.WriterObjectCacheNegativeTTL},
		{"GRAPHDB_WRITE_BACKPRESSURE_RETRY_AFTER", &cfg.WriteBackpressureRetryAfter},
		{"GRAPHDB_INGEST_WAL_FSYNC_INTERVAL", &cfg.IngestWALFsyncInterval},
		{"GRAPHDB_INGEST_WAL_COALESCE_WINDOW", &cfg.IngestWALCoalesceWindow},
		{"GRAPHDB_HA_INGEST_RECEIPT_RETENTION", &cfg.HAIngestReceiptRetention},
		{"GRAPHDB_PARTITION_INGEST_RECEIPT_RETENTION", &cfg.PartitionIngestReceiptRetention},
		{"GRAPHDB_INGEST_FLUSH_INTERVAL", &cfg.IngestFlushInterval},
		{"GRAPHDB_INGEST_FLUSH_TIMEOUT", &cfg.IngestFlushTimeout},
		{"GRAPHDB_INGEST_RETRY_INTERVAL", &cfg.IngestRetryInterval},
		{"GRAPHDB_INGEST_SHUTDOWN_TIMEOUT", &cfg.IngestShutdownTimeout},
		{"GRAPHDB_SLOW_QUERY_THRESHOLD", &cfg.SlowQueryThreshold},
		{"GRAPHDB_INDEX_HEALTH_INTERVAL", &cfg.IndexHealthInterval},
		{"GRAPHDB_MAINTENANCE_INTERVAL", &cfg.MaintenanceInterval},
		{"GRAPHDB_TENANT_USAGE_CACHE_TTL", &cfg.TenantUsageCacheTTL},
		{"GRAPHDB_READER_CATCHUP_TIMEOUT", &cfg.ReaderCatchupTimeout},
		{"GRAPHDB_READINESS_TIMEOUT", &cfg.ReadinessTimeout},
		{"GRAPHDB_FAULT_OBJECT_READ_DELAY", &cfg.FaultObjectReadDelay},
		{"GRAPHDB_HTTP_READ_HEADER_TIMEOUT", &cfg.HTTPReadHeaderTimeout},
		{"GRAPHDB_HTTP_READ_TIMEOUT", &cfg.HTTPReadTimeout},
		{"GRAPHDB_HTTP_WRITE_TIMEOUT", &cfg.HTTPWriteTimeout},
		{"GRAPHDB_HTTP_IDLE_TIMEOUT", &cfg.HTTPIdleTimeout},
		{"GRAPHDB_HTTP_SHUTDOWN_TIMEOUT", &cfg.HTTPShutdownTimeout},
		{"GRAPHDB_HTTP_STREAM_MAX_LIFETIME", &cfg.HTTPStreamMaxLifetime},
		{"GRAPHDB_OTLP_EXPORT_TIMEOUT", &cfg.OTLPExportTimeout},
	} {
		if err := loadDurationEnv(e.key, e.target); err != nil {
			return Config{}, err
		}
	}
	if err := cfg.DiskSpacePolicy().Validate(); err != nil {
		return Config{}, err
	}
	if err := loadIntEnv("GRAPHDB_SNAPSHOT_LOAD_CONCURRENCY", &cfg.SnapshotLoadConcurrency); err != nil {
		return Config{}, err
	}
	if err := loadIntEnv("GRAPHDB_COMMIT_SEGMENT_LOAD_CONCURRENCY", &cfg.CommitSegmentLoadConcurrency); err != nil {
		return Config{}, err
	}
	cfg.IngestWALDir = strings.TrimSpace(os.Getenv("GRAPHDB_INGEST_WAL_DIR"))
	cfg.ReaderIndexCacheDir = strings.TrimSpace(os.Getenv("GRAPHDB_READER_INDEX_CACHE_DIR"))
	if err := loadMaintenanceGCConfig(&cfg.MaintenanceGC); err != nil {
		return Config{}, err
	}
	if cfg.StoreKind == "" {
		cfg.StoreKind = "local"
	}
	prefix, err := normalizeObjectPrefix(cfg.Prefix)
	if err != nil {
		return Config{}, err
	}
	cfg.Prefix = prefix

	if cfg.IngestWALDir == "" && cfg.DataDir != "" {
		cfg.IngestWALDir = filepath.Join(cfg.DataDir, "wal", "ingest")
	}
	switch cfg.Mode {
	case "all":
	default:
		return Config{}, fmt.Errorf("unsupported GRAPHDB_MODE %q", cfg.Mode)
	}
	diskSyncMode, err := storage.ParseDiskSyncMode(cfg.DiskSyncMode)
	if err != nil {
		return Config{}, fmt.Errorf("GRAPHDB_DISK_SYNC_MODE: %w", err)
	}
	if err := cfg.validateObjectStore(); err != nil {
		return Config{}, err
	}
	if err := cfg.ValidateCoordination(); err != nil {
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
	cfg.Raft, err = loadRaftConfig(cfg.DataDir)
	if err != nil {
		return Config{}, err
	}
	if diskSyncMode == storage.DiskSyncAsync && (cfg.Raft.Enabled || (cfg.IngestMode == "wal" && cfg.IngestWALDurability == storage.IngestWALDurabilitySync)) {
		return Config{}, fmt.Errorf("GRAPHDB_DISK_SYNC_MODE=async requires standalone direct ingest or WAL with GRAPHDB_INGEST_WAL_DURABILITY=os")
	}
	if cfg.Raft.Enabled {
		if cfg.Raft.Addr == cfg.Addr || cfg.Raft.Addr == cfg.AdminAddr {
			return Config{}, fmt.Errorf("Raft listener must differ from API listeners")
		}
		if cfg.InstanceID == "" {
			cfg.InstanceID = "raft-" + cfg.Raft.ClusterID
		}
	}
	return cfg, nil
}

func (cfg Config) validateIngest() error {
	switch cfg.IngestMode {
	case "direct":
		return nil
	case "wal":
		return cfg.IngestServiceConfig().Validate()
	default:
		return fmt.Errorf("unsupported GRAPHDB_INGEST_MODE %q", cfg.IngestMode)
	}
}

func (cfg Config) DiskSpacePolicy() storage.DiskSpacePolicy {
	return storage.DiskSpacePolicy{
		MinFreeBytes: cfg.DiskMinFreeBytes, MinFreePercent: cfg.DiskMinFreePercent,
		MinFreeInodes: cfg.DiskMinFreeInodes, MinFreeInodesPercent: cfg.DiskMinFreeInodesPercent,
	}
}

func (cfg Config) IngestServiceConfig() storage.IngestServiceConfig {
	return storage.IngestServiceConfig{
		OwnerID: cfg.InstanceID,
		WAL: storage.IngestWALConfig{
			DiskSpace:           cfg.DiskSpacePolicy(),
			Dir:                 cfg.IngestWALDir,
			Durability:          cfg.IngestWALDurability,
			BufferBytes:         int(cfg.IngestWALBufferBytes),
			FsyncInterval:       cfg.IngestWALFsyncInterval,
			CoalesceWindow:      cfg.IngestWALCoalesceWindow,
			ControlReserveBytes: cfg.IngestWALControlReserveBytes,
			MaxBytes:            cfg.IngestWALMaxBytes,
			SegmentBytes:        cfg.IngestWALSegmentBytes,
			AppendQueue:         cfg.IngestWALAppendQueue,
		},
		QueueMemoryBytes: cfg.IngestQueueMemoryBytes,
		FlushInterval:    cfg.IngestFlushInterval,
		FlushMaxRequests: cfg.IngestFlushMaxRequests,
		FlushMaxBytes:    cfg.IngestFlushMaxBytes,
		FlushWorkers:     cfg.IngestFlushWorkers,
		FlushTimeout:     cfg.IngestFlushTimeout,
		RetryInterval:    cfg.IngestRetryInterval,
	}
}

func (cfg Config) ValidateCoordination() error {
	if cfg.coordinationMode() != storage.CoordinationLocal {
		return fmt.Errorf("GRAPHDB_COORDINATION=%s is unsupported; local disk edition requires local", cfg.Coordination)
	}
	for _, key := range []string{"GRAPHDB_WRITE_CAS_MAX_RETRIES", "GRAPHDB_COORDINATOR_IDEMPOTENCY_RETENTION", "GRAPHDB_COORDINATOR_PENDING_RESERVATION_TTL", "GRAPHDB_COORDINATOR_OUTBOX_RETENTION", "GRAPHDB_COORDINATOR_CLEANUP_INTERVAL", "GRAPHDB_COORDINATOR_CLEANUP_BATCH_SIZE"} {
		if os.Getenv(key) != "" {
			return fmt.Errorf("%s is unsupported in the local disk edition", key)
		}
	}
	if cfg.PostgresDSN != "" || cfg.CoordinatorNamespace != "" || cfg.PostgresSchema != "" {
		return fmt.Errorf("PostgreSQL coordinator configuration is unsupported")
	}
	return nil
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
		RetryAfter:             cfg.WriteBackpressureRetryAfter,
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
	if err := loadIntEnv(prefix+"CANDIDATE_MAX_DELETES", &gc.CandidateMaxDeletes); err != nil {
		return err
	}
	if gc.CandidateMaxDeletes == 0 {
		return fmt.Errorf("%sCANDIDATE_MAX_DELETES must be > 0", prefix)
	}
	for _, setting := range []struct {
		key    string
		value  *time.Duration
		zeroOK bool
	}{
		{prefix + "RUN_BUDGET", &gc.RunBudget, false},
		{prefix + "MAX_DURATION", &gc.MaxDuration, true},
		{prefix + "CANDIDATE_MAX_DURATION", &gc.CandidateMaxDuration, false},
		{prefix + "CONTINUATION_INTERVAL", &gc.ContinuationInterval, false},
		{prefix + "INODE_PRESSURE_INTERVAL", &gc.InodePressureInterval, true},
		{"GRAPHDB_MAINTENANCE_TENANT_TIMEOUT", &gc.TenantTimeout, false},
	} {
		if err := loadDurationEnv(setting.key, setting.value); err != nil {
			return err
		}
		if !setting.zeroOK && *setting.value == 0 {
			return fmt.Errorf("%s must be > 0", setting.key)
		}
	}
	if err := loadInt64Env(prefix+"INODE_PRESSURE_MULTIPLIER", &gc.InodePressureMultiplier); err != nil {
		return err
	}
	if gc.InodePressureMultiplier == 0 {
		return fmt.Errorf("%sINODE_PRESSURE_MULTIPLIER must be > 0", prefix)
	}
	if err := loadInt64Env(prefix+"INODE_PRESSURE_MARGIN_PERCENT", &gc.InodePressureMarginPercent); err != nil {
		return err
	}
	if gc.InodePressureMarginPercent == 0 || gc.InodePressureMarginPercent > 100 {
		return fmt.Errorf("%sINODE_PRESSURE_MARGIN_PERCENT must be between 1 and 100", prefix)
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
	if cfg.StoreKind != "" && cfg.StoreKind != "local" {
		return fmt.Errorf("GRAPHDB_STORAGE=%s is unsupported; local disk edition requires local", cfg.StoreKind)
	}
	if strings.TrimSpace(cfg.DataDir) == "" {
		return fmt.Errorf("GRAPHDB_DATA_DIR is required")
	}
	for _, key := range []string{"S3_ENDPOINT", "S3_BUCKET", "S3_PROVIDER", "S3_PATH_STYLE", "S3_REGION", "S3_VERSIONING", "S3_ACCESS_KEY_ID", "S3_SECRET_ACCESS_KEY", "GRAPHDB_WRITER_TOPOLOGY"} {
		if os.Getenv(key) != "" {
			return fmt.Errorf("%s is unsupported in the local disk edition", key)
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

func loadQueryLimitsEnv(limits *query.LimitsConfig) error {
	for _, e := range []struct {
		key    string
		target *int
	}{
		{"GRAPHDB_QUERY_DEFAULT_LIMIT", &limits.DefaultLimit},
		{"GRAPHDB_QUERY_MAX_LIMIT", &limits.MaxLimit},
		{"GRAPHDB_QUERY_MAX_DEPTH", &limits.MaxDepth},
		{"GRAPHDB_QUERY_DEFAULT_IMPACT_DEPTH", &limits.DefaultImpactDepth},
		{"GRAPHDB_QUERY_MAX_PATTERN_STEPS", &limits.MaxPatternSteps},
		{"GRAPHDB_QUERY_DEFAULT_COST_LIMIT", &limits.DefaultCostLimit},
		{"GRAPHDB_QUERY_MAX_COST_LIMIT", &limits.MaxCostLimit},
		{"GRAPHDB_QUERY_MAX_TRAVERSE_FRONTIER", &limits.MaxTraverseFrontier},
		{"GRAPHDB_QUERY_MAX_AGGREGATE_BUCKETS", &limits.MaxAggregateBuckets},
		{"GRAPHDB_QUERY_MAX_DISTINCT_NEIGHBOR_PARENTS", &limits.MaxDistinctNeighborParents},
		{"GRAPHDB_QUERY_MAX_DISTINCT_NEIGHBOR_OFFSET", &limits.MaxDistinctNeighborOffset},
		{"GRAPHDB_QUERY_MAX_IN_FILTER_VALUES", &limits.MaxInFilterValues},
	} {
		if err := loadIntEnv(e.key, e.target); err != nil {
			return err
		}
	}
	if raw := strings.TrimSpace(os.Getenv("GRAPHDB_QUERY_RANGE_SCAN_SELECTIVITY")); raw != "" {
		v, err := strconv.ParseFloat(raw, 64)
		if err != nil || math.IsNaN(v) || math.IsInf(v, 0) || v <= 0 || v > 1 {
			return fmt.Errorf("GRAPHDB_QUERY_RANGE_SCAN_SELECTIVITY must be in (0, 1]")
		}
		limits.RangeScanSelectivity = v
	}
	if raw := strings.ToLower(strings.TrimSpace(os.Getenv("GRAPHDB_QUERY_SORT_COST_MODEL"))); raw != "" {
		limits.SortCostModel = raw
	}
	if os.Getenv("GRAPHDB_QUERY_CLAMP_OVERSIZED") != "" {
		clamp := true
		if err := loadBoolEnv("GRAPHDB_QUERY_CLAMP_OVERSIZED", &clamp); err != nil {
			return err
		}
		limits.ClampOversizedRequests = &clamp
	}
	return limits.Validate()
}

func getenv(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}
