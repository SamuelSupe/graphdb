package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"runtime/debug"
	"sync"
	"syscall"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/bootstrap"
	"github.com/SamuelSupe/graphdb/v3/internal/buildinfo"
	"github.com/SamuelSupe/graphdb/v3/internal/config"
	"github.com/SamuelSupe/graphdb/v3/internal/httpapi"
	"github.com/SamuelSupe/graphdb/v3/internal/observability"
	"github.com/SamuelSupe/graphdb/v3/internal/storage"
)

const (
	httpShutdownTimeout           = 10 * time.Second
	backgroundTaskShutdownTimeout = 30 * time.Second
)

func run(args []string) (err error) {
	if len(args) == 0 {
		printHelp()
		return nil
	}
	command, ok := findCommand(args[0])
	if !ok {
		return fmt.Errorf("unknown command %q", args[0])
	}
	if command.kind == commandVersion {
		printVersion()
		return nil
	}
	if command.kind == commandHelp {
		printHelp()
		return nil
	}
	if command.kind == commandCoord {
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		return runCoordCommand(ctx, args[1:])
	}
	if command.kind == commandCoordinator {
		return fmt.Errorf("coordinator commands are unsupported in the 3.0 object-storage edition")
	}
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if limit := cfg.MemoryBudgetBytes; limit > 0 && limit < debug.SetMemoryLimit(-1) {
		previous := debug.SetMemoryLimit(limit)
		defer debug.SetMemoryLimit(previous)
	}
	if command.kind == commandUpgrade282 {
		return runUpgrade282(ctx, cfg, args[1:])
	}
	var runtime *bootstrap.StorageRuntime
	if command.kind == commandServe {
		runtime, err = bootstrap.NewStorageRuntime(ctx, cfg)
	} else {
		runtime, err = bootstrap.NewOfflineStorageRuntime(ctx, cfg, command.mutation)
	}
	if err != nil {
		return err
	}
	if command.kind == commandServe {
		return serveContext(ctx, cfg, runtime)
	}
	defer func() { err = errors.Join(err, runtime.Close()) }()
	store := runtime.Store
	if command.handler == nil {
		return fmt.Errorf("command %q is not executable", command.name)
	}
	return command.handler(ctx, args[1:], store)
}

func serveContext(ctx context.Context, cfg config.Config, runtime *bootstrap.StorageRuntime) (returnErr error) {
	store := runtime.Store
	// Keep background services (cache, lease renewal, maintenance, index health)
	// alive until public HTTP listeners finish draining in-flight requests.
	bgCtx, stopBg := context.WithCancel(context.Background())
	defer stopBg()
	shutdownDone := false
	defer func() {
		if !shutdownDone {
			stopBg()
			shutdownCtx, cancel := context.WithTimeout(context.Background(), max(backgroundTaskShutdownTimeout, cfg.IngestShutdownTimeout))
			defer cancel()
			returnErr = errors.Join(returnErr, runtime.Shutdown(shutdownCtx))
		}
	}()
	shutdownTrace, err := observability.SetupOTLP(ctx, observability.TraceConfig{
		Endpoint:      cfg.OTLPEndpoint,
		Insecure:      cfg.OTLPInsecure,
		ServiceName:   cfg.ServiceName,
		SampleRatio:   cfg.OTLPSampleRatio,
		ExportTimeout: cfg.OTLPExportTimeout,
	})
	if err != nil {
		return err
	}
	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = shutdownTrace(shutdownCtx)
	}()
	logOut := observability.NewBufferedLogWriter(os.Stdout, 50*time.Millisecond)
	defer func() { _ = logOut.Close() }()
	obs := observability.New(logOut, cfg.SlowQueryThreshold)
	obs.MaxTrackedTenants = cfg.IndexHealthMaxTenants
	obs.Metrics.MaxTenantLabels = cfg.MetricsMaxTenantLabels
	obs.Metrics.MaxSourceLabels = cfg.MetricsMaxSourceLabels
	store.TaskLogger = obs.Logger
	store.MetadataRecoveryLogger = obs.Logger
	cache := storage.NewReaderCache(store, cfg.PollInterval)
	cache.IdleTTL = cfg.ReaderCacheIdleTTL
	cache.ConfigureCapacity(cfg.ReaderCacheMaxTenants, cfg.ReaderCacheMaxBytes)
	cache.LoadTimeout = cfg.ReaderCacheLoadTimeout
	cache.ConfigureLoadAdmission(
		cfg.ReaderCacheLoadMaxConcurrent,
		cfg.ReaderCacheLoadQueueTimeout,
	)
	var apiIngestService httpapi.IngestService
	var stopOrphanWatcher func()
	isWriter := cfg.Mode == "" || cfg.Mode == "all" || cfg.Mode == "writer"
	if cfg.IngestMode == "wal" && isWriter {
		ingestConfig := cfg.IngestServiceConfig()
		if ingestConfig.OwnerID == "" {
			ingestConfig.OwnerID = store.InstanceID
		}
		ingestConfig.Observer = obs.Metrics
		ingestConfig.Logger = obs.Logger

		if ingestConfig.WALShards > 1 {
			shardedIngest, err := storage.OpenShardedIngestService(store, ingestConfig)
			if err != nil {
				return fmt.Errorf("open sharded ingest WAL service: %w", err)
			}
			runtime.IngestCloser = shardedIngest
			apiIngestService = shardedIngest
			stopOrphanWatcher = shardedIngest.StartOrphanWALWatcher(bgCtx, max(time.Second, cfg.MaintenanceInterval))
		} else {
			ingestService, err := storage.OpenIngestService(store, ingestConfig)
			if err != nil {
				return fmt.Errorf("open ingest WAL service: %w", err)
			}
			runtime.Ingest = ingestService
			apiIngestService = ingestService
			stopOrphanWatcher = ingestService.StartOrphanWALWatcher(bgCtx, max(time.Second, cfg.MaintenanceInterval))
		}
	}
	if stopOrphanWatcher != nil {
		defer stopOrphanWatcher()
	}
	if metered := storage.FindMeteredObjectStore(store.Objects); metered != nil {
		metered.Observer = obs.Metrics
	}
	store.SetObservers(obs.Metrics, obs.Metrics)

	if cfg.IndexHealthInterval > 0 {
		store.StartBackground(bgCtx, func(loopCtx context.Context) {
			obs.RunIndexHealthMonitor(loopCtx, cfg.IndexHealthInterval, func(checkCtx context.Context, tenantID string) (string, int, error) {
				health, err := store.IndexHealthWithOptions(checkCtx, tenantID, storage.IndexHealthOptions{})
				if err != nil {
					return "error", 1, err
				}
				return health.Status, len(health.Issues), nil
			})
		})
	}
	cache.Observer = obs.Metrics
	cache.Start(bgCtx)
	admission := httpapi.NewQueryAdmission(cfg.QueryMaxConcurrent, cfg.QueryMaxPerTenant, cfg.QueryQueueTimeout)
	readAdmission := httpapi.NewQueryAdmission(cfg.ReadMaxConcurrent, cfg.ReadMaxPerTenant, cfg.ReadQueueTimeout)
	writeAdmission := httpapi.NewWriteAdmission(cfg.WriteMaxConcurrent, cfg.WriteMaxPerTenant, cfg.WriteQueueTimeout)
	if apiIngestService != nil && cfg.IngestWALMaxPerTenant > 0 {
		writeAdmission.ConfigureWAL(cfg.IngestWALMaxPerTenant)
	}
	api := &httpapi.Server{
		Store:                     store,
		Cache:                     cache,
		Mode:                      cfg.Mode,
		StorageBackend:            cfg.StoreKind,
		AuthToken:                 cfg.AuthToken,
		AdminToken:                cfg.AdminToken,
		AllowAuthTokenForAdmin:    cfg.AllowAuthTokenForAdmin,
		CORSAllowedOrigins:        cfg.CORSAllowedOrigins,
		RequireTenantScope:        cfg.RequireTenantScope,
		MaxWriteBodyBytes:         cfg.HTTPMaxWriteBodyBytes,
		MaxQueryBodyBytes:         cfg.HTTPMaxQueryBodyBytes,
		StreamMaxLifetime:         cfg.HTTPStreamMaxLifetime,
		AcceptedIngestLogEvery:    uint64(max(0, cfg.AcceptedIngestLogEvery)),
		WriterForwardMaxBodyBytes: cfg.WriterForwardMaxBodyBytes,
		WriterForwardBlockedCIDRs: cfg.WriterForwardBlockedCIDRs,
		WriterForwardBlockedHosts: cfg.WriterForwardBlockedHosts,
		Admission:                 admission,
		ReadAdmission:             readAdmission,
		WriteAdmission:            writeAdmission,
		WriteExecutionTimeout:     cfg.WriteExecutionTimeout,
		ReaderCatchupTimeout:      cfg.ReaderCatchupTimeout,
		ReadinessTimeout:          cfg.ReadinessTimeout,
		IngestService:             apiIngestService,
		Observability:             obs,
		UsageCacheTTL:             cfg.TenantUsageCacheTTL,
		DisableUsageCache:         cfg.TenantUsageCacheTTL <= 0,
		MaintenanceGC:             cfg.MaintenanceGC,
		GCWorkers:                 cfg.GCWorkers,
		IngestReceiptGCEnabled:    &cfg.IngestReceiptGCEnabled,
		IngestReceiptMaxAge:       cfg.IngestReceiptMaxAge,
		AdvertiseURL:              cfg.AdvertiseURL,
		WriterForwarding:          cfg.WriterForwarding,
		WriterForwardAllowlist:    cfg.WriterForwardAllowlist,
		WriterForwardTimeout:      cfg.WriterForwardTimeout,
	}
	api.StartMaintenanceLoop(bgCtx, cfg.MaintenanceInterval)

	var publicServers []*http.Server
	if cfg.AdminAddr != "" {
		publicServers = []*http.Server{
			newDataHTTPServer(cfg, api),
			newAdminHTTPServer(cfg, api),
		}
	} else {
		publicServers = []*http.Server{newHTTPServer(cfg, api)}
	}
	if cfg.AuthToken == "" && cfg.AdminToken == "" {
		if !isLoopbackListenAddr(cfg.Addr) {
			obs.Logger.Info("unauthenticated_non_loopback_listener", map[string]any{
				"warning": true,
				"addr":    cfg.Addr,
				"message": "HTTP API is bound to a non-loopback address without GRAPHDB_AUTH_TOKEN or GRAPHDB_ADMIN_TOKEN; deploy behind an authenticating proxy or configure bearer tokens",
			})
		}
		if cfg.AdminAddr != "" && !isLoopbackListenAddr(cfg.AdminAddr) {
			obs.Logger.Info("unauthenticated_non_loopback_admin_listener", map[string]any{
				"warning": true,
				"addr":    cfg.AdminAddr,
				"message": "Admin HTTP API is bound to a non-loopback address without GRAPHDB_AUTH_TOKEN or GRAPHDB_ADMIN_TOKEN; restrict to loopback or configure bearer tokens",
			})
		}
	}
	obs.Logger.Info("server_start", map[string]any{
		"addr": cfg.Addr, "admin_addr": cfg.AdminAddr, "pprof_enabled": cfg.PprofEnabled,
		"mode": cfg.Mode, "storage": cfg.StoreKind, "prefix": cfg.Prefix,
		"s3_bucket":                     cfg.S3.Bucket,
		"s3_endpoint":                   cfg.S3.Endpoint,
		"writer_lease_ttl":              cfg.WriterLeaseTTL.String(),
		"gc_grace_period":               cfg.GCGracePeriod.String(),
		"coordination":                  store.CoordinationBackend(),
		"ingest_mode":                   cfg.IngestMode,
		"otlp_enabled":                  cfg.OTLPEndpoint != "",
		"write_cache_max_tenants":       cfg.WriteCacheMaxTenants,
		"memory_budget_bytes":           cfg.MemoryBudgetBytes,
		"maintenance_max_bytes":         cfg.MaintenanceMaxBytes,
		"ingest_queue_memory_max_bytes": cfg.IngestQueueMemoryBytes,
		"write_cache_max_bytes":         cfg.WriteCacheMaxBytes,
	})
	shutdownTimeout := cfg.HTTPShutdownTimeout
	if shutdownTimeout <= 0 {
		shutdownTimeout = httpShutdownTimeout
	}
	serverErr := runHTTPServers(ctx, publicServers, shutdownTimeout)
	stopBg()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), max(backgroundTaskShutdownTimeout, cfg.IngestShutdownTimeout))
	defer cancel()
	shutdownDone = true
	return errors.Join(serverErr, runtime.Shutdown(shutdownCtx))
}

func isLoopbackListenAddr(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return false
	}
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func newHTTPServer(cfg config.Config, api *httpapi.Server) *http.Server {
	return newConfiguredHTTPServer(cfg.Addr, api.Handler(), cfg)
}

func newDataHTTPServer(cfg config.Config, api *httpapi.Server) *http.Server {
	return newConfiguredHTTPServer(cfg.Addr, api.DataHandler(), cfg)
}

func newAdminHTTPServer(cfg config.Config, api *httpapi.Server) *http.Server {
	return newConfiguredHTTPServer(cfg.AdminAddr, api.AdminHandler(cfg.PprofEnabled), cfg)
}

func newConfiguredHTTPServer(addr string, handler http.Handler, cfg config.Config) *http.Server {
	srv := newHTTPServerWithHandler(addr, handler)
	if cfg.HTTPReadHeaderTimeout > 0 {
		srv.ReadHeaderTimeout = cfg.HTTPReadHeaderTimeout
	}
	if cfg.HTTPReadTimeout > 0 {
		srv.ReadTimeout = cfg.HTTPReadTimeout
	}
	if cfg.HTTPWriteTimeout > 0 {
		srv.WriteTimeout = cfg.HTTPWriteTimeout
	}
	if cfg.HTTPIdleTimeout > 0 {
		srv.IdleTimeout = cfg.HTTPIdleTimeout
	}
	return srv
}

func newHTTPServerWithHandler(addr string, handler http.Handler) *http.Server {
	return &http.Server{
		Addr:              addr,
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       60 * time.Second,
		WriteTimeout:      10 * time.Minute,
		IdleTimeout:       2 * time.Minute,
	}
}

func runHTTPServer(ctx context.Context, server *http.Server, shutdownTimeout time.Duration) error {
	return runHTTPServers(ctx, []*http.Server{server}, shutdownTimeout)
}

func runHTTPServers(ctx context.Context, servers []*http.Server, shutdownTimeout time.Duration) error {
	total := len(servers)
	if total == 0 {
		return nil
	}
	errCh := make(chan error, total)
	for _, server := range servers {
		go func(server *http.Server) {
			errCh <- server.ListenAndServe()
		}(server)
	}
	var firstErr error
	received := 0
	select {
	case err := <-errCh:
		received++
		if !errors.Is(err, http.ErrServerClosed) {
			firstErr = err
		}
	case <-ctx.Done():
	}

	firstErr = errors.Join(firstErr, shutdownHTTPServerGroup(servers, shutdownTimeout))
	for received < total {
		err := <-errCh
		received++
		if err != nil && !errors.Is(err, http.ErrServerClosed) && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func shutdownHTTPServerGroup(servers []*http.Server, shutdownTimeout time.Duration) error {
	if len(servers) == 0 {
		return nil
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	errs := make([]error, len(servers))
	var wg sync.WaitGroup
	for i, server := range servers {
		wg.Add(1)
		go func(idx int, srv *http.Server) {
			defer wg.Done()
			if err := srv.Shutdown(shutdownCtx); err != nil {
				errs[idx] = errors.Join(err, srv.Close())
			}
		}(i, server)
	}
	wg.Wait()
	return errors.Join(errs...)
}

func printVersion() {
	info := buildinfo.Current()
	fmt.Printf("GGraphDB %s commit=%s built=%s go=%s\n", info.Version, info.Commit, info.Date, info.GoVersion)
}

func printHelp() {
	fmt.Println("graphdb commands:")
	for _, command := range commandSpecs {
		for _, usage := range command.usage {
			fmt.Printf("  %s\n", usage)
		}
	}
	fmt.Println(`
Environment (GGraphDB 3.x Object-Storage Edition):
  GRAPHDB_ADDR=:8080
  GRAPHDB_ADMIN_ADDR=127.0.0.1:8081 (optional separate admin listener)
  GRAPHDB_AUTH_TOKEN= (optional bearer token for data/API endpoints)
  GRAPHDB_ADMIN_TOKEN= (optional bearer token for admin/lifecycle endpoints)
  GRAPHDB_REQUIRE_TENANT_SCOPE=false (fail closed when X-Tenant-ID is missing)
  GRAPHDB_PPROF_ENABLED=false (requires GRAPHDB_ADMIN_ADDR)
  GRAPHDB_MODE=all|writer|reader
  GRAPHDB_STORAGE=s3|memory (defaults to s3)
  GRAPHDB_PREFIX=graphdb
  GRAPHDB_S3_BUCKET= (or S3_BUCKET; required when GRAPHDB_STORAGE=s3)
  GRAPHDB_S3_ENDPOINT= (or S3_ENDPOINT; optional for AWS S3, set for MinIO/R2/RustFS/Ceph)
  GRAPHDB_S3_REGION=us-east-1 (or S3_REGION)
  GRAPHDB_S3_ACCESS_KEY_ID= (or S3_ACCESS_KEY_ID)
  GRAPHDB_S3_SECRET_ACCESS_KEY= (or S3_SECRET_ACCESS_KEY)
  GRAPHDB_S3_SESSION_TOKEN= (or S3_SESSION_TOKEN)
  GRAPHDB_S3_PATH_STYLE= (defaults to true when ENDPOINT is set, false otherwise)
  GRAPHDB_S3_RANGE_BLOCK_BYTES=256KiB
  GRAPHDB_S3_MAX_INLINE_OBJECT_BYTES=512KiB
  GRAPHDB_S3_DISABLE_INGEST_OPTIMIZATIONS=false (disable S3 ingest and WAL fast paths)
  GRAPHDB_S3_DISABLE_RECEIPT_DIRECTORY=false (use per-key probes for receipt lookup)
  GRAPHDB_S3_DISABLE_INDEX_OPTIMIZATIONS=false (disable S3 index and GC fast paths)
  GRAPHDB_WRITER_LEASE_TTL=30s (object-CAS single-writer lease TTL)
  GRAPHDB_GC_GRACE_PERIOD=5m (retention grace window protecting in-flight stateless readers)
  GRAPHDB_READINESS_TIMEOUT=2s
  GRAPHDB_QUERY_MAX_CONCURRENT=64
  GRAPHDB_QUERY_MAX_PER_TENANT=32
  GRAPHDB_QUERY_QUEUE_TIMEOUT=5s
  GRAPHDB_READ_MAX_CONCURRENT=128
  GRAPHDB_READ_MAX_PER_TENANT=64
  GRAPHDB_READ_QUEUE_TIMEOUT=500ms
  GRAPHDB_READ_OBJECT_MAX_CONCURRENT=128
  GRAPHDB_READ_OBJECT_SINGLEFLIGHT=true
  GRAPHDB_PARQUET_DECODE_MAX_CONCURRENT= (defaults to 4–8 based on GOMAXPROCS, 0 disables the limit)
  GRAPHDB_WRITE_MAX_CONCURRENT=32
  GRAPHDB_WRITE_MAX_PER_TENANT=1 (0 disables the per-tenant limit)
  GRAPHDB_WRITE_QUEUE_TIMEOUT=2s
  GRAPHDB_WRITE_OBJECT_LATENCY_THRESHOLD=2s
  GRAPHDB_WRITE_CAS_CONFLICT_WINDOW=30s
  GRAPHDB_WRITE_CAS_CONFLICT_THRESHOLD=5
  GRAPHDB_WRITE_MAX_COMMIT_TAIL=1500
  GRAPHDB_WRITE_MAX_ENTITIES_PER_TENANT=0
  GRAPHDB_WRITE_MAX_EDGES_PER_TENANT=0
  GRAPHDB_INGEST_MODE=direct|wal (group-commit object-storage WAL requires zero persistent local disk)
  GRAPHDB_INGEST_COLLECTOR_STATUS_MATERIALIZED=true (persist collector progress)
  GRAPHDB_INGEST_RECEIPT_GC_ENABLED=true
  GRAPHDB_INGEST_RECEIPT_MAX_AGE=12h
  GRAPHDB_INGEST_WAL_MAX_PER_TENANT=2 (1..4 adaptive acceptance, 0 shares the write limit, implicit 0 with explicit GRAPHDB_WRITE_MAX_PER_TENANT)
  GRAPHDB_INGEST_WAL_DURABILITY=sync|object
  GRAPHDB_INGEST_WAL_BUFFER_BYTES=4MiB
  GRAPHDB_INGEST_WAL_FSYNC_INTERVAL=15ms (adaptive group-commit coalescing window on object storage)
  GRAPHDB_INGEST_WAL_MAX_BYTES=10GiB
  GRAPHDB_INGEST_WAL_SEGMENT_BYTES=64MiB
  GRAPHDB_INGEST_QUEUE_MEMORY_MAX_BYTES=256MiB
  GRAPHDB_INGEST_FLUSH_INTERVAL=10s
  GRAPHDB_INGEST_FLUSH_MAX_REQUESTS=256
  GRAPHDB_INGEST_FLUSH_MAX_BYTES=8MiB
  GRAPHDB_INGEST_FLUSH_WORKERS=1
  GRAPHDB_INGEST_SHUTDOWN_TIMEOUT=30s
  GRAPHDB_SLOW_QUERY_THRESHOLD=500ms
  GRAPHDB_INDEX_HEALTH_INTERVAL=30s
  GRAPHDB_MAINTENANCE_INTERVAL=30s
  GRAPHDB_MEMORY_BUDGET_BYTES=0 (optional process soft limit, minimum 64MiB when enabled)
  GRAPHDB_MAINTENANCE_MAX_BYTES=1GiB
  GRAPHDB_MAINTENANCE_MAX_CONCURRENT=8
  GRAPHDB_MAINTENANCE_BUILD_MAX_CONCURRENT=4
  GRAPHDB_GC_WORKERS=6
  GRAPHDB_MAINTENANCE_GC_MAX_DELETES=4096
  GRAPHDB_MAINTENANCE_GC_RUN_BUDGET=2s
  GRAPHDB_MAINTENANCE_GC_CONTINUATION_INTERVAL=1s
  GRAPHDB_TENANT_USAGE_CACHE_TTL=60s
  GRAPHDB_READER_CACHE_IDLE_TTL=15m
  GRAPHDB_READER_CACHE_MAX_TENANTS=64
  GRAPHDB_READER_CACHE_MAX_BYTES=512MiB
  GRAPHDB_READER_CACHE_LOAD_TIMEOUT=1m
  GRAPHDB_READER_CACHE_LOAD_MAX_CONCURRENT=4
  GRAPHDB_READER_CACHE_LOAD_QUEUE_TIMEOUT=2s
  GRAPHDB_READER_CATCHUP_TIMEOUT=20s
  GRAPHDB_READER_INDEX_CACHE_ENTRIES=4096
  GRAPHDB_READER_INDEX_CACHE_MAX_BYTES=384MiB
  GRAPHDB_READER_INDEX_CACHE_DIR= (optional ephemeral SSD/tmpfs cache; disabled by default)
  GRAPHDB_READER_ENTITY_PAGE_CACHE_ENTRIES=8192
  GRAPHDB_READER_ENTITY_PAGE_CACHE_MAX_BYTES=1GiB
  GRAPHDB_INDEX_RANGE_PAGES=false
  GRAPHDB_INDEX_FLAT_LAYOUT=true
  GRAPHDB_INDEX_INCREMENTAL_PACKING=false
  GRAPHDB_ENTITY_PAGE_PACK_MAX_BYTES=32MiB
  GRAPHDB_FAULT_OBJECT_READ_DELAY=0
  GRAPHDB_OTLP_ENDPOINT=http://otel-collector:4318/v1/traces
  GRAPHDB_OTLP_INSECURE=false
  GRAPHDB_SERVICE_NAME=graphdb`)
}
