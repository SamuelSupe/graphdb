package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/SamuelSupe/graphdb/v2/internal/bootstrap"
	"github.com/SamuelSupe/graphdb/v2/internal/buildinfo"
	"github.com/SamuelSupe/graphdb/v2/internal/config"
	"github.com/SamuelSupe/graphdb/v2/internal/ha"
	"github.com/SamuelSupe/graphdb/v2/internal/httpapi"
	"github.com/SamuelSupe/graphdb/v2/internal/observability"
	"github.com/SamuelSupe/graphdb/v2/internal/sharding"
	"github.com/SamuelSupe/graphdb/v2/internal/storage"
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
	if command.kind == commandCoordinator {
		return fmt.Errorf("coordinator commands are unsupported in the local disk edition")
	}
	if command.kind == commandRouter {
		cfg, err := config.LoadRouter()
		if err != nil {
			return err
		}
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		router := sharding.NewRouterWithGraphLimits(cfg.Catalog, cfg.Token, cfg.GraphLimits)
		router.AuthToken = cfg.AuthToken
		router.AdminToken = cfg.AdminToken
		router.RequireTenantScope = cfg.RequireTenantScope
		router.PlacementCacheSize = cfg.PlacementCacheSize
		router.PlacementTTL = cfg.PlacementTTL
		router.ProxyCacheSize = cfg.ProxyCacheSize
		router.RequestTimeout = cfg.RequestTimeout
		defer router.Client.HTTP.CloseIdleConnections()
		return runHTTPServer(ctx, newHTTPServerWithHandler(cfg.Addr, router), httpShutdownTimeout)
	}
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	if command.kind == commandRecovery {
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		return runRuntimeRecovery(ctx, args, cfg)
	}
	if cfg.Raft.Enabled && command.kind != commandServe {
		return fmt.Errorf("offline commands are disabled in HA mode; use the cluster HTTP API")
	}
	if command.kind == commandStorageCleanup {
		return cleanupStorage(args[1:], cfg)
	}
	if command.kind == commandReceiptCheck {
		return runReceiptCheck(cfg, args[1:])
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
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
	// Offline commands hold the data-directory lock but do not start the
	// ingest service. Receipt GC must inspect its WAL even in direct mode.
	store.ConfigureOfflineReceiptGC(cfg.IngestWALDir, cfg.IngestMode == "wal")
	return command.handler(ctx, args[1:], store)
}

func serveContext(ctx context.Context, cfg config.Config, runtime *bootstrap.StorageRuntime) (returnErr error) {
	store := runtime.Store
	// Keep background services (cache, Raft cluster, maintenance, index health)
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
	var ingestService *storage.IngestService
	if cfg.IngestMode == "wal" && !cfg.Raft.Enabled {
		ingestConfig := cfg.IngestServiceConfig()
		ingestConfig.Observer = obs.Metrics
		ingestConfig.Logger = obs.Logger

		ingestService, err = storage.OpenIngestService(store, ingestConfig)
		if err != nil {
			return fmt.Errorf("open ingest WAL service: %w", err)
		}
	}
	runtime.Ingest = ingestService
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
	var apiIngestService httpapi.IngestService
	if ingestService != nil {
		apiIngestService = ingestService
	}
	api := &httpapi.Server{
		Store:                    store,
		Cache:                    cache,
		Mode:                     cfg.Mode,
		AuthToken:                cfg.AuthToken,
		AdminToken:               cfg.AdminToken,
		AllowAuthTokenForAdmin:   cfg.AllowAuthTokenForAdmin,
		CORSAllowedOrigins:       cfg.CORSAllowedOrigins,
		RequireTenantScope:       cfg.RequireTenantScope,
		MaxWriteBodyBytes:        cfg.HTTPMaxWriteBodyBytes,
		MaxQueryBodyBytes:        cfg.HTTPMaxQueryBodyBytes,
		StreamMaxLifetime:        cfg.HTTPStreamMaxLifetime,
		AcceptedIngestLogEvery:   uint64(max(0, cfg.AcceptedIngestLogEvery)),
		Admission:                admission,
		ReadAdmission:            readAdmission,
		WriteAdmission:           writeAdmission,
		WriteExecutionTimeout:    cfg.WriteExecutionTimeout,
		ReaderCatchupTimeout:     cfg.ReaderCatchupTimeout,
		ReadinessTimeout:         cfg.ReadinessTimeout,
		IngestService:            apiIngestService,
		Observability:            obs,
		UsageCacheTTL:            cfg.TenantUsageCacheTTL,
		DisableUsageCache:        cfg.TenantUsageCacheTTL <= 0,
		MaintenanceGC:            cfg.MaintenanceGC,
		GCWorkers:                cfg.GCWorkers,
		IngestReceiptGCEnabled:   &cfg.IngestReceiptGCEnabled,
		IngestReceiptMaxAge:      cfg.IngestReceiptMaxAge,
		EmptyDirectoryGCInterval: cfg.EmptyDirectoryGCInterval,
		EmptyDirectoryGCWorkers:  cfg.EmptyDirectoryGCWorkers,
	}
	var cluster *ha.Cluster
	var clusterCloseOnce sync.Once
	var clusterCloseErr error
	closeCluster := func() error {
		if cluster == nil {
			return nil
		}
		clusterCloseOnce.Do(func() {
			clusterCloseErr = cluster.Close()
		})
		return clusterCloseErr
	}
	if cfg.Raft.Enabled {
		cluster = ha.New(cfg, store, runtime.Files)
		api.Cluster = cluster
		cluster.App.Handler = api.InternalHandler()
		if err := cluster.Start(bgCtx, cfg.Raft); err != nil {
			return err
		}
		defer func() { _ = closeCluster() }()
	} else {
		api.StartMaintenanceLoop(bgCtx, cfg.MaintenanceInterval)
	}
	var publicServers []*http.Server
	if cfg.AdminAddr != "" {
		publicServers = []*http.Server{
			newDataHTTPServer(cfg, api),
			newAdminHTTPServer(cfg, api),
		}
	} else {
		publicServers = []*http.Server{newHTTPServer(cfg, api)}
	}
	var privateServers []*http.Server
	if cluster != nil {
		private := newHTTPServerWithHandler(cfg.Raft.Addr, cluster.PrivateHandler())
		private.ReadTimeout = 10 * time.Minute
		privateServers = append(privateServers, private)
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
		"coordination":            store.CoordinationBackend(),
		"ingest_mode":             cfg.IngestMode,
		"otlp_enabled":            cfg.OTLPEndpoint != "",
		"write_cache_max_tenants": cfg.WriteCacheMaxTenants,
		"write_cache_max_bytes":   cfg.WriteCacheMaxBytes,
	})
	shutdownTimeout := cfg.HTTPShutdownTimeout
	if shutdownTimeout <= 0 {
		shutdownTimeout = httpShutdownTimeout
	}
	serverErr := runStagedHTTPServers(ctx, publicServers, privateServers, shutdownTimeout, func() error {
		stopBg()
		return closeCluster()
	})
	stopBg()
	_ = closeCluster()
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
	return runStagedHTTPServers(ctx, servers, nil, shutdownTimeout, nil)
}

func runStagedHTTPServers(ctx context.Context, publicServers, privateServers []*http.Server, shutdownTimeout time.Duration, beforePrivateShutdown func() error) error {
	total := len(publicServers) + len(privateServers)
	if total == 0 {
		return nil
	}
	errCh := make(chan error, total)
	for _, server := range publicServers {
		go func(server *http.Server) {
			errCh <- server.ListenAndServe()
		}(server)
	}
	for _, server := range privateServers {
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

	firstErr = errors.Join(firstErr, shutdownHTTPServerGroup(publicServers, shutdownTimeout))
	if beforePrivateShutdown != nil {
		firstErr = errors.Join(firstErr, beforePrivateShutdown())
	}
	firstErr = errors.Join(firstErr, shutdownHTTPServerGroup(privateServers, shutdownTimeout))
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
				// Shutdown leaves active request contexts alive on timeout. Close
				// their connections so canceled reads release their file views.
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
Environment:
  GRAPHDB_ADDR=:8080
  GRAPHDB_ADMIN_ADDR=127.0.0.1:8081 (optional separate admin listener)
  GRAPHDB_AUTH_TOKEN= (optional bearer token for data/API endpoints)
  GRAPHDB_ADMIN_TOKEN= (optional bearer token for admin/lifecycle endpoints)
  GRAPHDB_REQUIRE_TENANT_SCOPE=false (fail closed when X-Tenant-ID is missing)
  GRAPHDB_PPROF_ENABLED=false (requires GRAPHDB_ADMIN_ADDR)
  GRAPHDB_MODE=all
  GRAPHDB_COORDINATION=local
  GRAPHDB_READINESS_TIMEOUT=2s
  GRAPHDB_STORAGE=local
  GRAPHDB_DATA_DIR=.graphdb
  GRAPHDB_PREFIX=graphdb
  GRAPHDB_RAFT_NODE_ID= (set to enable HA; initial IDs 1,2,3)
  GRAPHDB_RAFT_CLUSTER_ID= (required in HA)
  GRAPHDB_RAFT_ADDR=:8082 (required separate private listener in HA)
  GRAPHDB_RAFT_PEERS= (JSON map of IDs to private HTTP origins)
  GRAPHDB_RAFT_TOKEN= (shared token, at least 32 bytes)
  GRAPHDB_RAFT_BOOTSTRAP=true (false for a replacement learner)
  GRAPHDB_RAFT_DIR=${GRAPHDB_DATA_DIR}/.graphdb-raft
  GRAPHDB_RAFT_SNAPSHOT_ENTRIES=1000
  GRAPHDB_RAFT_MAX_SNAPSHOT_BYTES=512MiB
  GRAPHDB_RAFT_STREAM_SNAPSHOTS=true (negotiated format2; false forces inline compatibility)
  GRAPHDB_RAFT_PROTOCOL_VERSION=1 (2 enables prepared compact/index maintenance)
  GRAPHDB_DISK_SYNC_MODE=barrier|fsync|full|async (defaults to barrier for standalone and full for Raft)
  GRAPHDB_DISK_MIN_FREE_BYTES=256MiB
  GRAPHDB_DISK_MIN_FREE_PERCENT=5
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
  GRAPHDB_INGEST_MODE=direct|wal
  GRAPHDB_INGEST_RECEIPT_GC_ENABLED=true
  GRAPHDB_INGEST_RECEIPT_MAX_AGE=12h
  GRAPHDB_INGEST_WAL_DIR=${GRAPHDB_DATA_DIR}/wal/ingest
  GRAPHDB_INGEST_WAL_DURABILITY=sync|os
  GRAPHDB_INGEST_WAL_BUFFER_BYTES=4MiB
  GRAPHDB_INGEST_WAL_FSYNC_INTERVAL=5ms (upper bound for the adaptive coalescing window)
  GRAPHDB_INGEST_WAL_MAX_BYTES=10GiB
  GRAPHDB_INGEST_QUEUE_MEMORY_MAX_BYTES=256MiB
  GRAPHDB_INGEST_FLUSH_INTERVAL=10s
  GRAPHDB_INGEST_FLUSH_MAX_REQUESTS=256
  GRAPHDB_INGEST_FLUSH_MAX_BYTES=8MiB
  GRAPHDB_INGEST_FLUSH_WORKERS=1
  GRAPHDB_INGEST_SHUTDOWN_TIMEOUT=30s
  GRAPHDB_SLOW_QUERY_THRESHOLD=500ms
  GRAPHDB_INDEX_HEALTH_INTERVAL=30s
  GRAPHDB_MAINTENANCE_INTERVAL=30s
  GRAPHDB_MAINTENANCE_MAX_BYTES=1GiB
  GRAPHDB_MAINTENANCE_MAX_CONCURRENT=8
  GRAPHDB_MAINTENANCE_BUILD_MAX_CONCURRENT=4
  GRAPHDB_GC_WORKERS=6
  GRAPHDB_MAINTENANCE_GC_MAX_DELETES=4096
  GRAPHDB_MAINTENANCE_GC_RUN_BUDGET=2s
  GRAPHDB_MAINTENANCE_GC_CONTINUATION_INTERVAL=1s
  GRAPHDB_MAINTENANCE_GC_INODE_PRESSURE_INTERVAL=30s
  GRAPHDB_MAINTENANCE_GC_INODE_PRESSURE_MULTIPLIER=2
  GRAPHDB_TENANT_USAGE_CACHE_TTL=60s
  GRAPHDB_READER_CACHE_IDLE_TTL=15m
  GRAPHDB_READER_CACHE_MAX_TENANTS=64
  GRAPHDB_READER_CACHE_MAX_BYTES=512MiB
  GRAPHDB_READER_CACHE_LOAD_TIMEOUT=1m
  GRAPHDB_READER_CACHE_LOAD_MAX_CONCURRENT=4
  GRAPHDB_READER_CACHE_LOAD_QUEUE_TIMEOUT=2s
  GRAPHDB_READER_CATCHUP_TIMEOUT=2s
  GRAPHDB_READER_INDEX_CACHE_ENTRIES=4096
  GRAPHDB_READER_INDEX_CACHE_MAX_BYTES=384MiB
  GRAPHDB_READER_INDEX_CACHE_DIR= (optional; disabled by default)
  GRAPHDB_READER_ENTITY_PAGE_CACHE_ENTRIES=8192
  GRAPHDB_READER_ENTITY_PAGE_CACHE_MAX_BYTES=1GiB
  GRAPHDB_INDEX_RANGE_PAGES=false (enable only after all readers upgrade)
  GRAPHDB_INDEX_FLAT_LAYOUT=true (set false during mixed-version upgrades)
  GRAPHDB_INDEX_INCREMENTAL_PACKING=false (pack new incremental secondary-index shards only)
  GRAPHDB_ENTITY_PAGE_PACK_MAX_BYTES=32MiB (legacy layout only)
  GRAPHDB_FAULT_OBJECT_READ_DELAY=0
  GRAPHDB_OTLP_ENDPOINT=http://otel-collector:4318/v1/traces
  GRAPHDB_OTLP_INSECURE=false
  GRAPHDB_SERVICE_NAME=graphdb`)
}
