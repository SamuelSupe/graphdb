package main

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/coord"
	coordengine "github.com/SamuelSupe/graphdb/v3/internal/coord/engine"
	coordraft "github.com/SamuelSupe/graphdb/v3/internal/coord/raft"
	coordrpc "github.com/SamuelSupe/graphdb/v3/internal/coord/rpc"
	"github.com/SamuelSupe/graphdb/v3/internal/storage"
)

func runCoordCommand(ctx context.Context, args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("usage: graphdb coord <serve|rebuild-from-s3|inspect|member> [flags]")
	}
	switch args[0] {
	case "serve":
		return runCoordServe(ctx, args[1:])
	case "rebuild-from-s3":
		return runCoordRebuildFromS3(ctx, args[1:])
	case "inspect":
		return runCoordInspect(ctx, args[1:])
	case "member":
		return runCoordMember(ctx, args[1:])
	default:
		return fmt.Errorf("unknown coord subcommand %q (expected serve, rebuild-from-s3, inspect, or member)", args[0])
	}
}

type coordS3Flags struct {
	bucket, endpoint, region, accessKey, secretKey, sessionToken *string
	pathStyle                                                    *bool
}

func bindCoordS3Flags(fs *flag.FlagSet) coordS3Flags {
	endpointDefault := firstEnv("GRAPHDB_S3_ENDPOINT", "S3_ENDPOINT")
	pathStyleDefault := strings.TrimSpace(endpointDefault) != ""
	if raw := firstEnv("GRAPHDB_S3_PATH_STYLE", "S3_PATH_STYLE"); raw != "" {
		if b, err := strconv.ParseBool(raw); err == nil {
			pathStyleDefault = b
		}
	}
	return coordS3Flags{
		bucket:       fs.String("s3-bucket", firstEnv("GRAPHDB_S3_BUCKET", "S3_BUCKET"), "S3 bucket"),
		endpoint:     fs.String("s3-endpoint", endpointDefault, "S3 endpoint"),
		region:       fs.String("s3-region", envOrDefault("GRAPHDB_S3_REGION", envOrDefault("S3_REGION", "us-east-1")), "S3 region"),
		accessKey:    fs.String("s3-access-key", firstEnv("GRAPHDB_S3_ACCESS_KEY_ID", "S3_ACCESS_KEY_ID"), "S3 access key"),
		secretKey:    fs.String("s3-secret-key", firstEnv("GRAPHDB_S3_SECRET_ACCESS_KEY", "S3_SECRET_ACCESS_KEY"), "S3 secret key"),
		sessionToken: fs.String("s3-session-token", firstEnv("GRAPHDB_S3_SESSION_TOKEN", "S3_SESSION_TOKEN"), "S3 session token"),
		pathStyle:    fs.Bool("s3-path-style", pathStyleDefault, "use S3 path-style addressing"),
	}
}

func (f coordS3Flags) openStore(ctx context.Context) (*storage.S3Store, error) {
	return storage.NewS3Store(ctx, storage.S3Config{
		Bucket: strings.TrimSpace(*f.bucket), Endpoint: strings.TrimSpace(*f.endpoint),
		Region: strings.TrimSpace(*f.region), AccessKeyID: strings.TrimSpace(*f.accessKey),
		SecretAccessKey: strings.TrimSpace(*f.secretKey), SessionToken: strings.TrimSpace(*f.sessionToken),
		PathStyle: *f.pathStyle, DisableConditionalWrites: true,
	})
}

func releaseOwnerGuard(g *storage.CoordOwnerGuard) {
	if g == nil {
		return
	}
	c, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	_ = g.Release(c)
	cancel()
}

// defaultRaftClusterID derives a cluster-unique ID from prefix + canonical sorted
// peers so all nodes in one Raft cluster share the same ClusterID across failover
// while two distinct Raft clusters aimed at the same S3 prefix collide and abort.
func defaultRaftClusterID(prefix string, peers []coordraft.Peer) string {
	parts := make([]string, len(peers))
	for i, p := range peers {
		parts[i] = strings.TrimSpace(p.ID) + "=" + strings.TrimRight(strings.TrimSpace(p.Endpoint), "/")
	}
	slices.Sort(parts)
	sum := sha256.Sum256([]byte(strings.TrimSpace(prefix) + "|" + strings.Join(parts, ",")))
	return "raft-" + hex.EncodeToString(sum[:8])
}

type guardedCoordBackupStore struct {
	base  coordengine.BlobBackupStore
	allow func() bool
}

func (g guardedCoordBackupStore) Put(ctx context.Context, key string, data []byte) error {
	if g.allow != nil && !g.allow() {
		return storage.ErrCoordOwnerConflict
	}
	return g.base.Put(ctx, key, data)
}
func (g guardedCoordBackupStore) Get(ctx context.Context, key string) ([]byte, error) {
	return g.base.Get(ctx, key)
}
func (g guardedCoordBackupStore) Delete(ctx context.Context, key string) error {
	if g.allow != nil && !g.allow() {
		return storage.ErrCoordOwnerConflict
	}
	if d, ok := g.base.(interface {
		Delete(context.Context, string) error
	}); ok {
		return d.Delete(ctx, key)
	}
	return nil
}
func (g guardedCoordBackupStore) List(ctx context.Context, prefix string) ([]coordengine.BlobBackupInfo, error) {
	return g.base.List(ctx, prefix)
}

// syncRaftOwnerGuard serializes asynchronous OnLeaderChange callbacks and always
// re-checks live isLeader() under mu so out-of-order goroutines never leave an
// orphaned CoordOwnerGuard heartbeating after step-down (Bug #25), while stopping
// local heartbeats without retiring the shared S3 cluster marker during failover.
func syncRaftOwnerGuard(mu *sync.Mutex, current **storage.CoordOwnerGuard, isLeader func() bool, claim func(context.Context) (*storage.CoordOwnerGuard, error)) error {
	mu.Lock()
	defer mu.Unlock()
	if !isLeader() {
		if *current != nil {
			(*current).Stop()
			*current = nil
		}
		return nil
	}
	if *current != nil {
		if !(*current).Conflicted() && !(*current).Superseded() {
			return nil
		}
		(*current).Stop()
		*current = nil
	}
	c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	g, err := claim(c)
	cancel()
	if err != nil {
		return err
	}
	if isLeader() {
		*current = g
	} else {
		g.Stop()
	}
	return nil
}

func runCoordServe(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("coord serve", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	listen := fs.String("listen", envOrDefault("GRAPHDB_COORD_LISTEN", ":9090"), "listen address")
	storageMode := fs.String("storage", envOrDefault("GRAPHDB_COORD_STORAGE", coordengine.StorageLocal), "local or memory")
	dataDir := fs.String("data-dir", envOrDefault("GRAPHDB_COORD_DATA_DIR", "./coord-data"), "local data directory")
	authToken := fs.String("auth-token", strings.TrimSpace(os.Getenv("GRAPHDB_COORD_AUTH_TOKEN")), "read-write bearer token")
	readAuthToken := fs.String("read-auth-token", strings.TrimSpace(os.Getenv("GRAPHDB_COORD_READ_AUTH_TOKEN")), "read-only bearer token")
	tlsCert := fs.String("tls-cert", strings.TrimSpace(os.Getenv("GRAPHDB_COORD_TLS_CERT_FILE")), "TLS server cert PEM")
	tlsKey := fs.String("tls-key", strings.TrimSpace(os.Getenv("GRAPHDB_COORD_TLS_KEY_FILE")), "TLS server key PEM")
	tlsClientCA := fs.String("tls-client-ca", strings.TrimSpace(os.Getenv("GRAPHDB_COORD_TLS_CLIENT_CA_FILE")), "client CA PEM for mTLS")
	tlsCA := fs.String("tls-ca", strings.TrimSpace(os.Getenv("GRAPHDB_COORD_TLS_CA_FILE")), "CA PEM for Raft peer TLS")
	peerTLSCert := fs.String("peer-tls-cert", strings.TrimSpace(os.Getenv("GRAPHDB_COORD_PEER_TLS_CERT_FILE")), "client cert PEM for Raft peer mTLS")
	peerTLSKey := fs.String("peer-tls-key", strings.TrimSpace(os.Getenv("GRAPHDB_COORD_PEER_TLS_KEY_FILE")), "client key PEM for Raft peer mTLS")
	peerTLSServerName := fs.String("peer-tls-server-name", strings.TrimSpace(os.Getenv("GRAPHDB_COORD_PEER_TLS_SERVER_NAME")), "TLS SNI for Raft peers")
	nodeID := fs.String("node-id", strings.TrimSpace(os.Getenv("GRAPHDB_COORD_NODE_ID")), "Raft node ID")
	peersRaw := fs.String("peers", strings.TrimSpace(os.Getenv("GRAPHDB_COORD_PEERS")), "Raft peers id1=url1,id2=url2,id3=url3")
	clusterIDFlag := fs.String("cluster-id", strings.TrimSpace(os.Getenv("GRAPHDB_COORD_CLUSTER_ID")), "shared Raft cluster ID")
	allowFollowerWatch := fs.Bool("allow-follower-watch", strings.EqualFold(strings.TrimSpace(os.Getenv("GRAPHDB_COORD_ALLOW_FOLLOWER_WATCH")), "true"), "allow Raft followers to serve opt-in Watch fanout streams")
	fsyncInterval := fs.Duration("fsync-interval", envDurationOrDefault("GRAPHDB_COORD_FSYNC_INTERVAL", 2*time.Millisecond), "WAL fsync interval")
	snapInterval := fs.Duration("snapshot-interval", envDurationOrDefault("GRAPHDB_COORD_SNAPSHOT_INTERVAL", 30*time.Second), "S3 snapshot interval")
	snapRetention := fs.Int("snapshot-retention", envIntOrDefault("GRAPHDB_COORD_SNAPSHOT_RETENTION", 10), "max S3 snapshots")
	heartbeatInterval := fs.Duration("heartbeat-interval", envDurationOrDefault("GRAPHDB_COORD_RAFT_HEARTBEAT_INTERVAL", 0), "Raft leader heartbeat interval (0 = default)")
	electionMin := fs.Duration("election-min", envDurationOrDefault("GRAPHDB_COORD_RAFT_ELECTION_MIN", 0), "Raft minimum election timeout (0 = default)")
	electionMax := fs.Duration("election-max", envDurationOrDefault("GRAPHDB_COORD_RAFT_ELECTION_MAX", 0), "Raft maximum election timeout (0 = default)")
	snapshotThreshold := fs.Uint64("snapshot-threshold", envUint64OrDefault("GRAPHDB_COORD_RAFT_SNAPSHOT_THRESHOLD", 0), "Raft log entries before local snapshot compaction (0 = default)")
	snapshotChunkBytes := fs.Int("snapshot-chunk-bytes", envIntOrDefault("GRAPHDB_COORD_RAFT_SNAPSHOT_CHUNK_BYTES", 0), "Raft streaming InstallSnapshot chunk size in bytes (0 = default)")
	snapshotWALBytes := fs.Int64("snapshot-wal-bytes", envInt64OrDefault("GRAPHDB_COORD_SNAPSHOT_WAL_BYTES", 0), "Engine WAL bytes before local snapshot compaction (0 = default)")
	sweepInterval := fs.Duration("sweep-interval", envDurationOrDefault("GRAPHDB_COORD_SWEEP_INTERVAL", 0), "Engine TTL/lease sweep interval (0 = default)")
	maxBodyBytes := fs.Int64("max-body-bytes", envInt64OrDefault("GRAPHDB_COORD_RPC_MAX_BODY_BYTES", 0), "RPC maximum request body size in bytes (0 = default 32MiB)")
	watchHeartbeat := fs.Duration("watch-heartbeat", envDurationOrDefault("GRAPHDB_COORD_WATCH_HEARTBEAT", 0), "Watch stream heartbeat interval (0 = default 15s)")
	ownerTTL := fs.Duration("owner-ttl", envDurationOrDefault("GRAPHDB_COORD_OWNER_TTL", 0), "S3 coordinator owner marker TTL (0 = default 60s)")
	prefix := fs.String("prefix", envOrDefault("GRAPHDB_PREFIX", "graphdb"), "S3 prefix")
	s3f := bindCoordS3Flags(fs)
	if err := fs.Parse(args); err != nil {
		return err
	}

	modeNorm := strings.ToLower(strings.TrimSpace(*storageMode))
	if modeNorm != coordengine.StorageLocal && modeNorm != coordengine.StorageMemory {
		return fmt.Errorf("coord serve: unsupported --storage %q (expected local or memory)", *storageMode)
	}
	peers, err := coordraft.ParsePeers(*peersRaw)
	if err != nil {
		return fmt.Errorf("coord serve: %w", err)
	}
	raftMode := len(peers) > 0
	if raftMode && strings.TrimSpace(*nodeID) == "" {
		return fmt.Errorf("coord serve: --node-id is required when --peers is set")
	}

	var (
		backup           coordengine.BlobBackupStore
		s3Store          *storage.S3Store
		ownerMu          sync.Mutex
		ownerGuard       *storage.CoordOwnerGuard
		ownerConflicted  atomic.Bool
		ownerConflictErr atomic.Pointer[error]
	)
	serveCtx, serveCancel := context.WithCancel(ctx)
	defer serveCancel()
	if strings.TrimSpace(*s3f.bucket) != "" {
		if s3Store, err = s3f.openStore(ctx); err != nil {
			return fmt.Errorf("coord serve: %w", err)
		}
		backup = storage.NewCoordBlobBackupAdapter(s3Store)
	}
	defer func() {
		ownerMu.Lock()
		g := ownerGuard
		ownerGuard = nil
		ownerMu.Unlock()
		if raftMode {
			// In Raft mode, graceful leader shutdown MUST NOT write Retired=true to
			// S3 owner.json while peer nodes remain alive to take over leadership.
			if g != nil {
				g.Stop()
			}
		} else {
			releaseOwnerGuard(g)
		}
	}()

	var (
		coordStore      coord.Store
		raftHandler     coordraft.RPCHandler
		rsPtr           atomic.Pointer[coordraft.Store]
		ownerStopCh     chan struct{}
		serverClusterID string
	)
	abortOnConflict := func(conflictErr error) {
		ownerConflicted.Store(true)
		ownerConflictErr.CompareAndSwap(nil, &conflictErr)
		serveCancel()
	}
	if raftMode {
		var peerTLSCfg *tls.Config
		pCert, pKey := strings.TrimSpace(*peerTLSCert), strings.TrimSpace(*peerTLSKey)
		if pCert == "" && pKey == "" && strings.TrimSpace(*tlsClientCA) != "" {
			pCert, pKey = strings.TrimSpace(*tlsCert), strings.TrimSpace(*tlsKey)
		}
		if *tlsCA != "" || pCert != "" || pKey != "" || *peerTLSServerName != "" {
			if peerTLSCfg, err = coordrpc.BuildClientTLSConfig(*tlsCA, pCert, pKey, *peerTLSServerName, nil); err != nil {
				return fmt.Errorf("coord serve peer tls: %w", err)
			}
		}
		if peerTLSCfg != nil || *tlsCert != "" {
			for _, p := range peers {
				if !strings.HasPrefix(p.Endpoint, "https://") {
					return fmt.Errorf("coord serve: peer %s endpoint %q must use https:// when TLS is enabled", p.ID, p.Endpoint)
				}
			}
		}
		sharedClusterID := strings.TrimSpace(*clusterIDFlag)
		if sharedClusterID == "" {
			sharedClusterID = defaultRaftClusterID(*prefix, peers)
		}
		serverClusterID = sharedClusterID
		if s3Store != nil {
			if existing, active, chkErr := storage.ActiveCoordOwner(ctx, s3Store, strings.TrimSpace(*prefix)); chkErr != nil {
				return fmt.Errorf("coord serve: check S3 owner: %w", chkErr)
			} else if active && existing.ClusterID != sharedClusterID {
				return fmt.Errorf("coord serve: %w: prefix %q actively owned by %s cluster %q (instance=%q)",
					storage.ErrCoordOwnerConflict, strings.TrimSpace(*prefix), existing.Mode, existing.ClusterID, existing.InstanceID)
			}
			backup = guardedCoordBackupStore{
				base: backup,
				allow: func() bool {
					if ownerConflicted.Load() {
						return false
					}
					ownerMu.Lock()
					g := ownerGuard
					ownerMu.Unlock()
					return g != nil && !g.Conflicted() && !g.Superseded()
				},
			}
		}
		raftDir := strings.TrimSpace(*dataDir)
		if modeNorm == coordengine.StorageMemory {
			raftDir = ""
		}
		syncOwner := func() {
			if s3Store == nil || ownerConflicted.Load() {
				return
			}
			err := syncRaftOwnerGuard(&ownerMu, &ownerGuard, func() bool {
				cur := rsPtr.Load()
				return cur != nil && cur.Node().IsLeader()
			}, func(c context.Context) (*storage.CoordOwnerGuard, error) {
				return storage.ClaimCoordOwner(c, storage.CoordOwnerConfig{
					Blobs: s3Store, Prefix: strings.TrimSpace(*prefix),
					ClusterID: sharedClusterID, InstanceID: strings.TrimSpace(*nodeID), Mode: "raft", TTL: *ownerTTL, StartHeartbeat: true,
					OnConflict: func(existing storage.CoordOwnerMarker) {
						cErr := fmt.Errorf("coord serve: %w: S3 owner conflict with cluster=%q instance=%q",
							storage.ErrCoordOwnerConflict, existing.ClusterID, existing.InstanceID)
						_, _ = fmt.Fprintf(os.Stderr, "%v\n", cErr)
						abortOnConflict(cErr)
					},
				})
			})
			if err != nil {
				if errors.Is(err, storage.ErrCoordOwnerConflict) {
					_, _ = fmt.Fprintf(os.Stderr, "coord serve ERROR: %v (halting S3 backup & shutting down)\n", err)
					abortOnConflict(fmt.Errorf("coord serve: %w", err))
					return
				}
				_, _ = fmt.Fprintf(os.Stderr, "coord serve WARN: S3 owner claim failed: %v\n", err)
			}
		}
		rs, err := coordraft.OpenStore(coordraft.StoreConfig{
			NodeID: strings.TrimSpace(*nodeID), ClusterID: sharedClusterID, Peers: peers, DataDir: raftDir,
			AuthToken: *authToken, ClientTLSConfig: peerTLSCfg, BackupStore: backup,
			BackupPrefix: strings.TrimSpace(*prefix), SnapshotInterval: *snapInterval, SnapshotRetentionCount: *snapRetention,
			HeartbeatInterval: *heartbeatInterval, ElectionMin: *electionMin, ElectionMax: *electionMax,
			SweepInterval: *sweepInterval, SnapshotThreshold: *snapshotThreshold, SnapshotChunkBytes: *snapshotChunkBytes,
			AllowFollowerWatch: *allowFollowerWatch,
			OnLeaderChange:     func(_ bool, _ uint64) { syncOwner() },
		})
		if err != nil {
			return fmt.Errorf("coord serve raft: %w", err)
		}
		rsPtr.Store(rs)
		syncOwner()
		if s3Store != nil {
			ownerStopCh = make(chan struct{})
			go func() {
				t := time.NewTicker(10 * time.Second)
				defer t.Stop()
				for {
					select {
					case <-ownerStopCh:
						return
					case <-t.C:
						syncOwner()
					}
				}
			}()
		}
		coordStore, raftHandler = rs, rs
	} else {
		// Guard S3 backups behind active ownership so a rejected startup or late
		// owner conflict NEVER uploads stale snapshots on Engine.Close() or ticks.
		var standaloneClaimed atomic.Bool
		if backup != nil {
			backup = guardedCoordBackupStore{
				base: backup,
				allow: func() bool {
					if !standaloneClaimed.Load() || ownerConflicted.Load() {
						return false
					}
					ownerMu.Lock()
					g := ownerGuard
					ownerMu.Unlock()
					return g != nil && !g.Conflicted() && !g.Superseded()
				},
			}
		}
		// Open local engine FIRST so flock prevents a duplicate process from clobbering S3 owner.json.
		eng, err := coordengine.Open(coordengine.Config{
			Storage: modeNorm, DataDir: strings.TrimSpace(*dataDir),
			FsyncInterval: *fsyncInterval, DisableFsyncInterval: *fsyncInterval == 0,
			SnapshotWALBytes: *snapshotWALBytes, SweepInterval: *sweepInterval,
			BackupStore: backup, BackupPrefix: strings.TrimSpace(*prefix),
			SnapshotInterval: *snapInterval, SnapshotRetentionCount: *snapRetention,
		})
		if err != nil {
			return err
		}
		clusterDir := ""
		if modeNorm == coordengine.StorageLocal {
			clusterDir = strings.TrimSpace(*dataDir)
		}
		cid := strings.TrimSpace(*clusterIDFlag)
		if cid == "" {
			cid, err = storage.LoadOrCreateCoordClusterID(clusterDir)
			if err != nil {
				_ = eng.Close()
				return fmt.Errorf("coord serve: %w", err)
			}
		}
		serverClusterID = cid
		if s3Store != nil {
			host, _ := os.Hostname()
			g, claimErr := storage.ClaimCoordOwner(ctx, storage.CoordOwnerConfig{
				Blobs: s3Store, Prefix: strings.TrimSpace(*prefix), ClusterID: cid, InstanceID: host, Mode: "remote", TTL: *ownerTTL, StartHeartbeat: true,
				OnConflict: func(existing storage.CoordOwnerMarker) {
					cErr := fmt.Errorf("coord serve: %w: S3 owner conflict with %s cluster=%q instance=%q",
						storage.ErrCoordOwnerConflict, existing.Mode, existing.ClusterID, existing.InstanceID)
					_, _ = fmt.Fprintf(os.Stderr, "%v\n", cErr)
					abortOnConflict(cErr)
				},
			})
			if claimErr != nil {
				_ = eng.Close()
				return fmt.Errorf("coord serve: %w", claimErr)
			}
			ownerMu.Lock()
			ownerGuard = g
			ownerMu.Unlock()
			standaloneClaimed.Store(true)
		}
		coordStore = eng
	}
	defer func() {
		if ownerStopCh != nil {
			close(ownerStopCh)
		}
		_ = coordStore.Close()
	}()

	srv, err := coordrpc.NewServer(coordrpc.ServerConfig{
		Store: coordStore, RaftHandler: raftHandler, ClusterID: serverClusterID,
		AuthToken: *authToken, ReadAuthToken: *readAuthToken,
		TLSCertFile: *tlsCert, TLSKeyFile: *tlsKey, TLSClientCAFile: *tlsClientCA,
		MaxBodyBytes: *maxBodyBytes, WatchHeartbeatPeriod: *watchHeartbeat,
	})
	if err != nil {
		return err
	}
	ln, err := net.Listen("tcp", *listen)
	if err != nil {
		return fmt.Errorf("coord serve: listen %q: %w", *listen, err)
	}
	httpSrv, serveLn := srv.NewHTTPServer(ln.Addr().String()), ln
	if tlsCfg := srv.TLSConfig(); tlsCfg != nil {
		serveLn = tls.NewListener(ln, tlsCfg.Clone())
	}
	errCh := make(chan error, 1)
	go func() { errCh <- httpSrv.Serve(serveLn) }()
	_, _ = fmt.Fprintf(os.Stdout, "graphdb coord listening on %s (storage=%s, raft=%v, tls=%v, mtls=%v)\n",
		ln.Addr().String(), modeNorm, raftMode, srv.TLSConfig() != nil, srv.TLSConfig() != nil && srv.TLSConfig().ClientAuth == tls.RequireAndVerifyClientCert)

	select {
	case err := <-errCh:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case <-serveCtx.Done():
		// Terminate long-lived watch streams immediately so Shutdown finishes promptly.
		srv.Shutdown()
		shutCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := httpSrv.Shutdown(shutCtx); err != nil {
			_ = httpSrv.Close()
		}
		<-errCh
		if errPtr := ownerConflictErr.Load(); errPtr != nil {
			return *errPtr
		}
		return nil
	}
}

func runCoordRebuildFromS3(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("coord rebuild-from-s3", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	dataDir := fs.String("data-dir", envOrDefault("GRAPHDB_COORD_DATA_DIR", "./coord-data"), "target data dir")
	prefix := fs.String("prefix", envOrDefault("GRAPHDB_PREFIX", "graphdb"), "S3 prefix")
	dryRun := fs.Bool("dry-run", false, "dry run")
	ignoreSnaps := fs.Bool("ignore-coord-snapshots", false, "ignore coord/snapshots/*")
	epochMargin := fs.Int64("epoch-margin", envInt64OrDefault("GRAPHDB_COORD_REBUILD_EPOCH_MARGIN", 1000), "fence epoch safety margin added during S3 rebuild")
	s3f := bindCoordS3Flags(fs)
	if err := fs.Parse(args); err != nil {
		return err
	}
	if strings.TrimSpace(*s3f.bucket) == "" {
		return fmt.Errorf("--s3-bucket (or GRAPHDB_S3_BUCKET) is required")
	}
	s3Store, err := s3f.openStore(ctx)
	if err != nil {
		return err
	}
	report, err := storage.RebuildCoordFromS3(ctx, storage.CoordRebuildOptions{
		Blobs: s3Store, Prefix: strings.TrimSpace(*prefix), DataDir: strings.TrimSpace(*dataDir),
		DryRun: *dryRun, IgnoreCoordSnapshots: *ignoreSnaps, EpochSafetyMargin: *epochMargin,
	})
	if err != nil {
		return err
	}
	return writeIndentedJSON(report)
}

func runCoordInspect(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("coord inspect", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	endpoint := fs.String("endpoint", firstEnv("GRAPHDB_COORD_ENDPOINTS"), "coord endpoint URL")
	authToken := fs.String("auth-token", strings.TrimSpace(os.Getenv("GRAPHDB_COORD_AUTH_TOKEN")), "bearer token")
	tlsCA := fs.String("tls-ca", strings.TrimSpace(os.Getenv("GRAPHDB_COORD_TLS_CA_FILE")), "TLS CA PEM")
	tlsCert := fs.String("tls-cert", strings.TrimSpace(os.Getenv("GRAPHDB_COORD_TLS_CERT_FILE")), "client TLS cert PEM")
	tlsKey := fs.String("tls-key", strings.TrimSpace(os.Getenv("GRAPHDB_COORD_TLS_KEY_FILE")), "client TLS key PEM")
	tlsServerName := fs.String("tls-server-name", strings.TrimSpace(os.Getenv("GRAPHDB_COORD_TLS_SERVER_NAME")), "TLS server name")
	tenant := fs.String("tenant", "", "tenant filter")
	prefix := fs.String("prefix", "", "key prefix filter")
	limit := fs.Int("limit", 200, "max entries")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if strings.TrimSpace(*endpoint) == "" {
		return fmt.Errorf("--endpoint (or GRAPHDB_COORD_ENDPOINTS) is required")
	}
	client, err := coordrpc.NewClient(coordrpc.ClientConfig{
		Endpoints: strings.Split(*endpoint, ","), AuthToken: *authToken,
		TLSCAFile: *tlsCA, TLSCertFile: *tlsCert, TLSKeyFile: *tlsKey, TLSServerName: *tlsServerName,
	})
	if err != nil {
		return err
	}
	defer func() { _ = client.Close() }()
	resp, err := client.Inspect(ctx, strings.TrimSpace(*tenant), strings.TrimSpace(*prefix), *limit)
	if err != nil {
		return err
	}
	return writeIndentedJSON(resp)
}

func runCoordMember(ctx context.Context, args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("usage: graphdb coord member <list|add-learner|promote|remove> [flags]")
	}
	action := strings.ToLower(strings.TrimSpace(args[0]))
	fs := flag.NewFlagSet("coord member "+action, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	endpoint := fs.String("endpoint", firstEnv("GRAPHDB_COORD_ENDPOINTS"), "coord endpoint URL(s)")
	authToken := fs.String("auth-token", strings.TrimSpace(os.Getenv("GRAPHDB_COORD_AUTH_TOKEN")), "read-write bearer token")
	tlsCA := fs.String("tls-ca", strings.TrimSpace(os.Getenv("GRAPHDB_COORD_TLS_CA_FILE")), "TLS CA PEM")
	tlsCert := fs.String("tls-cert", strings.TrimSpace(os.Getenv("GRAPHDB_COORD_TLS_CERT_FILE")), "client TLS cert PEM")
	tlsKey := fs.String("tls-key", strings.TrimSpace(os.Getenv("GRAPHDB_COORD_TLS_KEY_FILE")), "client TLS key PEM")
	tlsServerName := fs.String("tls-server-name", strings.TrimSpace(os.Getenv("GRAPHDB_COORD_TLS_SERVER_NAME")), "TLS server name")
	id := fs.String("id", "", "member node ID")
	peerEndpoint := fs.String("peer-endpoint", "", "member HTTP(S) URL (for add-learner)")
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}
	if strings.TrimSpace(*endpoint) == "" {
		return fmt.Errorf("--endpoint (or GRAPHDB_COORD_ENDPOINTS) is required")
	}
	client, err := coordrpc.NewClient(coordrpc.ClientConfig{
		Endpoints: strings.Split(*endpoint, ","), AuthToken: *authToken,
		TLSCAFile: *tlsCA, TLSCertFile: *tlsCert, TLSKeyFile: *tlsKey, TLSServerName: *tlsServerName,
	})
	if err != nil {
		return err
	}
	defer func() { _ = client.Close() }()
	var resp coordrpc.ClusterMembersResponse
	switch action {
	case "list":
		resp, err = client.ClusterMembers(ctx)
	case "add-learner":
		if strings.TrimSpace(*id) == "" || strings.TrimSpace(*peerEndpoint) == "" {
			return fmt.Errorf("add-learner requires --id and --peer-endpoint")
		}
		resp, err = client.AddLearner(ctx, strings.TrimSpace(*id), strings.TrimSpace(*peerEndpoint))
	case "promote":
		if strings.TrimSpace(*id) == "" {
			return fmt.Errorf("promote requires --id")
		}
		resp, err = client.PromoteVoter(ctx, strings.TrimSpace(*id))
	case "remove":
		if strings.TrimSpace(*id) == "" {
			return fmt.Errorf("remove requires --id")
		}
		resp, err = client.RemoveNode(ctx, strings.TrimSpace(*id))
	default:
		return fmt.Errorf("unknown member subcommand %q (expected list, add-learner, promote, or remove)", action)
	}
	if err != nil {
		return err
	}
	return writeIndentedJSON(resp)
}

func writeIndentedJSON(v any) error {
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}
func envOrDefault(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}
func firstEnv(keys ...string) string {
	for _, k := range keys {
		if v := strings.TrimSpace(os.Getenv(k)); v != "" {
			return v
		}
	}
	return ""
}
func envIntOrDefault(key string, fallback int) int {
	if raw := strings.TrimSpace(os.Getenv(key)); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil {
			return n
		}
	}
	return fallback
}
func envInt64OrDefault(key string, fallback int64) int64 {
	if raw := strings.TrimSpace(os.Getenv(key)); raw != "" {
		if n, err := strconv.ParseInt(raw, 10, 64); err == nil {
			return n
		}
	}
	return fallback
}
func envUint64OrDefault(key string, fallback uint64) uint64 {
	if raw := strings.TrimSpace(os.Getenv(key)); raw != "" {
		if n, err := strconv.ParseUint(raw, 10, 64); err == nil {
			return n
		}
	}
	return fallback
}
func envDurationOrDefault(key string, fallback time.Duration) time.Duration {
	if raw := strings.TrimSpace(os.Getenv(key)); raw != "" {
		if d, err := time.ParseDuration(raw); err == nil {
			return d
		}
	}
	return fallback
}
