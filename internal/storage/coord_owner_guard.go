package storage

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/coord/engine"
)

const (
	defaultCoordOwnerTTL = 60 * time.Second
	coordClusterIDFile   = "cluster.id"
	// S3CASCoordClusterID is the shared owner marker ClusterID claimed by live
	// s3cas writers so multiple s3cas nodes coexist while preventing embedded/remote/raft
	// coordinators from opening the same prefix concurrently in split-brain.
	S3CASCoordClusterID = "s3cas"
)

// GuardedCoordBackupStore wraps an engine.BlobBackupStore and blocks all S3
// snapshot writes/deletes whenever allow() returns false (before ClaimCoordOwner
// succeeds or after owner conflict/supersession).
type GuardedCoordBackupStore struct {
	base  engine.BlobBackupStore
	allow func() bool
}

func NewGuardedCoordBackupStore(base engine.BlobBackupStore, allow func() bool) engine.BlobBackupStore {
	if base == nil {
		return nil
	}
	return GuardedCoordBackupStore{base: base, allow: allow}
}

func (g GuardedCoordBackupStore) Put(ctx context.Context, key string, data []byte) error {
	if g.allow != nil && !g.allow() {
		return ErrCoordOwnerConflict
	}
	return g.base.Put(ctx, key, data)
}

func (g GuardedCoordBackupStore) Get(ctx context.Context, key string) ([]byte, error) {
	return g.base.Get(ctx, key)
}

func (g GuardedCoordBackupStore) Delete(ctx context.Context, key string) error {
	if g.allow != nil && !g.allow() {
		return ErrCoordOwnerConflict
	}
	if d, ok := g.base.(interface {
		Delete(context.Context, string) error
	}); ok {
		return d.Delete(ctx, key)
	}
	return nil
}

func (g GuardedCoordBackupStore) List(ctx context.Context, prefix string) ([]engine.BlobBackupInfo, error) {
	return g.base.List(ctx, prefix)
}

var ErrCoordOwnerConflict = errors.New("coord owner conflict: prefix already claimed by another active coordinator")

type CoordOwnerMarker struct {
	ClusterID   string    `json:"cluster_id"`
	InstanceID  string    `json:"instance_id,omitempty"`
	ClaimNonce  string    `json:"claim_nonce,omitempty"`
	Mode        string    `json:"mode"`
	StartedAt   time.Time `json:"started_at"`
	HeartbeatAt time.Time `json:"heartbeat_at"`
	TTLSeconds  int64     `json:"ttl_seconds"`
	Retired     bool      `json:"retired,omitempty"`
}

func (m CoordOwnerMarker) active(now time.Time) bool {
	if m.Retired || strings.TrimSpace(m.ClusterID) == "" || m.HeartbeatAt.IsZero() {
		return false
	}
	ttl := time.Duration(m.TTLSeconds) * time.Second
	if ttl <= 0 {
		ttl = defaultCoordOwnerTTL
	}
	return now.Before(m.HeartbeatAt.Add(ttl))
}

func CoordOwnerMarkerKey(prefix string) string {
	if clean := cleanPrefix(prefix); clean != "" {
		return path.Join(clean, "coord", "owner.json")
	}
	return path.Join("coord", "owner.json")
}

func LoadOrCreateCoordClusterID(dataDir string) (string, error) {
	dir := strings.TrimSpace(dataDir)
	if dir == "" {
		return newCoordClusterID("coord-mem-")
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", fmt.Errorf("coord cluster id mkdir: %w", err)
	}
	idPath := filepath.Join(dir, coordClusterIDFile)
	if raw, err := os.ReadFile(idPath); err == nil {
		if id := strings.TrimSpace(string(raw)); id != "" {
			return id, nil
		}
	} else if !os.IsNotExist(err) {
		return "", fmt.Errorf("read %s: %w", idPath, err)
	}
	id, err := newCoordClusterID("coord-")
	if err != nil {
		return "", err
	}
	if err := os.WriteFile(idPath, []byte(id+"\n"), 0o600); err != nil {
		return "", fmt.Errorf("write %s: %w", idPath, err)
	}
	return id, nil
}

func newCoordClusterID(prefix string) (string, error) {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", err
	}
	return prefix + hex.EncodeToString(raw[:]), nil
}

type CoordOwnerConfig struct {
	Blobs          ObjectStore
	Prefix         string
	ClusterID      string
	InstanceID     string
	Mode           string
	TTL            time.Duration
	StartHeartbeat bool
	Now            func() time.Time
	OnConflict     func(existing CoordOwnerMarker)
}

type CoordOwnerGuard struct {
	blobs      ObjectStore
	key        string
	clusterID  string
	instanceID string
	claimNonce string
	mode       string
	ttl        time.Duration
	startedAt  time.Time
	now        func() time.Time
	onConflict func(CoordOwnerMarker)

	conflicted atomic.Bool
	superseded atomic.Bool
	cancel     context.CancelFunc
	wg         sync.WaitGroup
	releaseMu  sync.Mutex
	stopped    bool
	released   bool
}

func ClaimCoordOwner(ctx context.Context, cfg CoordOwnerConfig) (*CoordOwnerGuard, error) {
	if cfg.Blobs == nil {
		return nil, fmt.Errorf("coord owner guard: Blobs store is required")
	}
	clusterID := strings.TrimSpace(cfg.ClusterID)
	if clusterID == "" {
		var err error
		if clusterID, err = newCoordClusterID("coord-"); err != nil {
			return nil, err
		}
	}
	ttl := cfg.TTL
	if ttl <= 0 {
		ttl = defaultCoordOwnerTTL
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = func() time.Time { return time.Now().UTC() }
	}
	now, key := nowFn(), CoordOwnerMarkerKey(cfg.Prefix)
	if raw, err := cfg.Blobs.Get(ctx, key); err == nil {
		var existing CoordOwnerMarker
		if json.Unmarshal(raw, &existing) == nil && existing.ClusterID != clusterID && existing.active(now) {
			return nil, fmt.Errorf("%w: prefix %q is actively owned by %s cluster %q (instance=%q, last_heartbeat=%s)",
				ErrCoordOwnerConflict, cleanPrefix(cfg.Prefix), existing.Mode, existing.ClusterID, existing.InstanceID, existing.HeartbeatAt.Format(time.RFC3339))
		}
	} else if !errors.Is(err, ErrNotFound) {
		return nil, fmt.Errorf("read coordinator owner marker %q: %w", key, err)
	}
	nonce, err := newCoordClusterID("n-")
	if err != nil {
		return nil, err
	}
	g := &CoordOwnerGuard{
		blobs: cfg.Blobs, key: key, clusterID: clusterID, instanceID: strings.TrimSpace(cfg.InstanceID),
		claimNonce: nonce, mode: strings.TrimSpace(cfg.Mode), ttl: ttl, startedAt: now, now: nowFn, onConflict: cfg.OnConflict,
	}
	if err := g.writeMarker(ctx, now, false); err != nil {
		return nil, fmt.Errorf("claim coordinator owner marker %q: %w", key, err)
	}
	// Read-back verification detects simultaneous zero-CAS claims from another cluster.
	if raw, err := cfg.Blobs.Get(ctx, key); err == nil {
		var verify CoordOwnerMarker
		if json.Unmarshal(raw, &verify) == nil && verify.ClusterID != "" && verify.ClusterID != clusterID && verify.active(now) {
			return nil, fmt.Errorf("%w: concurrent claim lost to %s cluster %q (instance=%q)",
				ErrCoordOwnerConflict, verify.Mode, verify.ClusterID, verify.InstanceID)
		}
	}
	if cfg.StartHeartbeat {
		hbCtx, cancel := context.WithCancel(context.Background())
		g.cancel = cancel
		g.wg.Add(1)
		go g.heartbeatLoop(hbCtx)
	}
	return g, nil
}

func (g *CoordOwnerGuard) writeMarker(ctx context.Context, now time.Time, retired bool) error {
	m := CoordOwnerMarker{
		ClusterID: g.clusterID, InstanceID: g.instanceID, ClaimNonce: g.claimNonce, Mode: g.mode,
		StartedAt: g.startedAt, HeartbeatAt: now, TTLSeconds: max(int64(1), int64(g.ttl/time.Second)), Retired: retired,
	}
	if retired {
		m.HeartbeatAt = time.Unix(1, 0).UTC()
	}
	raw, err := json.Marshal(m)
	if err != nil {
		return err
	}
	return g.blobs.Put(ctx, g.key, raw)
}

func (g *CoordOwnerGuard) heartbeatLoop(ctx context.Context) {
	defer g.wg.Done()
	ticker := time.NewTicker(max(50*time.Millisecond, g.ttl/3))
	defer ticker.Stop()
	for {
		if g.conflicted.Load() || g.superseded.Load() {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			hbCtx, cancel := context.WithTimeout(ctx, min(5*time.Second, g.ttl))
			g.renewOnce(hbCtx)
			cancel()
		}
	}
}

func (g *CoordOwnerGuard) renewOnce(ctx context.Context) {
	if g.conflicted.Load() || g.superseded.Load() {
		return
	}
	now := g.now()
	raw, err := g.blobs.Get(ctx, g.key)
	if err != nil && !errors.Is(err, ErrNotFound) {
		// Never overwrite owner.json blindly when S3 Get fails transiently.
		return
	}
	if err == nil {
		var existing CoordOwnerMarker
		if json.Unmarshal(raw, &existing) == nil && existing.ClusterID != "" {
			// Check conflict & explicit retirement UNCONDITIONALLY (without gating on
			// existing.active(now)) so a partitioned zombie coordinator can NEVER
			// un-retire itself after DR RetireCoordOwner or hijack owner.json after
			// another cluster retired or expired.
			if existing.ClusterID != g.clusterID {
				g.conflicted.Store(true)
				if g.onConflict != nil {
					g.onConflict(existing)
				}
				return
			}
			if existing.Retired {
				g.conflicted.Store(true)
				if g.onConflict != nil {
					g.onConflict(existing)
				}
				return
			}
			// Another instance of our own cluster (e.g. new Raft leader) now owns the marker;
			// mark superseded and stop overwriting so we never clobber its newer claim,
			// while allowing syncRaftOwnerGuard to reclaim if Raft leadership fails back.
			// Shared s3cas writers coexist under S3CASCoordClusterID.
			if g.clusterID != S3CASCoordClusterID && existing.ClaimNonce != "" && g.claimNonce != "" && existing.ClaimNonce != g.claimNonce {
				g.superseded.Store(true)
				return
			}
		}
	}
	_ = g.writeMarker(ctx, now, false)
}

func (g *CoordOwnerGuard) Conflicted() bool { return g != nil && g.conflicted.Load() }
func (g *CoordOwnerGuard) Superseded() bool { return g != nil && g.superseded.Load() }

// Stop terminates local heartbeat renewal without retiring the S3 owner marker
// (used on Raft leader step-down so an old leader never retires a new leader's claim).
func (g *CoordOwnerGuard) Stop() {
	if g == nil {
		return
	}
	g.releaseMu.Lock()
	if g.stopped {
		g.releaseMu.Unlock()
		return
	}
	g.stopped = true
	cancel := g.cancel
	g.releaseMu.Unlock()
	if cancel != nil {
		cancel()
		g.wg.Wait()
	}
}

func (g *CoordOwnerGuard) Release(ctx context.Context) error {
	if g == nil {
		return nil
	}
	g.Stop()
	g.releaseMu.Lock()
	if g.released {
		g.releaseMu.Unlock()
		return nil
	}
	g.released = true
	g.releaseMu.Unlock()
	if g.conflicted.Load() {
		return nil
	}
	raw, err := g.blobs.Get(ctx, g.key)
	if err != nil && !errors.Is(err, ErrNotFound) {
		return err
	}
	if err == nil {
		var existing CoordOwnerMarker
		if json.Unmarshal(raw, &existing) == nil && existing.ClusterID != "" {
			if existing.ClusterID != g.clusterID {
				return nil
			}
			if existing.InstanceID != "" && g.instanceID != "" && existing.InstanceID != g.instanceID {
				return nil
			}
			if existing.ClaimNonce != "" && g.claimNonce != "" && existing.ClaimNonce != g.claimNonce {
				return nil
			}
		}
	}
	return g.writeMarker(ctx, g.now(), true)
}

// ActiveCoordOwner returns the current active owner marker if any live coordinator owns prefix.
func ActiveCoordOwner(ctx context.Context, blobs ObjectStore, prefix string) (CoordOwnerMarker, bool, error) {
	if blobs == nil {
		return CoordOwnerMarker{}, false, nil
	}
	raw, err := blobs.Get(ctx, CoordOwnerMarkerKey(prefix))
	if errors.Is(err, ErrNotFound) {
		return CoordOwnerMarker{}, false, nil
	}
	if err != nil {
		return CoordOwnerMarker{}, false, err
	}
	var m CoordOwnerMarker
	if err := json.Unmarshal(raw, &m); err != nil {
		return CoordOwnerMarker{}, false, nil
	}
	return m, m.active(time.Now().UTC()), nil
}

func RetireCoordOwner(ctx context.Context, blobs ObjectStore, prefix string) error {
	if blobs == nil {
		return nil
	}
	key := CoordOwnerMarkerKey(prefix)
	raw, err := blobs.Get(ctx, key)
	if errors.Is(err, ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	var existing CoordOwnerMarker
	if json.Unmarshal(raw, &existing) != nil {
		return nil
	}
	existing.Retired, existing.HeartbeatAt = true, time.Unix(1, 0).UTC()
	updated, err := json.Marshal(existing)
	if err != nil {
		return err
	}
	return blobs.Put(ctx, key, updated)
}
