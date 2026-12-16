package coord

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"
)

var (
	ErrNotFound       = errors.New("coord: key not found")
	ErrCASConflict    = errors.New("coord: revision mismatch")
	ErrKeyExists      = errors.New("coord: key already exists")
	ErrLeaseHeld      = errors.New("coord: lease held by another owner")
	ErrLeaseFenced    = errors.New("coord: stale fence epoch or token")
	ErrUnavailable    = errors.New("coord: service unavailable")
	ErrForbidden      = errors.New("coord: forbidden")
	ErrNotLeader      = errors.New("coord: not leader")
	ErrWatchCompacted = errors.New("coord: watch revision compacted")
)

// NotLeaderError is returned by Raft followers (or stepping-down leaders) and
// optionally carries the current Leader's RPC endpoint for automatic redirect.
type NotLeaderError struct {
	LeaderEndpoint string
}

func (e *NotLeaderError) Error() string {
	if e != nil && strings.TrimSpace(e.LeaderEndpoint) != "" {
		return "coord: not leader (leader=" + strings.TrimSpace(e.LeaderEndpoint) + ")"
	}
	return ErrNotLeader.Error()
}

func (e *NotLeaderError) Unwrap() error { return ErrNotLeader }

// LeaderEndpointFromError extracts the leader endpoint hint if err wraps *NotLeaderError.
func LeaderEndpointFromError(err error) (string, bool) {
	var nl *NotLeaderError
	if errors.As(err, &nl) && nl != nil && strings.TrimSpace(nl.LeaderEndpoint) != "" {
		return strings.TrimSpace(nl.LeaderEndpoint), true
	}
	return "", false
}

const (
	WatchEventPut    = "PUT"
	WatchEventDelete = "DELETE"
)

type Entry struct {
	Key       string    `json:"key"`
	Value     []byte    `json:"value,omitempty"`
	Revision  uint64    `json:"revision"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
	ExpiresAt time.Time `json:"expires_at,omitempty"`
}

func (e Entry) Expired(now time.Time) bool {
	return !e.ExpiresAt.IsZero() && !now.Before(e.ExpiresAt)
}

type Lease struct {
	Namespace     string    `json:"namespace"`
	OwnerID       string    `json:"owner_id"`
	OwnerEndpoint string    `json:"owner_endpoint,omitempty"`
	FenceToken    string    `json:"fence_token"`
	FenceEpoch    int64     `json:"fence_epoch"`
	ExpiresAt     time.Time `json:"expires_at,omitempty"`
	UpdatedAt     time.Time `json:"updated_at"`
}

func (l Lease) Active(now time.Time) bool {
	return l.OwnerID != "" && (l.ExpiresAt.IsZero() || now.Before(l.ExpiresAt))
}

type FenceCheck struct {
	Namespace  string `json:"namespace"`
	OwnerID    string `json:"owner_id"`
	FenceToken string `json:"fence_token"`
	FenceEpoch int64  `json:"fence_epoch"`
}

type CASCondition struct {
	ExpectedRevision uint64      `json:"expected_revision,omitempty"`
	MustNotExist     bool        `json:"must_not_exist,omitempty"`
	MustExist        bool        `json:"must_exist,omitempty"`
	RequireFence     *FenceCheck `json:"require_fence,omitempty"`
	// Ephemeral keeps the entry in an in-memory TTL-backed store: it skips WAL
	// persistence and never emits Watch events or consumes watchRing slots.
	Ephemeral bool `json:"ephemeral,omitempty"`
}

type WatchEvent struct {
	Type     string `json:"type"`
	Entry    Entry  `json:"entry"`
	Revision uint64 `json:"revision"`
}

type Stats struct {
	Revision       uint64 `json:"revision"`
	KeyCount       int    `json:"key_count"`
	ActiveLeases   int    `json:"active_leases"`
	TrackedEpochs  int    `json:"tracked_epochs"`
	ActiveWatchers int    `json:"active_watchers"`
	CASTotal       uint64 `json:"cas_total"`
	CASConflicts   uint64 `json:"cas_conflicts"`
	FsyncTotal     uint64 `json:"fsync_total"`
	StorageMode    string `json:"storage_mode,omitempty"`
	ClusterID      string `json:"cluster_id,omitempty"`
}

// ReadyChecker is optionally implemented by Store backends (e.g. Raft) whose
// readiness requires live quorum/leader verification rather than local stats.
type ReadyChecker interface {
	Ready(ctx context.Context) error
}

type Store interface {
	Get(ctx context.Context, key string) (Entry, error)
	ListPrefix(ctx context.Context, prefix string, after string, limit int) ([]Entry, string, error)
	CompareAndSwap(ctx context.Context, key string, value []byte, ttl time.Duration, cond CASCondition) (Entry, error)
	DeleteIf(ctx context.Context, key string, cond CASCondition) error
	AcquireLease(ctx context.Context, namespace, ownerID string, ttl time.Duration) (Lease, error)
	RenewLease(ctx context.Context, namespace, ownerID, token string, epoch int64, ttl time.Duration) (Lease, error)
	ReleaseLease(ctx context.Context, namespace, ownerID, token string, epoch int64) error
	GetLease(ctx context.Context, namespace string) (Lease, error)
	Watch(ctx context.Context, prefix string, sinceRevision uint64) (<-chan WatchEvent, error)
	Snapshot(ctx context.Context) ([]byte, uint64, error)
	Close() error
}

type Inspector interface {
	Stats(ctx context.Context) (Stats, error)
	ListLeases(ctx context.Context, namespacePrefix string) ([]Lease, error)
}

// MaxDurableRevision leaves the high bit for ephemeral entries.
const MaxDurableRevision uint64 = 1<<63 - 1

// AdvanceEpoch is shared by normal writer takeovers and recovery, which
// may reserve a larger margin. An exhausted watermark must never wrap.
func AdvanceEpoch(current, increment int64) (int64, error) {
	if current < 0 || increment <= 0 || current > math.MaxInt64-increment {
		return 0, fmt.Errorf("coord: cannot advance epoch %d by %d", current, increment)
	}
	return current + increment, nil
}

type EpochWatermarkSetter interface {
	EnsureMinEpoch(ctx context.Context, namespace string, minEpoch int64) error
}

// VersionedDeleter atomically deletes a key and reports whether the key existed
// together with the exact deletion revision for lossless DR delete archival.
type VersionedDeleter interface {
	DeleteIfWithRev(ctx context.Context, key string, cond CASCondition) (deleted bool, revision uint64, err error)
}

func TenantLeaseNamespace(prefix, tenantID string) string {
	if clean := strings.Trim(strings.TrimSpace(prefix), "/"); clean != "" {
		return clean + "/tenant:" + tenantID
	}
	return "tenant:" + tenantID
}

func WALLeaseNamespace(prefix, streamID string) string {
	if clean := strings.Trim(strings.TrimSpace(prefix), "/"); clean != "" {
		return clean + "/wal:" + streamID
	}
	return "wal:" + streamID
}

func CoordMaintenanceLeaseNamespace(prefix, task string) string {
	if clean := strings.Trim(strings.TrimSpace(prefix), "/"); clean != "" {
		return clean + "/maint:" + task
	}
	return "maint:" + task
}

type fenceContextKey struct{}

func WithFenceCheck(ctx context.Context, fence FenceCheck) context.Context {
	if ctx == nil || fence.Namespace == "" || fence.OwnerID == "" || fence.FenceToken == "" || fence.FenceEpoch <= 0 {
		return ctx
	}
	cp := fence
	return context.WithValue(ctx, fenceContextKey{}, &cp)
}

func FenceCheckFromContext(ctx context.Context) (*FenceCheck, bool) {
	if ctx == nil {
		return nil, false
	}
	fc, ok := ctx.Value(fenceContextKey{}).(*FenceCheck)
	if !ok || fc == nil {
		return nil, false
	}
	cp := *fc
	return &cp, true
}

type leaseOwnerEndpointCtxKey struct{}

// WithLeaseOwnerEndpoint attaches the writer's advertised HTTP(S) endpoint to
// AcquireLease/RenewLease calls so other writers and gateways can transparently
// route tenant writes to the active lease owner.
func WithLeaseOwnerEndpoint(ctx context.Context, endpoint string) context.Context {
	ep := strings.TrimSpace(endpoint)
	if ep == "" {
		return ctx
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, leaseOwnerEndpointCtxKey{}, ep)
}

func LeaseOwnerEndpointFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	ep, _ := ctx.Value(leaseOwnerEndpointCtxKey{}).(string)
	return strings.TrimSpace(ep)
}

type allowFollowerWatchCtxKey struct{}

// WithAllowFollowerWatch opts a Watch call into receiving committed revision
// streams directly from a synced Raft follower when enabled on the server.
func WithAllowFollowerWatch(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, allowFollowerWatchCtxKey{}, true)
}

func AllowFollowerWatchFromContext(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	v, _ := ctx.Value(allowFollowerWatchCtxKey{}).(bool)
	return v
}
