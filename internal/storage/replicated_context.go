package storage

import (
	"context"
	"crypto/sha256"
	"fmt"
	"sync"
	"time"

	"github.com/SamuelSupe/graphdb/v2/internal/backupstore"
	"github.com/SamuelSupe/graphdb/v2/internal/graph"
	"github.com/SamuelSupe/graphdb/v2/internal/storage/identity"
)

type replicatedContextKey struct{}

type replicatedBackpressureKey struct{}

type replicatedBackupNamespaceKey struct{}

type legacyTenantScopeKey struct{}

type legacyIdentityKey struct{}

type untaggedMergeSemanticsKey struct{}

type adminAuthorizedKey struct{}

// WithAdminAuthorized marks a request context that passed admin authentication
// (either on public ingress, over the authenticated private Raft listener, or
// replayed from an admin-authorized Raft log entry).
func WithAdminAuthorized(ctx context.Context) context.Context {
	return context.WithValue(ctx, adminAuthorizedKey{}, true)
}

func IsAdminAuthorized(ctx context.Context) bool {
	v, _ := ctx.Value(adminAuthorizedKey{}).(bool)
	return v
}

// LegacyIdentityContext replays commands written before tuple identity matching.
func LegacyIdentityContext(ctx context.Context) context.Context {
	return context.WithValue(ctx, legacyIdentityKey{}, true)
}

func commitIdentityEncoding(ctx context.Context) int {
	if legacy, _ := ctx.Value(legacyIdentityKey{}).(bool); legacy {
		return 0
	}
	return graph.IdentityEncodingTuple
}

// UntaggedMergeSemanticsContext omits Commit.MergeSemantics on persisted
// commits so older Raft replicas in a rolling upgrade can decode them.
func UntaggedMergeSemanticsContext(ctx context.Context) context.Context {
	return context.WithValue(ctx, untaggedMergeSemanticsKey{}, true)
}

func commitMergeSemantics(ctx context.Context) int {
	if untagged, _ := ctx.Value(untaggedMergeSemanticsKey{}).(bool); untagged {
		return 0
	}
	return graph.MergeSemanticsV1
}

// LegacyTenantScopeContext preserves the authorization semantics of commands
// already committed before tenant scope validation was introduced.
func LegacyTenantScopeContext(ctx context.Context) context.Context {
	return context.WithValue(ctx, legacyTenantScopeKey{}, true)
}

func EnforceTenantScope(ctx context.Context) bool {
	legacy, _ := ctx.Value(legacyTenantScopeKey{}).(bool)
	return !legacy || !IsReplicatedContext(ctx)
}

// ReplicatedBackpressureContext carries the proposing leader's base limits.
// Tenant overrides are still read from replicated state in log order.
func ReplicatedBackpressureContext(ctx context.Context, config BackpressureConfig) context.Context {
	return context.WithValue(ctx, replicatedBackpressureKey{}, config)
}

// ReplicatedBackupContext validates task admission against the leader's namespace.
// Only task preparation uses this node's S3 client; application uses logged input.
func ReplicatedBackupContext(ctx context.Context, namespace backupstore.Namespace) context.Context {
	return context.WithValue(ctx, replicatedBackupNamespaceKey{}, namespace)
}

type replicatedExecution struct {
	id       string
	at       time.Time
	mu       sync.Mutex
	sequence map[string]uint64
}

// ReplicatedContext fixes business timestamps and generated identities to the
// leader's log entry. Wall-clock deadlines and resource measurements stay local.
func ReplicatedContext(ctx context.Context, id string, at time.Time) context.Context {
	return context.WithValue(ctx, replicatedContextKey{}, &replicatedExecution{id: id, at: at, sequence: make(map[string]uint64)})
}

func IsReplicatedContext(ctx context.Context) bool {
	_, ok := ctx.Value(replicatedContextKey{}).(*replicatedExecution)
	return ok
}

func mutationTime(ctx context.Context) time.Time {
	if execution, ok := ctx.Value(replicatedContextKey{}).(*replicatedExecution); ok {
		return execution.at
	}
	return time.Now().UTC()
}

func mutationID(ctx context.Context, purpose string) (string, error) {
	if execution, ok := ctx.Value(replicatedContextKey{}).(*replicatedExecution); ok {
		execution.mu.Lock()
		execution.sequence[purpose]++
		sequence := execution.sequence[purpose]
		execution.mu.Unlock()
		sum := sha256.Sum256([]byte(fmt.Sprintf("%s/%s/%d", execution.id, purpose, sequence)))
		return fmt.Sprintf("%x", sum[:12]), nil
	}
	return identity.NewCommitID()
}

func artifactTime(at []time.Time) time.Time {
	if len(at) > 0 {
		return at[0]
	}
	return time.Now().UTC()
}
