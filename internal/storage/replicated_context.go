package storage

import (
	"context"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"github.com/SamuelSupe/graphdb/v3/internal/storage/identity"
)

type legacyTenantScopeKey struct{}
type legacyIdentityKey struct{}
type untaggedMergeSemanticsKey struct{}
type adminAuthorizedKey struct{}
type mutationTimeKey struct{}

// WithMutationTime overrides the wall-clock timestamp recorded on mutations
// (used for deterministic receipt retention and TTL tests).
func WithMutationTime(ctx context.Context, at time.Time) context.Context {
	if at.IsZero() {
		return ctx
	}
	return context.WithValue(ctx, mutationTimeKey{}, at.UTC())
}

// WithAdminAuthorized marks a request context that passed admin authentication.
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

// UntaggedMergeSemanticsContext omits Commit.MergeSemantics on persisted commits.
func UntaggedMergeSemanticsContext(ctx context.Context) context.Context {
	return context.WithValue(ctx, untaggedMergeSemanticsKey{}, true)
}

func commitMergeSemantics(ctx context.Context) int {
	if untagged, _ := ctx.Value(untaggedMergeSemanticsKey{}).(bool); untagged {
		return 0
	}
	return graph.MergeSemanticsV1
}

func LegacyTenantScopeContext(ctx context.Context) context.Context {
	return context.WithValue(ctx, legacyTenantScopeKey{}, true)
}

func EnforceTenantScope(ctx context.Context) bool {
	legacy, _ := ctx.Value(legacyTenantScopeKey{}).(bool)
	return !legacy
}

func hasExplicitMutationTime(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	at, ok := ctx.Value(mutationTimeKey{}).(time.Time)
	return ok && !at.IsZero()
}

func mutationTime(ctx context.Context) time.Time {
	if ctx != nil {
		if at, ok := ctx.Value(mutationTimeKey{}).(time.Time); ok && !at.IsZero() {
			return at
		}
	}
	return time.Now().UTC()
}

func mutationID(_ context.Context, _ string) (string, error) {
	return identity.NewCommitID()
}

func artifactTime(at []time.Time) time.Time {
	if len(at) > 0 {
		return at[0]
	}
	return time.Now().UTC()
}
