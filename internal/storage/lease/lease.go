// Package lease encapsulates WriterLease contracts, fence matching, TTL
// expiration checks, and bounded lease caching for stateless object-storage writers.
package lease

import (
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/storage/backend"
)

type WriterLease struct {
	TenantID      string    `json:"tenant_id"`
	OwnerID       string    `json:"owner_id"`
	OwnerEndpoint string    `json:"owner_endpoint,omitempty"`
	FenceToken    string    `json:"fence_token,omitempty"`
	FenceEpoch    int64     `json:"fence_epoch,omitempty"`
	ExpiresAt     time.Time `json:"expires_at"`
	UpdatedAt     time.Time `json:"updated_at"`
}

type FenceRef struct {
	OwnerID string
	Token   string
	Epoch   int64
}

func MatchesFence(l WriterLease, expected FenceRef) bool {
	return l.OwnerID == expected.OwnerID &&
		l.FenceToken == expected.Token &&
		l.FenceEpoch == expected.Epoch &&
		expected.Token != "" &&
		expected.Epoch > 0
}

func Expired(l WriterLease, now time.Time) bool {
	if l.OwnerID == "" {
		return true
	}
	if l.ExpiresAt.IsZero() {
		return true
	}
	return !now.Before(l.ExpiresAt)
}

func UsableForOwner(l WriterLease, ownerID string, now time.Time, renewMargin time.Duration) bool {
	if l.OwnerID == "" || l.OwnerID != ownerID {
		return false
	}
	if l.FenceToken == "" || l.FenceEpoch <= 0 {
		return false
	}
	if l.ExpiresAt.IsZero() {
		return true
	}
	return now.Add(renewMargin).Before(l.ExpiresAt)
}

type Entry struct {
	Lease WriterLease
	Meta  backend.ObjectMeta
}
