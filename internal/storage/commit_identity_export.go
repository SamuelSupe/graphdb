package storage

import (
	"strings"

	"github.com/SamuelSupe/graphdb/v3/internal/storage/codec"
)

// NormalizeDirectCommitRequest preserves the canonical request comparison
// used by direct-commit idempotency across storage layouts and time zones.
func NormalizeDirectCommitRequest(request DirectCommitRequest) DirectCommitRequest {
	request.IdempotencyKey = strings.TrimSpace(request.IdempotencyKey)
	request.Mutations = codec.MutationTimesUTC(request.Mutations)
	return request
}
