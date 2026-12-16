package storage

import (
	"crypto/sha256"
	"strconv"
	"strings"
)

const indexShardBuckets = 64

var indexShardHex = func() [256]string {
	const digits = "0123456789abcdef"
	var values [256]string
	for i := range values {
		values[i] = string([]byte{digits[i>>4], digits[i&0x0f]})
	}
	return values
}()

func hashedIndexShardID(value string) string {
	if value == "" {
		return "default"
	}
	sum := sha256.Sum256([]byte(strings.ToLower(value)))
	return indexShardHex[int(sum[0])%indexShardBuckets]
}

func legacyIndexShardID(value string) string {
	if value == "" {
		return "default"
	}
	sum := sha256.Sum256([]byte(strings.ToLower(value)))
	return indexShardHex[sum[0]]
}

// Both layouts use the same hash byte. Share the immutable candidate
// pairs instead of allocating a two-element slice for each matching ID.
var indexShardPairs = func() [256][2]string {
	var pairs [256][2]string
	for b := range pairs {
		pairs[b] = [2]string{indexShardHex[b%indexShardBuckets], indexShardHex[b]}
	}
	return pairs
}()

func indexShardIDCandidates(value string) []string {
	if value == "" {
		return []string{"default"}
	}
	sum := sha256.Sum256([]byte(strings.ToLower(value)))
	ids := indexShardPairs[sum[0]][:]
	if ids[0] == ids[1] {
		return ids[:1:1]
	}
	return ids
}

func indexShardIDMatches(value string, shardID string) bool {
	for _, candidate := range indexShardIDCandidates(value) {
		if candidate == shardID {
			return true
		}
	}
	return false
}

// A row can be stored under either h or h%64. A logical shard filter
// accepts both names, so pruning must include every feasible physical page.
// The row predicate still decides membership, including on unsharded pages.
func scanShardMayMatch(physical, requested string) bool {
	if requested == "" || physical == requested || physical == "default" {
		return true
	}
	if len(physical) != 2 || len(requested) != 2 {
		return false
	}
	p, err := strconv.ParseUint(physical, 16, 8)
	if err != nil || indexShardHex[p] != physical {
		return false
	}
	q, err := strconv.ParseUint(requested, 16, 8)
	if err != nil || indexShardHex[q] != requested {
		return false
	}
	return p%indexShardBuckets == q || q%indexShardBuckets == p
}
