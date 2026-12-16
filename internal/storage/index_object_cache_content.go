package storage

import "bytes"

func reuseCachedIndexObject(
	existing *indexObjectMemoryEntry,
	contentHash string,
	entry cachedIndexObject,
) bool {
	if existing == nil || !sameCachedIndexObject(existing.value, entry) {
		return false
	}
	// A second logical shard can be decoded from bytes borrowed from this
	// same entry. Only a remote revalidation may advance its timestamp.
	if existing.value.meta.ETag == "" && entry.meta.ETag != "" {
		existing.value.meta = entry.meta
	}
	if entry.verified {
		markCachedIndexContentVerified(existing, contentHash)
	}
	return true
}

func sameCachedIndexObject(left cachedIndexObject, right cachedIndexObject) bool {
	if left.meta.ETag != "" && right.meta.ETag != "" {
		return left.meta.ETag == right.meta.ETag
	}
	return bytes.Equal(left.data, right.data)
}

func markCachedIndexContentVerified(
	entry *indexObjectMemoryEntry,
	contentHash string,
) {
	if entry.verifiedContent == nil {
		entry.verifiedContent = map[string]struct{}{}
	}
	entry.verifiedContent[contentHash] = struct{}{}
}
