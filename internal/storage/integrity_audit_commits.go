package storage

import (
	"context"
	"fmt"

	"github.com/SamuelSupe/graphdb/v3/internal/storage/codec"
)

func (s *TenantStore) auditManifestCommitTail(ctx context.Context, tenantID string, manifest Manifest, report *IntegrityAuditReport) {
	if err := checkManifestCoverage(manifest); err != nil {
		report.addIssue("commit_tail_version_mismatch", "error", "manifest", "", s.manifestKey(tenantID), err.Error())
	}
	loadedVersion := manifest.SnapshotVersion
	for _, ref := range manifest.CommitSegments {
		if err := s.validateTenantObjectKey(tenantID, ref.Key); err != nil {
			report.addIssue("commit_segment_reference_invalid", "error", "commit_segment", ref.Key, ref.Key, err.Error())
			continue
		}
		s.clearWriterObjectCacheKey(ref.Key)
		data, _, ok := s.auditReadObject(ctx, ref.Key, "commit_segment", true, report)
		if !ok {
			continue
		}
		segment, items, err := decodeCommitSegmentObject(ctx, data, tenantID, ref, s)
		if err != nil {
			report.addIssue("commit_segment_decode_failed", "error", "commit_segment", ref.Key, ref.Key, err.Error())
			continue
		}
		if err := checkSegmentHead(manifest, items); err != nil {
			report.addIssue("commit_identity_mismatch", "error", "commit_segment", ref.Key, ref.Key, err.Error())
		}
		report.updateLastCheck(len(items), segment.ContentHash, "")
		for _, item := range items {
			loadedVersion = auditCommitVersion(loadedVersion, item.Key, item.Commit.Version, report)
		}
	}
	for _, key := range manifest.CommitKeys {
		if err := s.validateTenantObjectKey(tenantID, key); err != nil {
			report.addIssue("commit_reference_invalid", "error", "commit", key, key, err.Error())
			continue
		}
		s.clearWriterObjectCacheKey(key)
		data, _, ok := s.auditReadObject(ctx, key, "commit", true, report)
		if !ok {
			continue
		}
		commit, err := unmarshalCommitObjectWithContext(ctx, data)
		if err != nil {
			report.addIssue("commit_decode_failed", "error", "commit", key, key, err.Error())
			continue
		}
		if commit.TenantID != tenantID {
			report.addIssue("commit_tenant_mismatch", "error", "commit", key, key, errTenantCommitMismatch(tenantID, key, commit.TenantID).Error())
			continue
		}
		if err := validateCommitObjectIdentity(key, commit); err != nil {
			report.addIssue("commit_identity_mismatch", "error", "commit", key, key, err.Error())
			continue
		}
		report.updateLastCheck(1, codec.ContentHash(data), "")
		loadedVersion = auditCommitVersion(loadedVersion, key, commit.Version, report)
	}
	if loadedVersion != manifest.Version {
		report.addIssue(
			"commit_tail_version_mismatch",
			"error",
			"manifest",
			"",
			s.manifestKey(tenantID),
			fmt.Sprintf("manifest version %d cannot be reconstructed from snapshot version %d and referenced commit tail; loaded version %d", manifest.Version, manifest.SnapshotVersion, loadedVersion),
		)
	}
}

func auditCommitVersion(current int64, key string, version int64, report *IntegrityAuditReport) int64 {
	if version <= current {
		return current
	}
	if version != current+1 {
		report.addIssue(
			"commit_version_gap",
			"error",
			"commit",
			key,
			key,
			fmt.Sprintf("commit version %d is not contiguous after version %d", version, current),
		)
		return current
	}
	return version
}

func (s *TenantStore) clearWriterObjectCacheKey(key string) {
	if cache := FindWriterObjectCache(s.Objects); cache != nil {
		cache.ClearPrefix(key)
	}
}
