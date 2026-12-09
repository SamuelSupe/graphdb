package storage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/coord"
	"github.com/SamuelSupe/graphdb/v3/internal/coord/engine"
	coordraft "github.com/SamuelSupe/graphdb/v3/internal/coord/raft"
)

const (
	rebuildEpochSafetyMargin = int64(1000)
	utf8MaxSkipSuffix        = "/\uFFFD"
)

type CoordRebuildOptions struct {
	Blobs                ObjectStore
	Prefix               string
	DataDir              string
	DryRun               bool
	IgnoreCoordSnapshots bool
	BlobThresholdBytes   int64
}

type CoordRebuildTenantSummary struct {
	TenantID          string `json:"tenant_id"`
	Version           int64  `json:"version"`
	ManifestArchive   string `json:"manifest_archive"`
	CatalogRestored   string `json:"catalog_restored,omitempty"`
	MetadataRestored  string `json:"metadata_restored,omitempty"`
	ControlKeysLoaded int    `json:"control_keys_loaded,omitempty"`
	ObservedMaxEpoch  int64  `json:"observed_max_epoch"`
	NewFenceEpoch     int64  `json:"new_fence_epoch"`
	SkippedInvalid    int    `json:"skipped_invalid_manifests,omitempty"`
}

type CoordRebuildReport struct {
	Prefix                string                      `json:"prefix"`
	DataDir               string                      `json:"data_dir,omitempty"`
	DryRun                bool                        `json:"dry_run"`
	BaseCoordSnapshot     string                      `json:"base_coord_snapshot,omitempty"`
	RebuiltRevision       uint64                      `json:"rebuilt_revision"`
	Tenants               []CoordRebuildTenantSummary `json:"tenants"`
	WALCheckpointsLoaded  int                         `json:"wal_checkpoints_loaded,omitempty"`
	TotalRecoveredEntries int                         `json:"total_recovered_entries"`
	CompletedAt           time.Time                   `json:"completed_at"`
}

// RebuildCoordFromS3 reconstructs coordinator state from S3 snapshots and/or
// immutable tenant/control/WAL archives in O(tenants) bounded memory, bumping
// all tenant and WAL FenceEpochs by +1000.
func RebuildCoordFromS3(ctx context.Context, opts CoordRebuildOptions) (CoordRebuildReport, error) {
	if opts.Blobs == nil {
		return CoordRebuildReport{}, fmt.Errorf("coord rebuild: blob ObjectStore is required")
	}
	if !opts.DryRun && strings.TrimSpace(opts.DataDir) == "" {
		return CoordRebuildReport{}, fmt.Errorf("coord rebuild: DataDir is required unless DryRun is enabled")
	}
	threshold := opts.BlobThresholdBytes
	if threshold <= 0 {
		threshold = defaultCoordBlobThresholdBytes
	}
	prefix, now := cleanPrefix(opts.Prefix), time.Now().UTC()
	report := CoordRebuildReport{Prefix: prefix, DataDir: opts.DataDir, DryRun: opts.DryRun}

	entriesByKey := make(map[string]coord.Entry)
	leases := make(map[string]coord.Lease)
	maxEpochs := make(map[string]int64)
	discoveredTenants := make(map[string]struct{})
	var rev uint64

	if !opts.IgnoreCoordSnapshots {
		snapItems, err := opts.Blobs.List(ctx, engine.S3SnapshotPrefix(prefix))
		if err != nil {
			return report, fmt.Errorf("coord rebuild: list snapshots: %w", err)
		}
		if bestSnap := pickLatestS3CoordSnapshot(snapItems); bestSnap != "" {
			raw, err := opts.Blobs.Get(ctx, bestSnap)
			if err != nil {
				return report, fmt.Errorf("coord rebuild: get snapshot %q: %w", bestSnap, err)
			}
			decoded, err := engine.DecodeSnapshot(raw)
			if err != nil {
				return report, fmt.Errorf("coord rebuild: decode snapshot %q: %w", bestSnap, err)
			}
			tenantsRoot := coordKVKey(path.Join(prefix, "tenants") + "/")
			for _, e := range decoded.Entries {
				entriesByKey[e.Key] = e
				rev = max(rev, e.Revision)
				if strings.HasPrefix(e.Key, tenantsRoot) {
					if tid, _, ok := strings.Cut(strings.TrimPrefix(e.Key, tenantsRoot), "/"); ok && tid != "" && ValidateTenantID(tid) == nil {
						discoveredTenants[tid] = struct{}{}
					}
				}
			}
			for ns, l := range decoded.Leases {
				leases[ns] = l
				maxEpochs[ns] = max(maxEpochs[ns], l.FenceEpoch)
			}
			for ns, ep := range decoded.MaxEpochs {
				maxEpochs[ns] = max(maxEpochs[ns], ep)
			}
			rev = max(rev, decoded.Revision)
			report.BaseCoordSnapshot = bestSnap
		}
	}

	putEntry := func(objKey string, data []byte, archiveKey string, srcRev uint64) error {
		val := data
		if int64(len(data)) > threshold {
			sum := sha256.Sum256(data)
			hashHex := hex.EncodeToString(sum[:])
			blobKey := archiveKey
			if blobKey == "" {
				blobKey = path.Join(prefix, "coord", "blobs", hashHex+".bin")
				if !opts.DryRun {
					if err := opts.Blobs.Put(ctx, blobKey, data); err != nil {
						return err
					}
				}
			}
			var err error
			if val, err = encodeBlobPointer(coordBlobPointer{BlobKey: blobKey, Size: int64(len(data)), SHA256: hashHex}); err != nil {
				return err
			}
		}
		rev = max(rev+1, srcRev)
		kvKey := coordKVKey(objKey)
		entriesByKey[kvKey] = coord.Entry{Key: kvKey, Value: val, Revision: rev, CreatedAt: now, UpdatedAt: now}
		return nil
	}

	foundIDs, err := discoverSubtreeIDs(ctx, opts.Blobs, path.Join(prefix, "tenants")+"/", func(id string) bool {
		return ValidateTenantID(id) == nil
	})
	if err != nil {
		return report, fmt.Errorf("coord rebuild: discover tenants: %w", err)
	}
	for _, id := range foundIDs {
		discoveredTenants[id] = struct{}{}
	}
	tenantIDs := make([]string, 0, len(discoveredTenants))
	for id := range discoveredTenants {
		tenantIDs = append(tenantIDs, id)
	}
	sort.Strings(tenantIDs)

	// Recover root control-plane archives (control/tenant-purges/*, control/tenant-generations/*, coordination/mode.json).
	rootArchPrefix := path.Join(prefix, controlArchivesDirName, rootControlArchivesSubdir) + "/"
	rootInfos, err := opts.Blobs.List(ctx, rootArchPrefix)
	if err != nil {
		return report, fmt.Errorf("coord rebuild: list root control archives: %w", err)
	}
	type ctrlArch struct {
		key     string
		rev     uint64
		deleted bool
	}
	latestRoot := make(map[string]ctrlArch)
	for _, info := range rootInfos {
		if relPath, aRev, del, ok := parseControlArchiveEntry(strings.TrimPrefix(info.Key, rootArchPrefix)); ok {
			if prev, exists := latestRoot[relPath]; !exists || aRev > prev.rev || (aRev == prev.rev && info.Key > prev.key) {
				latestRoot[relPath] = ctrlArch{key: info.Key, rev: aRev, deleted: del}
			}
		}
	}
	rootKeys := make([]string, 0, len(latestRoot))
	for relPath := range latestRoot {
		rootKeys = append(rootKeys, relPath)
	}
	sort.Strings(rootKeys)
	for _, relPath := range rootKeys {
		arch := latestRoot[relPath]
		objKey := path.Join(prefix, relPath)
		kvKey := coordKVKey(objKey)
		if baseEntry, ok := entriesByKey[kvKey]; ok && baseEntry.Revision > arch.rev {
			continue
		}
		if arch.deleted {
			rev = max(rev, arch.rev)
			delete(entriesByKey, kvKey)
			continue
		}
		raw, err := opts.Blobs.Get(ctx, arch.key)
		if errors.Is(err, ErrNotFound) {
			continue
		}
		if err != nil {
			return report, fmt.Errorf("coord rebuild: read root control archive %q: %w", arch.key, err)
		}
		if err := putEntry(objKey, raw, arch.key, arch.rev); err != nil {
			return report, err
		}
	}

	var recoveredTenants []string
	bumpedNamespaces := make(map[string]bool)
	for _, tenantID := range tenantIDs {
		if err := ctx.Err(); err != nil {
			return report, err
		}
		tenantRoot := path.Join(prefix, "tenants", tenantID)
		manifestInfos, err := opts.Blobs.List(ctx, tenantRoot+"/manifests/")
		if err != nil {
			return report, fmt.Errorf("coord rebuild: list manifests for %q: %w", tenantID, err)
		}
		ctrlInfos, err := opts.Blobs.List(ctx, tenantRoot+"/"+controlArchivesDirName+"/")
		if err != nil {
			return report, fmt.Errorf("coord rebuild: list control archives for %q: %w", tenantID, err)
		}
		latestCtrl := make(map[string]ctrlArch)
		ctrlPrefix := tenantRoot + "/" + controlArchivesDirName + "/"
		for _, info := range ctrlInfos {
			if rest, aRev, del, ok := parseControlArchiveEntry(strings.TrimPrefix(info.Key, ctrlPrefix)); ok {
				if prev, exists := latestCtrl[rest]; !exists || aRev > prev.rev || (aRev == prev.rev && info.Key > prev.key) {
					latestCtrl[rest] = ctrlArch{key: info.Key, rev: aRev, deleted: del}
				}
			}
		}

		// Apply non-manifest control archives & delete tombstones in deterministic order.
		ctrlKeys := make([]string, 0, len(latestCtrl))
		for rest := range latestCtrl {
			if rest != "manifest.parquet" {
				ctrlKeys = append(ctrlKeys, rest)
			}
		}
		sort.Strings(ctrlKeys)
		controlKeysLoaded := 0
		for _, rest := range ctrlKeys {
			arch := latestCtrl[rest]
			objKey := path.Join(tenantRoot, rest)
			kvKey := coordKVKey(objKey)
			if baseEntry, ok := entriesByKey[kvKey]; ok && baseEntry.Revision > arch.rev {
				continue
			}
			if arch.deleted {
				rev = max(rev, arch.rev)
				delete(entriesByKey, kvKey)
				continue
			}
			raw, err := opts.Blobs.Get(ctx, arch.key)
			if errors.Is(err, ErrNotFound) {
				continue
			}
			if err != nil {
				return report, fmt.Errorf("coord rebuild: read control archive %q: %w", arch.key, err)
			}
			if err := putEntry(objKey, raw, arch.key, arch.rev); err != nil {
				return report, err
			}
			controlKeysLoaded++
		}

		manifestObjKey := path.Join(tenantRoot, "manifest.parquet")
		manifestKVKey := coordKVKey(manifestObjKey)
		baseManifestEntry, hasBaseManifest := entriesByKey[manifestKVKey]
		var baseManifest Manifest
		hasDecodedBaseManifest := false
		if hasBaseManifest {
			baseBytes := baseManifestEntry.Value
			if ptr, isPtr, err := decodeBlobPointer(baseBytes); err == nil && isPtr && ptr.BlobKey != "" {
				raw, getErr := opts.Blobs.Get(ctx, ptr.BlobKey)
				if getErr != nil && !errors.Is(getErr, ErrNotFound) {
					return report, fmt.Errorf("coord rebuild: read spilled base manifest %q: %w", ptr.BlobKey, getErr)
				}
				if getErr == nil {
					baseBytes = raw
				}
			}
			if bm, err := decodeParquetManifest(ctx, baseBytes); err == nil {
				baseManifest, hasDecodedBaseManifest = bm, true
			}
		}

		manifestTombstoneRev := uint64(0)
		if mDel, ok := latestCtrl["manifest.parquet"]; ok && mDel.deleted {
			manifestTombstoneRev = mDel.rev
			rev = max(rev, mDel.rev)
		}
		type candidate struct {
			key      string
			data     []byte
			manifest Manifest
			rev      uint64
		}
		var candidates []candidate
		var maxObsEpoch int64
		if hasDecodedBaseManifest {
			maxObsEpoch = max(maxObsEpoch, baseManifest.WriterFenceEpoch)
		}
		skipped := 0
		for _, info := range manifestInfos {
			if !strings.HasSuffix(info.Key, ".parquet") {
				continue
			}
			raw, err := opts.Blobs.Get(ctx, info.Key)
			if errors.Is(err, ErrNotFound) {
				skipped++
				continue
			}
			if err != nil {
				return report, fmt.Errorf("coord rebuild: read manifest archive %q: %w", info.Key, err)
			}
			m, err := decodeParquetManifest(ctx, raw)
			if err != nil {
				skipped++
				continue
			}
			maxObsEpoch = max(maxObsEpoch, m.WriterFenceEpoch)
			candidates = append(candidates, candidate{key: info.Key, data: raw, manifest: m, rev: parseManifestArchiveRev(info.Key)})
		}
		sort.Slice(candidates, func(i, j int) bool {
			mi, mj := candidates[i].manifest, candidates[j].manifest
			if mi.Version != mj.Version {
				return mi.Version > mj.Version
			}
			if mi.WriterFenceEpoch != mj.WriterFenceEpoch {
				return mi.WriterFenceEpoch > mj.WriterFenceEpoch
			}
			if mi.SnapshotVersion != mj.SnapshotVersion {
				return mi.SnapshotVersion > mj.SnapshotVersion
			}
			if candidates[i].rev != candidates[j].rev {
				return candidates[i].rev > candidates[j].rev
			}
			if !mi.UpdatedAt.Equal(mj.UpdatedAt) {
				return mi.UpdatedAt.After(mj.UpdatedAt)
			}
			return candidates[i].key > candidates[j].key
		})

		existsCache := make(map[string]bool)
		var chosen *candidate
		for i := range candidates {
			if manifestTombstoneRev > 0 && candidates[i].rev < manifestTombstoneRev {
				skipped++
				continue
			}
			intact, err := manifestReferencesIntactOnDemand(ctx, opts.Blobs, candidates[i].manifest, existsCache)
			if err != nil {
				return report, fmt.Errorf("coord rebuild: verify manifest %q references: %w", candidates[i].key, err)
			}
			if intact {
				chosen = &candidates[i]
				break
			}
			skipped++
		}

		bumpDeletedTenantEpoch := func() {
			ns := coord.TenantLeaseNamespace(prefix, tenantID)
			obs := max(maxObsEpoch, maxEpochs[ns])
			if obs > 0 {
				newEpoch := obs + rebuildEpochSafetyMargin
				maxEpochs[ns] = newEpoch
				leases[ns] = coord.Lease{Namespace: ns, FenceEpoch: newEpoch, ExpiresAt: now.Add(-time.Nanosecond), UpdatedAt: now}
				bumpedNamespaces[ns] = true
			}
		}

		// Never roll back a newer base coordinator snapshot manifest with a lagging archive,
		// and never let an older delete tombstone erase a newer base snapshot entry.
		useBaseManifest := false
		if hasBaseManifest {
			if manifestTombstoneRev > 0 && manifestTombstoneRev >= baseManifestEntry.Revision && chosen == nil {
				delete(entriesByKey, manifestKVKey)
				bumpDeletedTenantEpoch()
				continue
			}
			if chosen == nil {
				useBaseManifest = true
			} else if hasDecodedBaseManifest &&
				(baseManifest.Version > chosen.manifest.Version ||
					(baseManifest.Version == chosen.manifest.Version && baseManifestEntry.Revision > chosen.rev)) {
				intact, err := manifestReferencesIntactOnDemand(ctx, opts.Blobs, baseManifest, existsCache)
				if err != nil {
					return report, fmt.Errorf("coord rebuild: verify base manifest for %q: %w", tenantID, err)
				}
				if intact {
					useBaseManifest = true
				}
			}
		} else if chosen == nil {
			bumpDeletedTenantEpoch()
			continue
		}

		var chosenVersion int64
		var summary CoordRebuildTenantSummary
		if useBaseManifest {
			chosenVersion = baseManifest.Version
			summary = CoordRebuildTenantSummary{
				TenantID: tenantID, Version: baseManifest.Version,
				ManifestArchive: report.BaseCoordSnapshot, ControlKeysLoaded: controlKeysLoaded, SkippedInvalid: skipped,
			}
		} else {
			if err := putEntry(manifestObjKey, chosen.data, chosen.key, chosen.rev); err != nil {
				return report, err
			}
			chosenVersion = chosen.manifest.Version
			summary = CoordRebuildTenantSummary{
				TenantID: tenantID, Version: chosen.manifest.Version,
				ManifestArchive: chosen.key, ControlKeysLoaded: controlKeysLoaded, SkippedInvalid: skipped,
			}
		}

		// Only fall back to legacy versioned index catalogs if control-archives has no authoritative
		// put/delete record and no snapshot already populated indexes/catalog.parquet (Bug #23A).
		catObjKey := path.Join(tenantRoot, "indexes", "catalog.parquet")
		_, hasCtrlCat := latestCtrl["indexes/catalog.parquet"]
		_, hasBaseCat := entriesByKey[coordKVKey(catObjKey)]
		if !hasCtrlCat && !hasBaseCat {
			verInfos, err := opts.Blobs.List(ctx, tenantRoot+"/indexes/parquet/versions/")
			if err != nil {
				return report, fmt.Errorf("coord rebuild: list index catalog versions for %q: %w", tenantID, err)
			}
			if len(verInfos) > 0 {
				if catKey := pickBestVersionCatalog(verInfos, tenantRoot+"/indexes/parquet/versions/v", chosenVersion); catKey != "" {
					rawCat, err := opts.Blobs.Get(ctx, catKey)
					if err != nil && !errors.Is(err, ErrNotFound) {
						return report, fmt.Errorf("coord rebuild: read index catalog %q: %w", catKey, err)
					}
					if err == nil {
						if err := putEntry(catObjKey, rawCat, catKey, 0); err != nil {
							return report, err
						}
						summary.CatalogRestored = catKey
					}
				}
			}
		}

		// Restore latest metadata snapshot unless superseded by a newer delete tombstone or base snapshot (Bug #23B).
		metaInfos, err := opts.Blobs.List(ctx, tenantRoot+"/metadata-snapshots/")
		if err != nil {
			return report, fmt.Errorf("coord rebuild: list metadata snapshots for %q: %w", tenantID, err)
		}
		if len(metaInfos) > 0 {
			sort.Slice(metaInfos, func(i, j int) bool { return metaInfos[i].Key > metaInfos[j].Key })
			metaObjKey := path.Join(tenantRoot, "metadata.parquet")
			minMetaRev := uint64(0)
			if base, ok := entriesByKey[coordKVKey(metaObjKey)]; ok {
				minMetaRev = base.Revision
			}
			if md, ok := latestCtrl["metadata.parquet"]; ok && md.deleted {
				rev = max(rev, md.rev)
				if md.rev > minMetaRev {
					minMetaRev = md.rev
				}
			}
			for _, mi := range metaInfos {
				if !strings.HasSuffix(mi.Key, ".parquet") {
					continue
				}
				metaRev := parseLeadingUint64(path.Base(mi.Key))
				if minMetaRev > 0 && metaRev <= minMetaRev {
					continue
				}
				rawMeta, err := opts.Blobs.Get(ctx, mi.Key)
				if errors.Is(err, ErrNotFound) {
					continue
				}
				if err != nil {
					return report, fmt.Errorf("coord rebuild: read metadata snapshot %q: %w", mi.Key, err)
				}
				if _, err := decodeParquetTenantMetadata(ctx, rawMeta); err == nil {
					if err := putEntry(metaObjKey, rawMeta, mi.Key, metaRev); err != nil {
						return report, err
					}
					summary.MetadataRestored = mi.Key
					break
				}
			}
		}

		ns := coord.TenantLeaseNamespace(prefix, tenantID)
		maxObsEpoch = max(maxObsEpoch, maxEpochs[ns])
		newEpoch := maxObsEpoch + rebuildEpochSafetyMargin
		maxEpochs[ns] = newEpoch
		leases[ns] = coord.Lease{Namespace: ns, FenceEpoch: newEpoch, ExpiresAt: now.Add(-time.Nanosecond), UpdatedAt: now}
		bumpedNamespaces[ns] = true
		summary.ObservedMaxEpoch, summary.NewFenceEpoch = maxObsEpoch, newEpoch
		recoveredTenants = append(recoveredTenants, tenantID)
		report.Tenants = append(report.Tenants, summary)
	}

	// Recover archived object-WAL checkpoints AND bump WALLeaseNamespace epochs above
	// any pre-DR segment epochs so post-DR writers never get shadowed as zombies (Bug #23B).
	writersPrefix := path.Join(prefix, "wal", "writers") + "/"
	streams, err := discoverSubtreeIDs(ctx, opts.Blobs, writersPrefix, func(id string) bool { return id != "" })
	if err != nil {
		return report, fmt.Errorf("coord rebuild: discover WAL streams: %w", err)
	}
	for _, streamID := range streams {
		streamRoot := path.Join(prefix, "wal", "writers", streamID)
		var maxObsWALEpoch int64
		segs, err := opts.Blobs.List(ctx, streamRoot+"/segments/")
		if err != nil {
			return report, fmt.Errorf("coord rebuild: list WAL segments for %q: %w", streamID, err)
		}
		for _, seg := range segs {
			if ep, _, _, ok := parseObjectWALSegmentName(path.Base(seg.Key)); ok && ep > maxObsWALEpoch {
				maxObsWALEpoch = ep
			}
		}
		walNS := coord.WALLeaseNamespace(prefix, streamID)
		if maxObsWALEpoch > 0 || maxEpochs[walNS] > 0 {
			newEpoch := max(maxObsWALEpoch, maxEpochs[walNS]) + rebuildEpochSafetyMargin
			maxEpochs[walNS] = newEpoch
			leases[walNS] = coord.Lease{Namespace: walNS, FenceEpoch: newEpoch, ExpiresAt: now.Add(-time.Nanosecond), UpdatedAt: now}
			bumpedNamespaces[walNS] = true
		}

		ckpts, err := opts.Blobs.List(ctx, streamRoot+"/checkpoints/")
		if err != nil {
			return report, fmt.Errorf("coord rebuild: list WAL checkpoints for %q: %w", streamID, err)
		}
		if len(ckpts) == 0 {
			continue
		}
		var bestKey string
		var bestRev uint64
		var bestDel bool
		for _, info := range ckpts {
			if aRev, del, ok := parseWALCheckpointArchive(path.Base(info.Key)); ok {
				if bestKey == "" || aRev > bestRev || (aRev == bestRev && info.Key > bestKey) {
					bestKey, bestRev, bestDel = info.Key, aRev, del
				}
			}
		}
		if bestKey == "" {
			continue
		}
		objKey := path.Join(streamRoot, ingestWALCheckpointObject)
		kvKey := coordKVKey(objKey)
		if baseEntry, ok := entriesByKey[kvKey]; ok && baseEntry.Revision > bestRev {
			continue
		}
		if bestDel {
			rev = max(rev, bestRev)
			delete(entriesByKey, kvKey)
			continue
		}
		raw, err := opts.Blobs.Get(ctx, bestKey)
		if errors.Is(err, ErrNotFound) {
			continue
		}
		if err != nil {
			return report, fmt.Errorf("coord rebuild: read WAL checkpoint %q: %w", bestKey, err)
		}
		if err := putEntry(objKey, raw, bestKey, bestRev); err != nil {
			return report, err
		}
		report.WALCheckpointsLoaded++
	}

	regObjKey := path.Join(prefix, "tenants", "_registry.parquet")
	if len(recoveredTenants) > 0 {
		sort.Strings(recoveredTenants)
		regBytes, err := marshalParquetTenantRegistry(ctx, tenantRegistry{TenantIDs: recoveredTenants, UpdatedAt: now.Format(time.RFC3339Nano)})
		if err != nil {
			return report, err
		}
		if err := putEntry(regObjKey, regBytes, "", 0); err != nil {
			return report, err
		}
	} else {
		delete(entriesByKey, coordKVKey(regObjKey))
	}
	remainingNS := make(map[string]struct{}, len(leases)+len(maxEpochs))
	for ns := range leases {
		if !bumpedNamespaces[ns] {
			remainingNS[ns] = struct{}{}
		}
	}
	for ns := range maxEpochs {
		if !bumpedNamespaces[ns] {
			remainingNS[ns] = struct{}{}
		}
	}
	for ns := range remainingNS {
		bumped := max(leases[ns].FenceEpoch, maxEpochs[ns]) + rebuildEpochSafetyMargin
		maxEpochs[ns] = bumped
		leases[ns] = coord.Lease{Namespace: ns, FenceEpoch: bumped, ExpiresAt: now.Add(-time.Nanosecond), UpdatedAt: now}
	}

	finalEntries := make([]coord.Entry, 0, len(entriesByKey))
	for _, e := range entriesByKey {
		finalEntries = append(finalEntries, e)
	}
	sort.Slice(finalEntries, func(i, j int) bool { return finalEntries[i].Key < finalEntries[j].Key })
	report.RebuiltRevision = max(rev, uint64(len(finalEntries)))
	report.TotalRecoveredEntries = len(finalEntries)
	report.CompletedAt = time.Now().UTC()
	if opts.DryRun {
		return report, nil
	}

	snapBytes, err := engine.BuildSnapshotBytes(report.RebuiltRevision, finalEntries, leases, maxEpochs, now)
	if err != nil {
		return report, err
	}
	if err := os.MkdirAll(opts.DataDir, 0o755); err != nil {
		return report, err
	}
	// Write & fsync both the standalone engine snapshot and the Raft bootstrap
	// snapshot/hardstate (removing any obsolete raft.wal) BEFORE deleting obsolete
	// standalone WAL/snapshot files so disk-full failures never wipe DataDir
	// irreversibly and both standalone and 3-node Raft clusters boot cleanly.
	newSnapName := fmt.Sprintf("snapshot.%020d.snap.gz", report.RebuiltRevision)
	if err := engine.WriteLocalSnapshotFile(opts.DataDir, report.RebuiltRevision, snapBytes); err != nil {
		return report, err
	}
	if err := coordraft.WriteBootstrapSnapshot(opts.DataDir, 1, max(uint64(1), report.RebuiltRevision), snapBytes); err != nil {
		return report, err
	}
	files, err := os.ReadDir(opts.DataDir)
	if err != nil {
		return report, err
	}
	for _, de := range files {
		name := de.Name()
		if !de.IsDir() && name != newSnapName && ((strings.HasPrefix(name, "wal.") && strings.HasSuffix(name, ".log")) ||
			(strings.HasPrefix(name, "snapshot.") && strings.HasSuffix(name, ".snap.gz"))) {
			if err := os.Remove(filepath.Join(opts.DataDir, name)); err != nil && !os.IsNotExist(err) {
				return report, fmt.Errorf("coord rebuild: remove obsolete file %q: %w", name, err)
			}
		}
	}
	_ = RetireCoordOwner(ctx, opts.Blobs, prefix)
	return report, nil
}

func discoverSubtreeIDs(ctx context.Context, blobs ObjectStore, rootPrefix string, accept func(string) bool) ([]string, error) {
	var ids []string
	seen := make(map[string]struct{})
	for cursor := ""; ; {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		items, next, err := listObjectPage(ctx, blobs, rootPrefix, cursor, 1)
		if err != nil || len(items) == 0 {
			return ids, err
		}
		key := items[0].Key
		if id, _, hasSlash := strings.Cut(strings.TrimPrefix(key, rootPrefix), "/"); hasSlash && id != "" {
			if accept == nil || accept(id) {
				if _, dup := seen[id]; !dup {
					seen[id] = struct{}{}
					ids = append(ids, id)
				}
			}
			if jump := rootPrefix + id + utf8MaxSkipSuffix; jump > key {
				cursor = jump
				continue
			}
		}
		if next == "" {
			break
		}
		cursor = next
	}
	sort.Strings(ids)
	return ids, nil
}

func manifestReferencesIntactOnDemand(ctx context.Context, blobs ObjectStore, m Manifest, cache map[string]bool) (bool, error) {
	check := func(k string) (bool, error) {
		if k == "" {
			return true, nil
		}
		if ok, cached := cache[k]; cached {
			return ok, nil
		}
		exists, err := objectExists(ctx, blobs, k)
		if err != nil {
			// Never negative-cache transient S3/network errors!
			return false, err
		}
		cache[k] = exists
		return exists, nil
	}
	for _, k := range []string{m.SnapshotKey, m.SnapshotCatalogKey} {
		ok, err := check(k)
		if err != nil || !ok {
			return false, err
		}
	}
	for _, k := range m.CommitKeys {
		ok, err := check(k)
		if err != nil || !ok {
			return false, err
		}
	}
	for _, seg := range m.CommitSegments {
		ok, err := check(seg.Key)
		if err != nil || !ok {
			return false, err
		}
	}
	return true, nil
}

func parseLeadingUint64(name string) uint64 {
	left, _, ok := strings.Cut(name, "-")
	if !ok {
		return 0
	}
	n, _ := strconv.ParseUint(left, 10, 64)
	return n
}

func parseManifestArchiveRev(key string) uint64 {
	for _, p := range strings.Split(path.Base(key), "-") {
		if strings.HasPrefix(p, "r") {
			if rev, err := strconv.ParseUint(p[1:], 10, 64); err == nil {
				return rev
			}
		}
	}
	return 0
}

func pickBestVersionCatalog(verInfos []ObjectInfo, verPrefix string, maxVersion int64) string {
	var bestVer int64 = -1
	var bestKey string
	for _, info := range verInfos {
		if !strings.HasPrefix(info.Key, verPrefix) {
			continue
		}
		verStr, filePart, ok := strings.Cut(strings.TrimPrefix(info.Key, verPrefix), "/")
		if !ok || (filePart != "catalog.parquet" && !(strings.HasPrefix(filePart, "catalogs/") && strings.HasSuffix(filePart, ".parquet"))) {
			continue
		}
		if ver, err := strconv.ParseInt(verStr, 10, 64); err == nil && ver >= 0 && ver <= maxVersion && (ver > bestVer || (ver == bestVer && info.Key > bestKey)) {
			bestVer, bestKey = ver, info.Key
		}
	}
	return bestKey
}

func pickLatestS3CoordSnapshot(items []ObjectInfo) string {
	var bestKey string
	var bestRev uint64
	for _, item := range items {
		base := path.Base(item.Key)
		if !strings.HasSuffix(base, ".snap.gz") {
			continue
		}
		revStr, _, _ := strings.Cut(strings.TrimSuffix(base, ".snap.gz"), "-")
		if rev, err := strconv.ParseUint(revStr, 10, 64); err == nil && (bestKey == "" || rev > bestRev || (rev == bestRev && item.Key > bestKey)) {
			bestKey, bestRev = item.Key, rev
		}
	}
	return bestKey
}
