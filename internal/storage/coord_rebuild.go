package storage

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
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
	"github.com/SamuelSupe/graphdb/v3/internal/storage/identity"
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
	EpochSafetyMargin    int64
}

type CoordRebuildTenantSummary struct {
	headCommitID           string
	dataHash               string
	TenantID               string    `json:"tenant_id"`
	Version                int64     `json:"version"`
	UpdatedAt              time.Time `json:"updated_at,omitempty"`
	ManifestArchive        string    `json:"manifest_archive"`
	CatalogRestored        string    `json:"catalog_restored,omitempty"`
	MetadataRestored       string    `json:"metadata_restored,omitempty"`
	ControlKeysLoaded      int       `json:"control_keys_loaded,omitempty"`
	ObservedMaxEpoch       int64     `json:"observed_max_epoch"`
	NewFenceEpoch          int64     `json:"new_fence_epoch"`
	SkippedInvalid         int       `json:"skipped_invalid_manifests,omitempty"`
	SkippedInvalidMetadata int       `json:"skipped_invalid_metadata,omitempty"`
}

type CoordRebuildReport struct {
	walDigests            map[string][sha256.Size]byte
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
	if !opts.DryRun {
		if err := os.MkdirAll(opts.DataDir, 0o755); err != nil {
			return CoordRebuildReport{}, err
		}
		dirLock, err := coord.AcquireDirLock(filepath.Join(opts.DataDir, "LOCK"))
		if err != nil {
			return CoordRebuildReport{}, fmt.Errorf("coord rebuild: %w", err)
		}
		defer func() { _ = dirLock.Close() }()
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
	dryRunSpilled := make(map[string][]byte)
	var rev uint64
	var baseSnapshotRev uint64

	if !opts.IgnoreCoordSnapshots {
		snapItems, err := opts.Blobs.List(ctx, engine.S3SnapshotPrefix(prefix))
		if err != nil {
			return report, fmt.Errorf("coord rebuild: list snapshots: %w", err)
		}
		snapItems = directArchiveChildren(snapItems, engine.S3SnapshotPrefix(prefix))
		if bestSnap := pickLatestS3CoordSnapshot(snapItems); bestSnap != "" {
			raw, err := opts.Blobs.Get(ctx, bestSnap)
			if err != nil {
				return report, fmt.Errorf("coord rebuild: get snapshot %q: %w", bestSnap, err)
			}
			decoded, err := decodeCoordSnapshotAt(bestSnap, raw)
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
			baseSnapshotRev = decoded.Revision
			report.BaseCoordSnapshot = bestSnap
		}
	}

	resolveEntryValue := func(entry coord.Entry) ([]byte, error) {
		ptr, spilled, err := decodeBlobPointer(entry.Value)
		if err != nil || !spilled {
			return entry.Value, err
		}
		if local, ok := dryRunSpilled[ptr.BlobKey]; ok {
			return local, nil
		}
		return readCoordBlob(ctx, opts.Blobs, ptr)
	}

	putEntry := func(objKey string, data []byte, srcRev uint64) error {
		if srcRev > coord.MaxDurableRevision || (srcRev == 0 && rev >= coord.MaxDurableRevision) {
			return fmt.Errorf("coord rebuild: durable revision exhausted writing %q", objKey)
		}
		val := data
		if int64(len(data)) > threshold {
			sum := sha256.Sum256(data)
			hashHex := hex.EncodeToString(sum[:])
			var nonce [8]byte
			_, _ = rand.Read(nonce[:])
			// Always spill oversized entries to GC-tracked coord/blobs/ (or
			// timestamped WAL checkpoint blobs), NEVER reusing archive keys
			// which control-archive GC prunes independently (P0-R7-8).
			rel := objKey
			if prefix != "" && strings.HasPrefix(objKey, prefix+"/") {
				rel = strings.TrimPrefix(objKey, prefix+"/")
			}
			blobKey := path.Join(prefix, "coord", "blobs", hashHex+"-"+hex.EncodeToString(nonce[:])+".bin")
			if strings.HasPrefix(rel, "wal/writers/") && strings.HasSuffix(rel, "/"+ingestWALCheckpointObject) {
				blobKey = path.Join(path.Dir(objKey), "checkpoints", fmt.Sprintf("%020d-%s-%s.wal", time.Now().UTC().UnixNano(), hashHex[:16], hex.EncodeToString(nonce[:4])))
			}
			if opts.DryRun {
				dryRunSpilled[blobKey] = append([]byte(nil), data...)
			} else {
				if err := opts.Blobs.Put(ctx, blobKey, data); err != nil {
					return err
				}
			}
			var err error
			if val, err = encodeBlobPointer(coordBlobPointer{BlobKey: blobKey, Size: int64(len(data)), SHA256: hashHex}); err != nil {
				return err
			}
		}
		var entryRev uint64
		if srcRev > 0 {
			entryRev = srcRev
			if srcRev > rev {
				rev = srcRev
			}
		} else {
			rev++
			entryRev = rev
		}
		kvKey := coordKVKey(objKey)
		entriesByKey[kvKey] = coord.Entry{Key: kvKey, Value: val, Revision: entryRev, CreatedAt: now, UpdatedAt: now}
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

	// Recover root control-plane archives (control/tenant-purges/*, control/tenant-generations/*, coordination/mode.json)
	// BEFORE finalizing tenantIDs so cleanly purged tenants with empty S3 subtrees are
	// discovered from their root purge tombstones and receive FenceEpoch bumps (P1-R7-12).
	rootArchPrefix := path.Join(prefix, controlArchivesDirName, rootControlArchivesSubdir) + "/"
	rootInfos, err := opts.Blobs.List(ctx, rootArchPrefix)
	if err != nil {
		return report, fmt.Errorf("coord rebuild: list root control archives: %w", err)
	}
	latestRoot := make(map[string]archivedControl)
	for _, info := range rootInfos {
		if relPath, aRev, del, ok := parseControlArchiveEntry(strings.TrimPrefix(info.Key, rootArchPrefix)); ok {
			// Never replay control archives at or below baseSnapshotRev: keys deleted
			// before baseSnapshotRev are already absent from the base snapshot and
			// replaying older puts would resurrect zombie keys (Bug #187).
			if baseSnapshotRev > 0 && aRev <= baseSnapshotRev {
				continue
			}
			latestRoot[relPath] = latestRoot[relPath].merge(archivedControl{key: info.Key, rev: aRev, deleted: del})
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
		if baseEntry, ok := entriesByKey[kvKey]; ok && (baseEntry.Revision > arch.rev || (!arch.deleted && baseEntry.Revision == arch.rev)) {
			continue
		}
		raw, err := arch.read(ctx, opts.Blobs, objKey)
		if err != nil {
			return report, err
		}
		if arch.deleted {
			rev = max(rev, arch.rev)
			delete(entriesByKey, kvKey)
			continue
		}
		if err := putEntry(objKey, raw, arch.rev); err != nil {
			return report, err
		}
	}

	purgesKVPrefix := coordKVKey(path.Join(prefix, "control", "tenant-purges") + "/")
	purges := make(map[string]TenantMetadata)
	for k, e := range entriesByKey {
		if !strings.HasPrefix(k, purgesKVPrefix) {
			continue
		}
		raw, err := resolveEntryValue(e)
		if err != nil {
			return report, fmt.Errorf("coord rebuild: read purge state %q: %w", k, err)
		}
		pm, err := decodeParquetTenantMetadata(ctx, raw)
		if err != nil {
			return report, fmt.Errorf("coord rebuild: decode purge state %q: %w", k, err)
		}
		if ValidateTenantID(pm.TenantID) != nil || k != purgesKVPrefix+identity.ObjectSegment(pm.TenantID)+".parquet" {
			return report, fmt.Errorf("coord rebuild: inconsistent purge state %q for tenant %q", k, pm.TenantID)
		}
		discoveredTenants[pm.TenantID] = struct{}{}
		purges[pm.TenantID] = pm
	}

	bundledByTenant := make(map[string]map[string]archivedControl)
	bundlePrefix := path.Join(prefix, controlArchivesDirName, controlArchiveBundlesSubdir) + "/"
	bundleItems, err := opts.Blobs.List(ctx, bundlePrefix)
	if err != nil {
		return report, fmt.Errorf("coord rebuild: list control archive bundles: %w", err)
	}
	sort.Slice(bundleItems, func(i, j int) bool { return bundleItems[i].Key < bundleItems[j].Key })
	tenantsObjPrefix := path.Join(prefix, "tenants") + "/"
	for _, bInfo := range bundleItems {
		maxRev, ok := parseControlArchiveBundleMaxRev(strings.TrimPrefix(bInfo.Key, bundlePrefix))
		if !ok {
			continue
		}
		rawBundle, bErr := opts.Blobs.Get(ctx, bInfo.Key)
		if errors.Is(bErr, ErrNotFound) {
			// Concurrently GC'd archive bundle: skip gracefully like individual archives.
			continue
		}
		if bErr != nil {
			return report, fmt.Errorf("coord rebuild: read control archive bundle %q: %w", bInfo.Key, bErr)
		}
		entries, decErr := decodeNamedControlBundle(rawBundle, maxRev)
		if decErr != nil {
			return report, fmt.Errorf("coord rebuild: decode control archive bundle %q: %w", bInfo.Key, decErr)
		}
		for _, ent := range entries {
			if baseSnapshotRev > 0 && ent.Rev <= baseSnapshotRev {
				continue
			}
			if !strings.HasPrefix(ent.ObjectKey, tenantsObjPrefix) {
				continue
			}
			tid, rest, ok := strings.Cut(strings.TrimPrefix(ent.ObjectKey, tenantsObjPrefix), "/")
			if !ok || tid == "" || rest == "" || ValidateTenantID(tid) != nil {
				continue
			}
			discoveredTenants[tid] = struct{}{}
			byRest := bundledByTenant[tid]
			if byRest == nil {
				byRest = make(map[string]archivedControl)
				bundledByTenant[tid] = byRest
			}
			byRest[rest] = byRest[rest].merge(archivedControl{rev: ent.Rev, deleted: ent.Deleted, data: ent.Data})
		}
	}

	tenantIDs := make([]string, 0, len(discoveredTenants))
	for id := range discoveredTenants {
		tenantIDs = append(tenantIDs, id)
	}
	sort.Strings(tenantIDs)

	var recoveredTenants []string
	bumpedNamespaces := make(map[string]bool)
	epochMargin := opts.EpochSafetyMargin
	if epochMargin <= 0 {
		epochMargin = rebuildEpochSafetyMargin
	}
	advanceRecoveryEpoch := func(ns string, observed int64) error {
		bumped, err := coord.AdvanceEpoch(max(observed, leases[ns].FenceEpoch, maxEpochs[ns]), epochMargin)
		if err != nil {
			return fmt.Errorf("coord rebuild: advance %q: %w", ns, err)
		}
		if bumped == math.MaxInt64 {
			return fmt.Errorf("coord rebuild: no writer epoch remains for %q", ns)
		}
		maxEpochs[ns] = bumped
		leases[ns] = coord.Lease{Namespace: ns, FenceEpoch: bumped, ExpiresAt: now.Add(-time.Nanosecond), UpdatedAt: now}
		bumpedNamespaces[ns] = true
		return nil
	}
	for _, tenantID := range tenantIDs {
		if err := ctx.Err(); err != nil {
			return report, err
		}
		tenantRoot := path.Join(prefix, "tenants", tenantID)
		tenantKVPrefix := coordKVKey(tenantRoot) + "/"

		// Inspect authoritative root purge tombstone restored from control-archives/_root/
		// BEFORE overlaying per-tenant archives. Only when a purge tombstone exists
		// (phase="running"|"complete"|"cleared") do we evict pre-purge generation-1 keys
		// (Revision <= purgeRev) from an older base coordinator snapshot so purged tenants
		// can never be resurrected and gen-1 keys can never leak into a recreated/restored
		// tenant. (Do NOT use tenant-generations rev alone without a purge tombstone,
		// since normal non-purge generation writes do not invalidate live tenant keys.)
		purgeObjKey := path.Join(prefix, "control", "tenant-purges", identity.ObjectSegment(tenantID)+".parquet")
		var (
			purgeWatermarkRev uint64
			purgePhase        string
			purgeRev          uint64
			purgeFenceEpoch   int64
		)
		if pe, ok := entriesByKey[coordKVKey(purgeObjKey)]; ok {
			purgeRev = pe.Revision
			pm := purges[tenantID]
			purgePhase, _ = tenantPurgeState(pm, true)
			purgeFenceEpoch = tenantPurgeFenceEpoch(pm)
			if purgePhase == tenantPurgePhaseComplete || purgePhase == tenantPurgePhaseCleared || purgePhase == tenantPurgePhaseRunning {
				purgeWatermarkRev = purgeRev
			}
		}

		// Record observed epoch from any base-snapshot manifest BEFORE evicting
		// pre-purge base-snapshot keys so deleted-tenant epoch bumping still honors it.
		var maxObsEpoch int64 = purgeFenceEpoch
		manifestObjKey := path.Join(tenantRoot, "manifest.parquet")
		manifestKVKey := coordKVKey(manifestObjKey)
		baseManifestEntry, hasBaseManifest := entriesByKey[manifestKVKey]
		var baseManifest Manifest
		var hasDecodedBaseManifest bool
		if hasBaseManifest {
			raw, err := resolveEntryValue(baseManifestEntry)
			if err != nil && baseManifestEntry.Revision > purgeWatermarkRev {
				return report, fmt.Errorf("coord rebuild: read spilled base manifest for %q: %w", tenantID, err)
			}
			if err == nil {
				m, decodeErr := decodeParquetManifest(ctx, raw)
				if decodeErr == nil && m.TenantID == tenantID {
					baseManifest, hasDecodedBaseManifest = m, true
					maxObsEpoch = max(maxObsEpoch, m.WriterFenceEpoch)
				}
			}
		}
		if purgeWatermarkRev > 0 {
			for k, e := range entriesByKey {
				if strings.HasPrefix(k, tenantKVPrefix) && e.Revision <= purgeWatermarkRev {
					delete(entriesByKey, k)
				}
			}
		}

		manifestInfos, err := opts.Blobs.List(ctx, tenantRoot+"/manifests/")
		if err != nil {
			return report, fmt.Errorf("coord rebuild: list manifests for %q: %w", tenantID, err)
		}
		ctrlInfos, err := opts.Blobs.List(ctx, tenantRoot+"/"+controlArchivesDirName+"/")
		if err != nil {
			return report, fmt.Errorf("coord rebuild: list control archives for %q: %w", tenantID, err)
		}
		latestCtrl := make(map[string]archivedControl)
		ctrlPrefix := tenantRoot + "/" + controlArchivesDirName + "/"
		for _, info := range ctrlInfos {
			if rest, aRev, del, ok := parseControlArchiveEntry(strings.TrimPrefix(info.Key, ctrlPrefix)); ok {
				if baseSnapshotRev > 0 && aRev <= baseSnapshotRev {
					continue
				}
				if purgeWatermarkRev > 0 && aRev <= purgeWatermarkRev {
					continue
				}
				latestCtrl[rest] = latestCtrl[rest].merge(archivedControl{key: info.Key, rev: aRev, deleted: del})
			}
		}

		for rest, bEnt := range bundledByTenant[tenantID] {
			if purgeWatermarkRev > 0 && bEnt.rev <= purgeWatermarkRev {
				continue
			}
			latestCtrl[rest] = latestCtrl[rest].merge(bEnt)
		}

		manifestTombstoneRev := uint64(0)
		if mDel, ok := latestCtrl["manifest.parquet"]; ok {
			if !mDel.deleted {
				return report, fmt.Errorf("coord rebuild: unexpected inline manifest for tenant %q", tenantID)
			}
			if _, err := mDel.read(ctx, opts.Blobs, manifestObjKey); err != nil {
				return report, err
			}
			manifestTombstoneRev = mDel.rev
			rev = max(rev, mDel.rev)
		}
		if (purgePhase == tenantPurgePhaseComplete || purgePhase == tenantPurgePhaseRunning) && purgeRev > manifestTombstoneRev {
			manifestTombstoneRev = purgeRev
		}
		if hasBaseManifest && baseManifestEntry.Revision <= max(manifestTombstoneRev, purgeWatermarkRev) {
			hasBaseManifest = false
			delete(entriesByKey, manifestKVKey)
		}
		existsCache := make(map[string]bool)
		manifestInfos = directArchiveChildren(manifestInfos, tenantRoot+"/manifests/")
		archives, err := selectRecoveryManifest(ctx, opts.Blobs, tenantID, manifestInfos,
			max(baseSnapshotRev, manifestTombstoneRev, purgeWatermarkRev), existsCache)
		if err != nil {
			return report, err
		}
		chosen, skipped := archives.best, archives.skipped
		rev = max(rev, archives.observedRevision)
		maxObsEpoch = max(maxObsEpoch, archives.observedEpoch)

		// Catalogs are derived from a particular graph history. Neither an
		// old control PUT nor an unnumbered catalog at the same graph version
		// identifies the data selected after deletion or rollback.
		if hasBaseManifest && hasDecodedBaseManifest {
			archives.indexHistory.prepend(baseManifestEntry.Revision, baseManifest.Version)
		}
		indexReset := max(manifestTombstoneRev, purgeWatermarkRev, archives.indexHistory.resetRevision)
		if indexReset > 0 {
			for _, rest := range []string{"indexes/catalog.parquet", "extensions/v1.1/reverse-index/catalog.json"} {
				key := coordKVKey(path.Join(tenantRoot, rest))
				if entry, ok := entriesByKey[key]; ok && entry.Revision <= indexReset {
					delete(entriesByKey, key)
				}
				if arch, ok := latestCtrl[rest]; ok && arch.rev <= indexReset {
					delete(latestCtrl, rest)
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
			if baseEntry, ok := entriesByKey[kvKey]; ok && (baseEntry.Revision > arch.rev || (!arch.deleted && baseEntry.Revision == arch.rev)) {
				continue
			}
			raw, err := arch.read(ctx, opts.Blobs, objKey)
			if err != nil {
				return report, err
			}
			if arch.deleted {
				rev = max(rev, arch.rev)
				delete(entriesByKey, kvKey)
				continue
			}
			if err := putEntry(objKey, raw, arch.rev); err != nil {
				return report, err
			}
			controlKeysLoaded++
		}

		bumpDeletedTenantEpoch := func() error {
			ns := coord.TenantLeaseNamespace(prefix, tenantID)
			obs := max(maxObsEpoch, maxEpochs[ns])
			if obs == 0 {
				return nil
			}
			return advanceRecoveryEpoch(ns, obs)
		}

		evictAllTenantEntries := func() {
			for k := range entriesByKey {
				if strings.HasPrefix(k, tenantKVPrefix) {
					delete(entriesByKey, k)
				}
			}
		}

		// An intact archive beyond the snapshot supersedes its manifest even
		// if a restore or recreation lowered the graph version.
		useBaseManifest := chosen == nil && hasBaseManifest
		if useBaseManifest {
			if !hasDecodedBaseManifest {
				return report, fmt.Errorf("coord rebuild: no readable manifest for tenant %q at revision %d", tenantID, baseManifestEntry.Revision)
			}
			intact, err := manifestReferencesIntactOnDemand(ctx, opts.Blobs, baseManifest, existsCache)
			if err != nil {
				return report, fmt.Errorf("coord rebuild: verify base manifest for %q: %w", tenantID, err)
			}
			if !intact {
				evictAllTenantEntries()
				if err := bumpDeletedTenantEpoch(); err != nil {
					return report, err
				}
				continue
			}
		} else if chosen == nil {
			if purgePhase == tenantPurgePhaseComplete || manifestTombstoneRev > 0 {
				evictAllTenantEntries()
			}
			if err := bumpDeletedTenantEpoch(); err != nil {
				return report, err
			}
			continue
		}

		var chosenVersion int64
		var summary CoordRebuildTenantSummary
		if useBaseManifest {
			chosenVersion = baseManifest.Version
			summary = CoordRebuildTenantSummary{
				TenantID: tenantID, Version: baseManifest.Version, UpdatedAt: baseManifest.UpdatedAt,
				headCommitID: baseManifest.HeadCommitID, dataHash: baseManifest.DataHash,
				ManifestArchive: report.BaseCoordSnapshot, ControlKeysLoaded: controlKeysLoaded, SkippedInvalid: skipped,
			}
		} else {
			if err := putEntry(manifestObjKey, chosen.data, chosen.rev); err != nil {
				return report, err
			}
			chosenVersion = chosen.manifest.Version
			summary = CoordRebuildTenantSummary{
				TenantID: tenantID, Version: chosen.manifest.Version, UpdatedAt: chosen.manifest.UpdatedAt,
				headCommitID: chosen.manifest.HeadCommitID, dataHash: chosen.manifest.DataHash,
				ManifestArchive: chosen.key, ControlKeysLoaded: controlKeysLoaded, SkippedInvalid: skipped,
			}
		}

		// Only fall back to legacy versioned index catalogs if control-archives has no authoritative
		// put/delete record and no snapshot already populated indexes/catalog.parquet (Bug #23A).
		catObjKey := path.Join(tenantRoot, "indexes", "catalog.parquet")
		_, hasCtrlCat := latestCtrl["indexes/catalog.parquet"]
		_, hasBaseCat := entriesByKey[coordKVKey(catObjKey)]
		if !hasCtrlCat && !hasBaseCat && baseSnapshotRev == 0 && indexReset == 0 {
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
						if err := putEntry(catObjKey, rawCat, 0); err != nil {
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
		metaObjKey := path.Join(tenantRoot, "metadata.parquet")
		minMetaRev := max(baseSnapshotRev, entriesByKey[coordKVKey(metaObjKey)].Revision, purgeWatermarkRev)
		if md, ok := latestCtrl["metadata.parquet"]; ok && md.deleted {
			minMetaRev = max(minMetaRev, md.rev)
		}
		metaInfos = directArchiveChildren(metaInfos, tenantRoot+"/metadata-snapshots/")
		metaImage, observed, missing, err := selectRecoveryMetadata(ctx, opts.Blobs, tenantID, metaInfos, minMetaRev)
		if err != nil {
			return report, err
		}
		rev = max(rev, observed)
		summary.SkippedInvalidMetadata = missing
		if metaImage.key != "" {
			if err := putEntry(metaObjKey, metaImage.data, metaImage.rev); err != nil {
				return report, err
			}
			summary.MetadataRestored = metaImage.key
		}

		ns := coord.TenantLeaseNamespace(prefix, tenantID)
		maxObsEpoch = max(maxObsEpoch, maxEpochs[ns])
		if err := advanceRecoveryEpoch(ns, maxObsEpoch); err != nil {
			return report, err
		}
		summary.ObservedMaxEpoch, summary.NewFenceEpoch = maxObsEpoch, maxEpochs[ns]
		recoveredTenants = append(recoveredTenants, tenantID)
		report.Tenants = append(report.Tenants, summary)
	}

	// Recover archived object-WAL checkpoints FIRST, extract checkpoint meta epochs,
	// and bump WALLeaseNamespace epochs above both segments AND checkpoint epochs so
	// post-DR writers never get shadowed as zombies (even when segments/ was compacted
	// to empty) and orphan recovery always discovers checkpointed streams.
	writersPrefix := path.Join(prefix, "wal", "writers") + "/"
	streams, err := discoverSubtreeIDs(ctx, opts.Blobs, writersPrefix, func(id string) bool { return id != "" })
	if err != nil {
		return report, fmt.Errorf("coord rebuild: discover WAL streams: %w", err)
	}
	streamSet := make(map[string]struct{}, len(streams))
	for _, sID := range streams {
		streamSet[sID] = struct{}{}
	}
	writersKVPrefix := coordKVKey(writersPrefix)
	for k := range entriesByKey {
		if strings.HasPrefix(k, writersKVPrefix) {
			if sid, _, ok := strings.Cut(strings.TrimPrefix(k, writersKVPrefix), "/"); ok && sid != "" {
				if _, exists := streamSet[sid]; !exists {
					streamSet[sid] = struct{}{}
					streams = append(streams, sid)
				}
			}
		}
	}
	sort.Strings(streams)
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

		ckpts, err := opts.Blobs.List(ctx, streamRoot+"/checkpoints/")
		if err != nil {
			return report, fmt.Errorf("coord rebuild: list WAL checkpoints for %q: %w", streamID, err)
		}
		var best archivedControl
		for _, info := range ckpts {
			if aRev, del, ok := parseWALCheckpointArchive(strings.TrimPrefix(info.Key, streamRoot+"/checkpoints/")); ok {
				best = best.merge(archivedControl{key: info.Key, rev: aRev, deleted: del})
			}
		}
		objKey := path.Join(streamRoot, ingestWALCheckpointObject)
		kvKey := coordKVKey(objKey)
		// Absence from a complete snapshot supersedes older PUT archives.
		if best.rev > baseSnapshotRev {
			raw, err := best.read(ctx, opts.Blobs, objKey)
			if err != nil {
				return report, err
			}
			if best.deleted {
				rev = max(rev, best.rev)
				delete(entriesByKey, kvKey)
			} else {
				if err := putEntry(objKey, raw, best.rev); err != nil {
					return report, err
				}
				report.WALCheckpointsLoaded++
			}
		}
		ckptEntry, checkpointPresent := entriesByKey[kvKey]
		if checkpointPresent {
			rawCkpt, err := resolveEntryValue(ckptEntry)
			if err != nil {
				return report, fmt.Errorf("coord rebuild: read WAL checkpoint %q: %w", objKey, err)
			}
			var pending ingestRecovery
			lsn, _, err := decodeIngestWALReader(bytes.NewReader(rawCkpt), ingestWALCheckpointObject, func(rec IngestWALRecord) error {
				maxObsWALEpoch = max(maxObsWALEpoch, rec.checkpointEpoch)
				return pending.apply(rec)
			})
			if err == nil {
				err = pending.validate()
			}
			if err != nil {
				return report, fmt.Errorf("coord rebuild: invalid WAL checkpoint %q: %w", objKey, err)
			}
			if lsn == math.MaxUint64 {
				return report, fmt.Errorf("%w: WAL sequence exhausted in %q", ErrIngestWALCorrupt, objKey)
			}
			if opts.DryRun {
				if report.walDigests == nil {
					report.walDigests = make(map[string][sha256.Size]byte)
				}
				report.walDigests[objKey] = sha256.Sum256(rawCkpt)
			}
		}
		walNS := coord.WALLeaseNamespace(prefix, streamID)
		if maxObsWALEpoch > 0 || maxEpochs[walNS] > 0 || checkpointPresent {
			if err := advanceRecoveryEpoch(walNS, maxObsWALEpoch); err != nil {
				return report, err
			}
		}
	}

	regObjKey := path.Join(prefix, "tenants", "_registry.parquet")
	if len(recoveredTenants) > 0 {
		sort.Strings(recoveredTenants)
		regBytes, err := marshalParquetTenantRegistry(ctx, tenantRegistry{TenantIDs: recoveredTenants, UpdatedAt: now.Format(time.RFC3339Nano)})
		if err != nil {
			return report, err
		}
		if err := putEntry(regObjKey, regBytes, 0); err != nil {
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
		if err := advanceRecoveryEpoch(ns, 0); err != nil {
			return report, err
		}
	}

	finalEntries := make([]coord.Entry, 0, len(entriesByKey))
	for _, e := range entriesByKey {
		finalEntries = append(finalEntries, e)
	}
	sort.Slice(finalEntries, func(i, j int) bool { return finalEntries[i].Key < finalEntries[j].Key })
	report.RebuiltRevision = max(rev, uint64(len(finalEntries)))
	if report.RebuiltRevision > coord.MaxDurableRevision {
		return report, fmt.Errorf("coord rebuild: invalid durable revision %d", report.RebuiltRevision)
	}
	report.TotalRecoveredEntries = len(finalEntries)
	report.CompletedAt = time.Now().UTC()
	if opts.DryRun {
		return report, nil
	}

	snapBytes, err := engine.BuildSnapshotBytes(report.RebuiltRevision, finalEntries, leases, maxEpochs, now)
	if err != nil {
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
	missing, err := firstMissingManifestRef(ctx, blobs, m, cache)
	return missing == "" && err == nil, err
}

// A catalog is an indirection, not a complete snapshot. Check all required
// references in both recovery modes. Cache only definitive existence results.
func firstMissingManifestRef(ctx context.Context, blobs ObjectStore, m Manifest, cache map[string]bool) (string, error) {
	if err := checkManifestCoverage(m); err != nil {
		return "manifest.parquet (" + err.Error() + ")", nil
	}
	ctx = withExpectedObjectNotFound(ctx)
	check := func(key string) (string, error) {
		if key == "" {
			return "", fmt.Errorf("empty object reference for tenant %q at version %d", m.TenantID, m.Version)
		}
		exists, cached := cache[key]
		if !cached {
			var err error
			exists, err = objectExists(ctx, blobs, key)
			if err != nil {
				return "", err
			}
			if cache != nil {
				cache[key] = exists
			}
		}
		if !exists {
			return key, nil
		}
		return "", nil
	}
	if k := m.SnapshotCatalogKey; k != "" {
		raw, err := blobs.Get(ctx, k)
		if errors.Is(err, ErrNotFound) {
			return k, nil
		}
		if err != nil {
			return "", err
		}
		refs, err := snapshotCatalogRefs(ctx, raw, m.TenantID, m.SnapshotVersion)
		if err != nil {
			if ctx.Err() != nil {
				return "", ctx.Err()
			}
			return k, nil
		}
		for _, ref := range refs {
			if key, err := check(ref); err != nil || key != "" {
				return key, err
			}
		}
	}
	if m.SnapshotKey != "" {
		if key, err := check(m.SnapshotKey); err != nil || key != "" {
			return key, err
		}
	}
	for _, k := range m.CommitKeys {
		if key, err := check(k); err != nil || key != "" {
			return key, err
		}
	}
	for _, seg := range m.CommitSegments {
		if key, err := check(seg.Key); err != nil || key != "" {
			return key, err
		}
	}
	return "", nil
}

func parseLeadingUint64(name string) uint64 {
	left, _, ok := strings.Cut(name, "-")
	if !ok {
		return 0
	}
	n, err := strconv.ParseUint(left, 10, 64)
	if err != nil {
		return 0
	}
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
		if rev, ok := parseS3CoordSnapshotRev(path.Base(item.Key)); ok && (bestKey == "" || rev > bestRev || (rev == bestRev && item.Key > bestKey)) {
			bestKey, bestRev = item.Key, rev
		}
	}
	return bestKey
}
