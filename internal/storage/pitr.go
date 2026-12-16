package storage

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"golang.org/x/sync/errgroup"
)

// ErrHistoryUnavailable indicates the requested historical version or timestamp
// cannot be reconstructed because required snapshots or commits were already
// reclaimed by GC or never existed.
var ErrHistoryUnavailable = errors.New("requested historical graph state is unavailable")

// VersionHistoryEntry describes a single reconstructible or recorded version in
// a tenant's immutable snapshot/commit timeline.
type VersionHistoryEntry struct {
	Version     int64     `json:"version"`
	CommitID    string    `json:"commit_id,omitempty"`
	Timestamp   time.Time `json:"timestamp,omitempty"`
	HasSnapshot bool      `json:"has_snapshot,omitempty"`
	SnapshotKey string    `json:"snapshot_key,omitempty"`
	CommitKey   string    `json:"commit_key,omitempty"`
}

// computePITRAnchorSnapshotVersionLocked finds the highest snapshot version
// created at or before cutoff so PITR retains that anchor snapshot plus every
// subsequent snapshot and commit (INV-46).
func (s *TenantStore) computePITRAnchorSnapshotVersionLocked(ctx context.Context, tenantID string, manifest Manifest, cutoff time.Time) (int64, error) {
	prefix := s.snapshotPrefix(tenantID)
	objects, err := s.Objects.List(ctx, prefix)
	if err != nil {
		return 0, err
	}
	var anchor int64
	for _, obj := range objects {
		ver, ok := s.snapshotAnchorVersion(tenantID, obj.Key)
		if !ok || ver <= 0 || ver > manifest.Version {
			continue
		}
		if !obj.LastModified.IsZero() && !obj.LastModified.After(cutoff) {
			if ver > anchor {
				anchor = ver
			}
		}
	}
	return anchor, nil
}

// ListVersionHistory enumerates retained historical versions (snapshots,
// loose commits, and commit segments) for tenantID ordered newest-first.
// When limit > 0, at most limit entries are returned.
func (s *TenantStore) ListVersionHistory(ctx context.Context, tenantID string, limit int) ([]VersionHistoryEntry, error) {
	if err := ValidateTenantID(tenantID); err != nil {
		return nil, err
	}
	ctx, release, err := s.ReadViewContext(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	defer release()
	manifest, _, err := s.getManifest(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	if err := checkManifestCoverage(manifest); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrHistoryUnavailable, err)
	}
	byVersion := make(map[int64]*VersionHistoryEntry)
	ensure := func(ver int64) *VersionHistoryEntry {
		e := byVersion[ver]
		if e == nil {
			e = &VersionHistoryEntry{Version: ver}
			byVersion[ver] = e
		}
		return e
	}

	// Include live manifest head.
	if manifest.Version > 0 {
		head := ensure(manifest.Version)
		head.CommitID = manifest.HeadCommitID
		if !manifest.UpdatedAt.IsZero() {
			head.Timestamp = manifest.UpdatedAt
		}
	}

	// Discover snapshots (flat records + sharded catalogs).
	snapPrefix := s.snapshotPrefix(tenantID)
	snapObjects, err := s.Objects.List(ctx, snapPrefix)
	if err != nil {
		return nil, err
	}
	for _, obj := range snapObjects {
		ver, ok := s.snapshotAnchorVersion(tenantID, obj.Key)
		if !ok || ver <= 0 || ver > manifest.Version {
			continue
		}
		e := ensure(ver)
		// Prefer the same representation as loadBestSnapshotAtOrBefore.
		// A flat copy and a catalog may have different modification times.
		if e.HasSnapshot && !strings.HasSuffix(obj.Key, "/catalog.parquet") {
			continue
		}
		e.HasSnapshot = true
		e.SnapshotKey = obj.Key
		if ver != manifest.Version || manifest.UpdatedAt.IsZero() {
			e.Timestamp = obj.LastModified.UTC()
		}
	}

	// Discover loose commits & commit segments on object storage.
	commits, err := s.discoverRetainedCommitsRange(ctx, tenantID, manifest, 1, manifest.Version)
	if err != nil {
		return nil, err
	}
	for ver, item := range commits {
		e := ensure(ver)
		if item.Commit.ID != "" {
			e.CommitID = item.Commit.ID
		}
		if !item.Commit.CreatedAt.IsZero() {
			e.Timestamp = item.Commit.CreatedAt.UTC()
		}
		e.CommitKey = item.Key
	}

	out := make([]VersionHistoryEntry, 0, len(byVersion))
	for _, e := range byVersion {
		out = append(out, *e)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Version > out[j].Version })
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

// LoadAtVersion reconstructs the exact immutable graph state at targetVersion
// (0 <= targetVersion <= liveManifest.Version) without mutating live write or
// reader caches. Returns ErrHistoryUnavailable if required snapshots/commits
// were already reclaimed by GC.
func (s *TenantStore) LoadAtVersion(ctx context.Context, tenantID string, targetVersion int64) (*graph.Graph, Manifest, error) {
	if err := ValidateTenantID(tenantID); err != nil {
		return nil, Manifest{}, err
	}
	if targetVersion < 0 {
		return nil, Manifest{}, fmt.Errorf("%w: target version %d must be non-negative", ErrInvalidArgument, targetVersion)
	}
	ctx, release, err := s.ReadViewContext(ctx, tenantID)
	if err != nil {
		return nil, Manifest{}, err
	}
	defer release()
	liveManifest, meta, err := s.getManifest(ctx, tenantID)
	if err != nil {
		return nil, Manifest{}, err
	}
	if targetVersion > liveManifest.Version {
		return nil, Manifest{}, fmt.Errorf("%w: target version %d exceeds current version %d", ErrHistoryUnavailable, targetVersion, liveManifest.Version)
	}
	if targetVersion == 0 {
		return graph.New(), Manifest{TenantID: tenantID, Version: 0}, nil
	}
	if targetVersion == liveManifest.Version {
		// A second head lookup could follow a concurrent commit past targetVersion.
		loaded, err := s.loadManifestGraph(ctx, tenantID, liveManifest, meta)
		if err != nil {
			return nil, Manifest{}, historyReadError(err)
		}
		// Compaction can advance manifest.UpdatedAt without changing the
		// graph. Prefer the same commit time shown in version history.
		head := loaded.replayedHead
		if head.id == "" && liveManifest.SnapshotVersion > 0 {
			commits, err := s.discoverRetainedCommitsRange(ctx, tenantID, liveManifest, targetVersion, targetVersion)
			if err != nil {
				return nil, Manifest{}, err
			}
			if item, ok := commits[targetVersion]; ok {
				head = replayedHead{id: item.Commit.ID, at: item.Commit.CreatedAt}
			}
		}
		if head.id != "" {
			loaded.Manifest.HeadCommitID = head.id
		}
		if !head.at.IsZero() {
			loaded.Manifest.UpdatedAt = head.at.UTC()
		}
		return loaded.Graph, loaded.Manifest, nil
	}

	if err := checkManifestCoverage(liveManifest); err != nil {
		return nil, Manifest{}, fmt.Errorf("%w: %v", ErrHistoryUnavailable, err)
	}
	// Find highest available snapshot <= targetVersion (fast-pathing liveManifest
	// directly without listing S3 when liveManifest.SnapshotVersion <= targetVersion).
	baseGraph, baseVersion, baseSnapKey, baseCatKey, err := s.loadBestSnapshotAtOrBefore(ctx, tenantID, liveManifest, targetVersion)
	if err != nil {
		return nil, Manifest{}, err
	}

	var headCommitID string
	var updatedAt time.Time
	if baseVersion == targetVersion {
		// Snapshots preserve graph state but do not encode commit identity.
		commits, err := s.discoverRetainedCommitsRange(ctx, tenantID, liveManifest, targetVersion, targetVersion)
		if err != nil {
			return nil, Manifest{}, err
		}
		if item, ok := commits[targetVersion]; ok {
			headCommitID, updatedAt = item.Commit.ID, item.Commit.CreatedAt
		} else {
			meta, err := objectMeta(ctx, s.Objects, cmp.Or(baseCatKey, baseSnapKey))
			if err != nil {
				return nil, Manifest{}, historyReadError(err)
			}
			updatedAt = meta.LastModified.UTC()
		}
	} else {
		commits, err := s.discoverRetainedCommitsRange(ctx, tenantID, liveManifest, baseVersion+1, targetVersion)
		if err != nil {
			return nil, Manifest{}, err
		}
		for v := baseVersion + 1; v <= targetVersion; v++ {
			item, ok := commits[v]
			if !ok {
				return nil, Manifest{}, fmt.Errorf("%w: missing commit version %d required to reach version %d (best base snapshot v%d)", ErrHistoryUnavailable, v, targetVersion, baseVersion)
			}
			// Replay in-place on our private reconstructed graph (O(K*|Δ|) instead of
			// O(K*|G|) full-graph clones per commit!), honoring LegacyMergeThrough.
			applyOpts := graph.ApplyOptions{
				LegacyUntaggedMergeSemantics: liveManifest.LegacyMergeThrough >= v,
			}
			if err := baseGraph.ApplyCommitInPlaceForStorageWithOptions(item.Commit, applyOpts); err != nil {
				return nil, Manifest{}, fmt.Errorf("replay historical commit v%d: %w", v, err)
			}
			headCommitID = item.Commit.ID
			updatedAt = item.Commit.CreatedAt
		}
	}

	dataHash, err := baseGraph.ContentHash()
	if err != nil {
		return nil, Manifest{}, err
	}
	histManifest := Manifest{
		TenantID:           tenantID,
		LayoutVersion:      CurrentObjectLayoutVersion,
		Version:            targetVersion,
		HeadCommitID:       headCommitID,
		SnapshotVersion:    baseVersion,
		SnapshotKey:        baseSnapKey,
		SnapshotCatalogKey: baseCatKey,
		UpdatedAt:          updatedAt,
		DataHash:           dataHash,
	}
	return baseGraph, histManifest, nil
}

// ResolveVersionAtTime selects the latest retained version recorded at or before targetTime.
func (s *TenantStore) ResolveVersionAtTime(ctx context.Context, tenantID string, targetTime time.Time) (int64, error) {
	entry, err := s.historyEntryAtTime(ctx, tenantID, targetTime)
	return entry.Version, err
}

func (s *TenantStore) historyEntryAtTime(ctx context.Context, tenantID string, targetTime time.Time) (VersionHistoryEntry, error) {
	if targetTime.IsZero() {
		return VersionHistoryEntry{}, fmt.Errorf("%w: target timestamp is required", ErrInvalidArgument)
	}
	history, err := s.ListVersionHistory(ctx, tenantID, 0)
	if err != nil {
		return VersionHistoryEntry{}, err
	}
	for _, entry := range history {
		if !entry.Timestamp.IsZero() && !entry.Timestamp.After(targetTime) {
			return entry, nil
		}
	}
	return VersionHistoryEntry{}, fmt.Errorf("%w: no version recorded at or before %s", ErrHistoryUnavailable, targetTime.UTC().Format(time.RFC3339Nano))
}

// LoadAtTime reconstructs a retained graph at or before targetTime.
func (s *TenantStore) LoadAtTime(ctx context.Context, tenantID string, targetTime time.Time) (*graph.Graph, Manifest, error) {
	ctx, release, err := s.ReadViewContext(ctx, tenantID)
	if err != nil {
		return nil, Manifest{}, err
	}
	defer release()
	entry, err := s.historyEntryAtTime(ctx, tenantID, targetTime)
	if err != nil {
		return nil, Manifest{}, err
	}
	return s.loadHistoryEntry(ctx, tenantID, entry)
}

func (s *TenantStore) loadHistoryEntry(ctx context.Context, tenantID string, entry VersionHistoryEntry) (*graph.Graph, Manifest, error) {
	g, m, err := s.LoadAtVersion(ctx, tenantID, entry.Version)
	if err != nil {
		return nil, Manifest{}, err
	}
	// A remote purge and recreation can reuse a version number between
	// discovery and replay. A snapshot without a commit only has its timestamp.
	if (entry.CommitID != "" && entry.CommitID != m.HeadCommitID) ||
		(!entry.Timestamp.IsZero() && !entry.Timestamp.Equal(m.UpdatedAt)) {
		return nil, Manifest{}, fmt.Errorf("%w: version %d changed during replay", ErrHistoryUnavailable, entry.Version)
	}
	return g, m, nil
}

// CloneTenantAtTime branches the graph selected by targetTime and returns its source version.
func (s *TenantStore) CloneTenantAtTime(ctx context.Context, srcTenantID string, targetTime time.Time, dstTenantID string) (Manifest, int64, error) {
	ctx, release, err := s.ReadViewContext(ctx, srcTenantID)
	if err != nil {
		return Manifest{}, 0, err
	}
	defer release()
	entry, err := s.historyEntryAtTime(ctx, srcTenantID, targetTime)
	if err != nil {
		return Manifest{}, 0, err
	}
	dst, err := s.cloneTenantFromHistory(ctx, srcTenantID, entry, dstTenantID)
	return dst, entry.Version, err
}

// CloneTenantAtVersion creates a brand-new tenant dstTenantID initialized from
// srcTenantID's exact historical graph state at targetVersion, then compacts it
// into an independent snapshot. The destination tenant must be unused.
func (s *TenantStore) CloneTenantAtVersion(ctx context.Context, srcTenantID string, targetVersion int64, dstTenantID string) (Manifest, error) {
	return s.cloneTenantFromHistory(ctx, srcTenantID, VersionHistoryEntry{Version: targetVersion}, dstTenantID)
}

func (s *TenantStore) cloneTenantFromHistory(ctx context.Context, srcTenantID string, entry VersionHistoryEntry, dstTenantID string) (Manifest, error) {
	if err := ValidateTenantID(srcTenantID); err != nil {
		return Manifest{}, err
	}
	if err := ValidateTenantID(dstTenantID); err != nil {
		return Manifest{}, err
	}
	if srcTenantID == dstTenantID {
		return Manifest{}, fmt.Errorf("%w: destination tenant must differ from source tenant", ErrInvalidArgument)
	}
	if err := s.EnsureTenantWritable(ctx, dstTenantID); err != nil && !errors.Is(err, ErrTenantInitializing) {
		return Manifest{}, err
	}
	// Version zero alone cannot distinguish an empty graph from a missing
	// tenant. Apply the same lifecycle checks as a regular tenant clone.
	src, err := s.GetTenantMetadata(ctx, srcTenantID)
	if err != nil {
		return Manifest{}, err
	}
	switch src.Status {
	case TenantStatusDeleted:
		return Manifest{}, ErrTenantDeleted
	case TenantStatusInitializing:
		return Manifest{}, ErrTenantInitializing
	}
	histGraph, source, err := s.loadHistoryEntry(ctx, srcTenantID, entry)
	if err != nil {
		return Manifest{}, err
	}
	// A legacy head can lack a digest. Use the same identity when a retry
	// must reconstruct this version from history after the source advances.
	source.DataHash, err = histGraph.ContentHash()
	if err != nil {
		return Manifest{}, err
	}

	release, err := s.acquireTenantCreate(ctx, dstTenantID)
	if err != nil {
		return Manifest{}, err
	}
	defer release()
	ctx = s.initializingTenant(withTenantMetadataOperation(ctx, "branch"), dstTenantID)
	ctx, pending, meta, err := s.reserveHistoryBranch(ctx, source, dstTenantID)
	if err != nil {
		return Manifest{}, err
	}
	manifest, head, err := s.getManifest(ctx, dstTenantID)
	if err != nil {
		return Manifest{}, err
	}
	if !head.Exists {
		manifest, err = s.InitTenant(ctx, dstTenantID)
		if err != nil {
			return Manifest{}, err
		}
	} else if err := s.addTenantToRegistry(ctx, dstTenantID); err != nil {
		// InitTenant publishes the manifest before updating the registry.
		return Manifest{}, err
	}
	// A retry after graph publication must only finish the pending lifecycle.
	if manifest.Version == 0 && source.Version > 0 {
		manifest, err = s.publishHistoryBranch(ctx, dstTenantID, histGraph, source.DataHash)
		if err != nil {
			return Manifest{}, err
		}
	} else if manifest.Version > 0 && (source.Version == 0 || manifest.Version != 1 || manifest.DataHash != source.DataHash) {
		return Manifest{}, fmt.Errorf("%w: unfinished branch %q does not match the requested graph", ErrConflict, dstTenantID)
	}
	// Clone tenant source policy & config best-effort if present on source tenant.
	if policy, hasPolicy, pErr := s.GetSourcePolicy(ctx, srcTenantID); pErr == nil && hasPolicy {
		_, _ = s.PutSourcePolicy(ctx, dstTenantID, policy)
	}
	if cfg, hasCfg, cErr := s.GetTenantConfig(ctx, srcTenantID); cErr == nil && hasCfg {
		_, _ = s.PutTenantConfig(ctx, dstTenantID, cfg)
	}
	if manifest.Version > 0 && !manifestCompacted(manifest, manifest.Version) {
		// A branch started by an older writer may still have a commit tail.
		if compacted, err := s.Compact(ctx, dstTenantID); err == nil {
			manifest = compacted
		}
	}
	pending.Status = TenantStatusActive
	pending.InitializationOperation, pending.InitializationHash = "", ""
	pending.UpdatedAt = mutationTime(ctx)
	if _, err := s.putTenantMetadataWithMeta(ctx, dstTenantID, pending, meta); err != nil {
		return Manifest{}, err
	}
	return manifest, nil
}

// Reserve the name under the destination writer fence. An unfinished branch
// can be resumed only with the same source, graph version and contents.
func (s *TenantStore) reserveHistoryBranch(ctx context.Context, source Manifest, dst string) (context.Context, TenantMetadata, ObjectMeta, error) {
	// Drain accepted writes before marking the destination as initializing.
	// Otherwise those writes cannot flush and the branch can never commit.
	resume, err := s.pauseLocalIngest(ctx, dst)
	if err != nil {
		return ctx, TenantMetadata{}, ObjectMeta{}, err
	}
	defer resume()
	unlock, err := s.lockTenantForeground(ctx, dst)
	if err != nil {
		return ctx, TenantMetadata{}, ObjectMeta{}, err
	}
	defer unlock()
	ctx, err = s.acquireAndBindWriterFence(ctx, dst)
	if err != nil {
		return ctx, TenantMetadata{}, ObjectMeta{}, err
	}
	pending, configured, meta, err := s.getTenantMetadataWithMetaFresh(ctx, dst)
	if err != nil {
		return ctx, TenantMetadata{}, ObjectMeta{}, err
	}
	identity := fmt.Sprintf("%d:%s", source.Version, source.DataHash)
	if configured && pending.Status == TenantStatusInitializing && pending.InitializationOperation == "branch" &&
		pending.ClonedFrom == source.TenantID && pending.InitializationHash == identity {
		return ctx, pending, meta, nil
	}
	if !configured {
		configured, err = s.tenantPrefixExists(ctx, dst)
		if err != nil {
			return ctx, TenantMetadata{}, ObjectMeta{}, err
		}
	}
	if configured {
		return ctx, TenantMetadata{}, ObjectMeta{}, fmt.Errorf("%w: destination tenant %q already exists", ErrConflict, dst)
	}
	now := mutationTime(ctx)
	pending = initializingMetadata(TenantMetadata{
		TenantID: dst, ClonedFrom: source.TenantID, CreatedAt: now, UpdatedAt: now,
	}, "branch")
	pending.InitializationHash = identity
	meta, err = s.putTenantMetadataWithMeta(ctx, dst, pending, meta)
	return ctx, pending, meta, err
}

// Stored values have already been normalized. Re-submitting them as writes
// interprets literal "!" fields, reapplies defaults and drops provenance and
// aliases. Rebase only revision numbers, which the logical hash excludes.
func historyBranchSnapshot(g *graph.Graph) graph.Snapshot {
	snap := g.Snapshot()
	snap.Version = 1
	rebase := func(fields map[string]graph.FieldSource, existence *graph.FieldSource) {
		for name, owner := range fields {
			if owner.Version > 0 {
				owner.Version = snap.Version
				fields[name] = owner
			}
		}
		if existence != nil && existence.Version > 0 {
			existence.Version = snap.Version
		}
	}
	for i := range snap.Entities {
		e := &snap.Entities[i]
		e.Version = snap.Version
		rebase(e.FieldSources, e.ExistenceSource)
	}
	for i := range snap.Edges {
		e := &snap.Edges[i]
		e.Version = snap.Version
		rebase(e.FieldSources, e.ExistenceSource)
	}
	return snap
}

func (s *TenantStore) publishHistoryBranch(ctx context.Context, dst string, histGraph *graph.Graph, dataHash string) (Manifest, error) {
	unlock, err := s.lockTenantMaintenance(ctx, dst)
	if err != nil {
		return Manifest{}, err
	}
	defer unlock()
	ctx, err = s.acquireAndBindWriterFence(ctx, dst)
	if err != nil {
		return Manifest{}, err
	}
	current, head, err := s.getManifest(ctx, dst)
	if err != nil {
		return Manifest{}, err
	}
	if !head.Exists || current.Version != 0 {
		return Manifest{}, fmt.Errorf("%w: destination tenant %q changed during branch creation", ErrConflict, dst)
	}
	// The manifest CAS is the publication point. Staging is idempotent for
	// the same immutable source and never overwrites a competing head.
	manifest, err := s.stageRestoreSnapshot(ctx, dst, historyBranchSnapshot(histGraph), dataHash)
	if err != nil {
		return Manifest{}, err
	}
	defer s.deleteWriteCache(dst)
	if _, err := s.putManifestMeta(ctx, dst, manifest, head); err != nil {
		return Manifest{}, err
	}
	return manifest, nil
}

func (s *TenantStore) loadBestSnapshotAtOrBefore(ctx context.Context, tenantID string, liveManifest Manifest, targetVersion int64) (*graph.Graph, int64, string, string, error) {
	if liveManifest.SnapshotVersion > 0 && liveManifest.SnapshotVersion <= targetVersion {
		if liveManifest.SnapshotCatalogKey != "" {
			if cat, err := s.getShardedSnapshotCatalog(ctx, tenantID, liveManifest.SnapshotCatalogKey); err == nil && cat.Version == liveManifest.SnapshotVersion {
				if snap, _, loadErr := s.loadSnapshotFromCatalog(ctx, tenantID, cat); loadErr == nil {
					if g, fromErr := graph.FromSnapshot(snap); fromErr == nil {
						return g, liveManifest.SnapshotVersion, "", liveManifest.SnapshotCatalogKey, nil
					}
				}
			}
		}
		if liveManifest.SnapshotKey != "" {
			if rec, err := s.loadTenantSnapshotRecord(ctx, tenantID, liveManifest.SnapshotKey); err == nil && rec.Snapshot.Version == liveManifest.SnapshotVersion {
				if g, fromErr := graph.FromSnapshot(rec.Snapshot); fromErr == nil {
					return g, liveManifest.SnapshotVersion, liveManifest.SnapshotKey, "", nil
				}
			}
		}
	}
	snapPrefix := s.snapshotPrefix(tenantID)
	objects, err := s.Objects.List(ctx, snapPrefix)
	if err != nil {
		return nil, 0, "", "", err
	}
	shardedCatalogs := make(map[int64]string)
	flatSnapshots := make(map[int64]string)
	for _, obj := range objects {
		if strings.HasPrefix(obj.Key, snapPrefix+"sharded/") {
			if strings.HasSuffix(obj.Key, "/catalog.parquet") {
				if ver, ok := shardedSnapshotVersionFromCursor(snapPrefix, obj.Key); ok && ver > 0 && ver <= targetVersion && obj.Key == s.snapshotCatalogKey(tenantID, ver) {
					shardedCatalogs[ver] = obj.Key
				}
			}
			continue
		}
		if ver, ok := snapshotIdentityFromKey(obj.Key); ok && ver > 0 && ver <= targetVersion && obj.Key == s.snapshotKey(tenantID, ver) {
			flatSnapshots[ver] = obj.Key
		}
	}
	// Candidate versions sorted descending so we pick the closest valid snapshot.
	verSet := make(map[int64]struct{}, len(shardedCatalogs)+len(flatSnapshots))
	for v := range shardedCatalogs {
		verSet[v] = struct{}{}
	}
	for v := range flatSnapshots {
		verSet[v] = struct{}{}
	}
	versions := make([]int64, 0, len(verSet))
	for v := range verSet {
		versions = append(versions, v)
	}
	sort.Slice(versions, func(i, j int) bool { return versions[i] > versions[j] })

	for _, ver := range versions {
		if catKey, ok := shardedCatalogs[ver]; ok {
			cat, err := s.getShardedSnapshotCatalog(ctx, tenantID, catKey)
			if err == nil && cat.Version == ver {
				snap, _, loadErr := s.loadSnapshotFromCatalog(ctx, tenantID, cat)
				if loadErr == nil {
					g, fromErr := graph.FromSnapshot(snap)
					if fromErr == nil {
						return g, ver, "", catKey, nil
					}
				}
			}
		}
		if snapKey, ok := flatSnapshots[ver]; ok {
			rec, err := s.loadTenantSnapshotRecord(ctx, tenantID, snapKey)
			if err == nil && rec.Snapshot.Version == ver {
				g, fromErr := graph.FromSnapshot(rec.Snapshot)
				if fromErr == nil {
					return g, ver, snapKey, "", nil
				}
			}
		}
	}
	return graph.New(), 0, "", "", nil
}

// discoverRetainedCommitsRange loads commits in [minVersion, maxVersion],
// prioritizing authoritative keys referenced by liveManifest (so orphan CAS-loser
// commits can never override committed versions) and pre-filtering S3 commit keys
// by version BEFORE issuing S3 GET / Parquet decode calls.
func (s *TenantStore) discoverRetainedCommitsRange(ctx context.Context, tenantID string, liveManifest Manifest, minVersion, maxVersion int64) (map[int64]commitSegmentItem, error) {
	if minVersion < 1 {
		minVersion = 1
	}
	out := make(map[int64]commitSegmentItem)
	if maxVersion < minVersion {
		return out, nil
	}
	neededCount := maxVersion - minVersion + 1

	// 0. Fast-path: reuse already-decoded immutable commit tail from writeCache when
	// its manifest read set matches liveManifest (0 S3 GETs & 0 Parquet decodes).
	if cached, ok := s.getWriteCache(tenantID); ok && sameManifestReadSet(cached.Manifest, liveManifest) && len(cached.CommitTail.items) > 0 {
		for _, item := range cached.CommitTail.items {
			if v := item.Commit.Version; v >= minVersion && v <= maxVersion {
				out[v] = item
			}
		}
		if int64(len(out)) >= neededCount {
			return out, nil
		}
	}

	// 1. Authoritative commit segments & loose commit keys referenced by liveManifest first.
	for _, seg := range liveManifest.CommitSegments {
		if (seg.LastVersion > 0 && seg.LastVersion < minVersion) || seg.FirstVersion > maxVersion {
			continue
		}
		items, err := s.loadCommitSegment(ctx, tenantID, seg)
		if err != nil {
			return nil, historyReadError(err)
		}
		if err := checkSegmentHead(liveManifest, items); err != nil {
			return nil, fmt.Errorf("%w: %v", ErrHistoryUnavailable, err)
		}
		for _, item := range items {
			if v := item.Commit.Version; v >= minVersion && v <= maxVersion {
				out[v] = item
			}
		}
	}
	var pendingKeys []string
	for _, key := range liveManifest.CommitKeys {
		if ver, _, ok := commitIdentityFromKey(key); ok {
			if ver < minVersion || ver > maxVersion {
				continue
			}
			if _, exists := out[ver]; exists {
				continue
			}
		}
		pendingKeys = append(pendingKeys, key)
	}
	results := make([]commitSegmentItem, len(pendingKeys))
	group, readCtx := errgroup.WithContext(ctx)
	group.SetLimit(8)
	for i, key := range pendingKeys {
		if readCtx.Err() != nil {
			break
		}
		group.Go(func() error {
			item, err := s.readHistoryCommit(readCtx, tenantID, key)
			if err != nil {
				return historyReadError(err)
			}
			results[i] = item
			return nil
		})
	}
	if err := group.Wait(); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	for _, item := range results {
		out[item.Commit.Version] = item
	}
	if int64(len(out)) >= neededCount {
		return out, nil
	}

	// Compaction drops old references. A listing can contain both a published
	// commit and the losing side of a CAS. Key order cannot identify the winner.
	candidates := make(map[int64]commitSegmentItem)
	addCandidate := func(item commitSegmentItem) error {
		v := item.Commit.Version
		if v < minVersion || v > maxVersion {
			return nil
		}
		if _, published := out[v]; published {
			return nil
		}
		if v == liveManifest.Version && liveManifest.HeadCommitID != "" && item.Commit.ID != liveManifest.HeadCommitID {
			return nil
		}
		if previous, ok := candidates[v]; ok && !sameRetainedCommit(previous.Commit, item.Commit) {
			return fmt.Errorf("%w: conflicting retained commits at version %d", ErrHistoryUnavailable, v)
		}
		candidates[v] = item
		return nil
	}
	segPrefix := s.commitSegmentPrefix(tenantID)
	objects, err := s.Objects.List(ctx, s.commitPrefix(tenantID))
	if err != nil {
		return nil, err
	}
	for _, obj := range objects {
		if strings.HasPrefix(obj.Key, segPrefix) {
			first, last, ok := commitSegmentIdentityFromKey(obj.Key)
			if !ok || first <= 0 || last < minVersion || first > maxVersion || !directObjectChild(segPrefix, obj.Key) {
				continue
			}
			items, err := s.loadCommitSegment(ctx, tenantID, CommitSegmentRef{Key: obj.Key})
			if err != nil {
				return nil, historyReadError(err)
			}
			for _, item := range items {
				if err := addCandidate(item); err != nil {
					return nil, err
				}
			}
			continue
		}
		ver, _, ok := commitIdentityFromKey(obj.Key)
		if !ok || ver < minVersion || ver > maxVersion || !directObjectChild(s.commitPrefix(tenantID), obj.Key) {
			continue
		}
		if _, published := out[ver]; published {
			continue
		}
		item, err := s.readHistoryCommit(ctx, tenantID, obj.Key)
		if err != nil {
			return nil, historyReadError(err)
		}
		if err := addCandidate(item); err != nil {
			return nil, err
		}
	}
	for v, item := range candidates {
		out[v] = item
	}
	return out, nil
}

func (s *TenantStore) readHistoryCommit(ctx context.Context, tenantID, key string) (commitSegmentItem, error) {
	c, err := s.loadTenantCommit(ctx, tenantID, key)
	if err != nil {
		return commitSegmentItem{}, err
	}
	return commitSegmentItem{Key: key, Commit: c}, nil
}

func historyReadError(err error) error {
	if errors.Is(err, ErrNotFound) {
		return fmt.Errorf("%w: %w", ErrHistoryUnavailable, err)
	}
	return err
}
