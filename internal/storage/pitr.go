package storage

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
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
		var ver int64
		var ok bool
		if strings.HasPrefix(obj.Key, prefix+"sharded/") {
			if strings.HasSuffix(obj.Key, "/catalog.parquet") {
				ver, ok = shardedSnapshotVersionFromCursor(prefix, obj.Key)
			}
		} else {
			ver, ok = snapshotIdentityFromKey(obj.Key)
		}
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
	manifest, _, err := s.getManifest(ctx, tenantID)
	if err != nil {
		return nil, err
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
		if strings.HasPrefix(obj.Key, snapPrefix+"sharded/") {
			if ver, ok := shardedSnapshotVersionFromCursor(snapPrefix, obj.Key); ok && ver > 0 && ver <= manifest.Version {
				if strings.HasSuffix(obj.Key, "/catalog.parquet") {
					e := ensure(ver)
					e.HasSnapshot = true
					e.SnapshotKey = obj.Key
					if e.Timestamp.IsZero() && !obj.LastModified.IsZero() {
						e.Timestamp = obj.LastModified.UTC()
					}
				}
			}
			continue
		}
		if ver, ok := snapshotIdentityFromKey(obj.Key); ok && ver > 0 && ver <= manifest.Version {
			e := ensure(ver)
			e.HasSnapshot = true
			if e.SnapshotKey == "" {
				e.SnapshotKey = obj.Key
			}
			if e.Timestamp.IsZero() && !obj.LastModified.IsZero() {
				e.Timestamp = obj.LastModified.UTC()
			}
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
	liveManifest, _, err := s.getManifest(ctx, tenantID)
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
		return s.Load(ctx, tenantID)
	}

	// Find highest available snapshot <= targetVersion (fast-pathing liveManifest
	// directly without listing S3 when liveManifest.SnapshotVersion <= targetVersion).
	baseGraph, baseVersion, baseSnapKey, baseCatKey, err := s.loadBestSnapshotAtOrBefore(ctx, tenantID, liveManifest, targetVersion)
	if err != nil {
		return nil, Manifest{}, err
	}

	var headCommitID string
	var updatedAt time.Time
	if baseVersion < targetVersion {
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

// ResolveVersionAtTime resolves the latest historical version whose recorded
// timestamp is <= targetTime without decoding or replaying graph payloads.
func (s *TenantStore) ResolveVersionAtTime(ctx context.Context, tenantID string, targetTime time.Time) (int64, error) {
	if targetTime.IsZero() {
		return 0, fmt.Errorf("%w: target timestamp is required", ErrInvalidArgument)
	}
	history, err := s.ListVersionHistory(ctx, tenantID, 0)
	if err != nil {
		return 0, err
	}
	targetUTC := targetTime.UTC()
	for _, entry := range history {
		if !entry.Timestamp.IsZero() && !entry.Timestamp.UTC().After(targetUTC) {
			return entry.Version, nil
		}
	}
	return 0, fmt.Errorf("%w: no version recorded at or before %s", ErrHistoryUnavailable, targetUTC.Format(time.RFC3339Nano))
}

// LoadAtTime resolves the latest historical version whose commit or snapshot
// timestamp is <= targetTime and reconstructs its exact graph state.
func (s *TenantStore) LoadAtTime(ctx context.Context, tenantID string, targetTime time.Time) (*graph.Graph, Manifest, error) {
	ver, err := s.ResolveVersionAtTime(ctx, tenantID, targetTime)
	if err != nil {
		return nil, Manifest{}, err
	}
	return s.LoadAtVersion(ctx, tenantID, ver)
}

// CloneTenantAtVersion creates a brand-new tenant dstTenantID initialized from
// srcTenantID's exact historical graph state at targetVersion, then compacts it
// into an independent snapshot. Fails with ErrConflict if dstTenantID already
// has data.
func (s *TenantStore) CloneTenantAtVersion(ctx context.Context, srcTenantID string, targetVersion int64, dstTenantID string) (Manifest, error) {
	if err := ValidateTenantID(srcTenantID); err != nil {
		return Manifest{}, err
	}
	if err := ValidateTenantID(dstTenantID); err != nil {
		return Manifest{}, err
	}
	if srcTenantID == dstTenantID {
		return Manifest{}, fmt.Errorf("%w: destination tenant must differ from source tenant", ErrInvalidArgument)
	}
	if err := s.EnsureTenantWritable(ctx, dstTenantID); err != nil {
		return Manifest{}, err
	}
	// Ensure destination tenant does not already have committed data.
	if existing, _, err := s.getManifest(ctx, dstTenantID); err == nil && existing.Version > 0 {
		return Manifest{}, fmt.Errorf("%w: destination tenant %q already exists at version %d", ErrConflict, dstTenantID, existing.Version)
	}

	histGraph, _, err := s.LoadAtVersion(ctx, srcTenantID, targetVersion)
	if err != nil {
		return Manifest{}, err
	}
	snap := histGraph.Snapshot()
	mutations := graph.Mutations{
		UpsertCITypes:       snap.CITypes,
		UpsertRelationTypes: snap.RelationTypes,
		UpsertEntities:      snap.Entities,
		UpsertEdges:         snap.Edges,
	}
	if len(mutations.UpsertCITypes) == 0 && len(mutations.UpsertRelationTypes) == 0 &&
		len(mutations.UpsertEntities) == 0 && len(mutations.UpsertEdges) == 0 {
		// Ensure tenant exists as an initialized empty tenant.
		if err := s.addTenantToRegistry(ctx, dstTenantID); err != nil {
			return Manifest{}, err
		}
		return Manifest{TenantID: dstTenantID, Version: 0}, nil
	}
	// Enforce ExpectedVersion=0 atomically so concurrent writers cannot TOCTOU-merge into dstTenantID!
	zero := int64(0)
	manifest, err := s.Commit(ctx, dstTenantID, mutations, CommitOptions{ExpectedVersion: &zero})
	if err != nil {
		if errors.Is(err, ErrVersionConflict) {
			return Manifest{}, fmt.Errorf("%w: destination tenant %q was concurrently created", ErrConflict, dstTenantID)
		}
		return Manifest{}, err
	}
	// Clone tenant source policy & config best-effort if present on source tenant.
	if policy, hasPolicy, pErr := s.GetSourcePolicy(ctx, srcTenantID); pErr == nil && hasPolicy {
		_, _ = s.PutSourcePolicy(ctx, dstTenantID, policy)
	}
	if cfg, hasCfg, cErr := s.GetTenantConfig(ctx, srcTenantID); cErr == nil && hasCfg {
		_, _ = s.PutTenantConfig(ctx, dstTenantID, cfg)
	}
	compacted, err := s.Compact(ctx, dstTenantID)
	if err != nil {
		return manifest, nil
	}
	return compacted, nil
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
			if rec, err := s.loadSnapshotRecord(ctx, liveManifest.SnapshotKey); err == nil && rec.Snapshot.Version == liveManifest.SnapshotVersion {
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
				if ver, ok := shardedSnapshotVersionFromCursor(snapPrefix, obj.Key); ok && ver > 0 && ver <= targetVersion {
					shardedCatalogs[ver] = obj.Key
				}
			}
			continue
		}
		if ver, ok := snapshotIdentityFromKey(obj.Key); ok && ver > 0 && ver <= targetVersion {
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
			rec, err := s.loadSnapshotRecord(ctx, snapKey)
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
	neededCount := int(maxVersion - minVersion + 1)

	// 0. Fast-path: reuse already-decoded immutable commit tail from writeCache when
	// its manifest read set matches liveManifest (0 S3 GETs & 0 Parquet decodes).
	if cached, ok := s.getWriteCache(tenantID); ok && sameManifestReadSet(cached.Manifest, liveManifest) && len(cached.CommitTail.items) > 0 {
		for _, item := range cached.CommitTail.items {
			if v := item.Commit.Version; v >= minVersion && v <= maxVersion {
				out[v] = item
			}
		}
		if len(out) >= neededCount {
			return out, nil
		}
	}

	// 1. Authoritative commit segments & loose commit keys referenced by liveManifest first.
	for _, seg := range liveManifest.CommitSegments {
		if seg.LastVersion < minVersion || seg.FirstVersion > maxVersion {
			continue
		}
		items, err := s.loadCommitSegment(ctx, tenantID, seg)
		if err != nil {
			continue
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
	if len(pendingKeys) == 1 {
		if c, err := s.getCommitObject(ctx, pendingKeys[0]); err == nil {
			if v := c.Version; v >= minVersion && v <= maxVersion {
				if _, exists := out[v]; !exists {
					out[v] = commitSegmentItem{Key: pendingKeys[0], Commit: c}
				}
			}
		}
	} else if len(pendingKeys) > 1 {
		workers := min(8, len(pendingKeys))
		results := make([]commitSegmentItem, len(pendingKeys))
		okFlags := make([]bool, len(pendingKeys))
		jobs := make(chan int, len(pendingKeys))
		for i := range pendingKeys {
			jobs <- i
		}
		close(jobs)
		var wg sync.WaitGroup
		wg.Add(workers)
		for range workers {
			go func() {
				defer wg.Done()
				for idx := range jobs {
					if ctx.Err() != nil {
						return
					}
					c, err := s.getCommitObject(ctx, pendingKeys[idx])
					if err == nil {
						results[idx] = commitSegmentItem{Key: pendingKeys[idx], Commit: c}
						okFlags[idx] = true
					}
				}
			}()
		}
		wg.Wait()
		for i, item := range results {
			if !okFlags[i] {
				continue
			}
			if v := item.Commit.Version; v >= minVersion && v <= maxVersion {
				if _, exists := out[v]; !exists {
					out[v] = item
				}
			}
		}
	}
	if len(out) >= neededCount {
		return out, nil
	}

	// 2. Scan S3 commits/ ONLY for versions still missing from liveManifest (e.g., pre-compaction history),
	// skipping any key/segment outside [minVersion, maxVersion] or already populated.
	commitPrefix := s.commitPrefix(tenantID)
	segPrefix := s.commitSegmentPrefix(tenantID)
	objects, err := s.Objects.List(ctx, commitPrefix)
	if err != nil {
		return nil, err
	}
	for _, obj := range objects {
		if strings.HasPrefix(obj.Key, segPrefix) {
			if first, last, ok := commitSegmentIdentityFromKey(obj.Key); ok {
				if last < minVersion || first > maxVersion {
					continue
				}
				allHave := true
				for v := max(first, minVersion); v <= min(last, maxVersion); v++ {
					if _, exists := out[v]; !exists {
						allHave = false
						break
					}
				}
				if allHave {
					continue
				}
			}
			items, err := s.loadCommitSegment(ctx, tenantID, CommitSegmentRef{Key: obj.Key})
			if err != nil {
				continue
			}
			for _, item := range items {
				if v := item.Commit.Version; v >= minVersion && v <= maxVersion {
					if _, exists := out[v]; !exists {
						out[v] = item
					}
				}
			}
			continue
		}
		if ver, _, ok := commitIdentityFromKey(obj.Key); ok {
			if ver < minVersion || ver > maxVersion {
				continue
			}
			if _, exists := out[ver]; exists {
				continue
			}
		}
		c, err := s.getCommitObject(ctx, obj.Key)
		if err != nil {
			continue
		}
		if v := c.Version; v >= minVersion && v <= maxVersion {
			if _, exists := out[v]; !exists {
				out[v] = commitSegmentItem{Key: obj.Key, Commit: c}
			}
		}
	}
	return out, nil
}
