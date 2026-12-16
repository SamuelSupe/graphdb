package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path"
	"sort"
	"strconv"
	"strings"
)

type recoveryManifest struct {
	key      string
	data     []byte
	manifest Manifest
	rev      uint64
}

type recoveryManifestSet struct {
	best             *recoveryManifest
	observedRevision uint64
	observedEpoch    int64
	skipped          int
	indexHistory     recoveryIndexHistory
}

// Walk backwards from the selected head, in coordinator revision order.
// A decrease in graph version moving forward starts a new index history.
// Once the newest reset is found, earlier transitions cannot weaken it.
type recoveryIndexHistory struct {
	oldestRevision uint64
	oldestVersion  int64
	resetRevision  uint64
}

func (h *recoveryIndexHistory) prepend(revision uint64, version int64) {
	if revision == 0 || h.resetRevision != 0 || h.oldestRevision != 0 && revision >= h.oldestRevision {
		return
	}
	if h.oldestRevision != 0 && version > h.oldestVersion {
		h.resetRevision = h.oldestRevision
		return
	}
	h.oldestRevision, h.oldestVersion = revision, version
}

// Current archives encode version-rREV-eEPOCH-sSNAPSHOT-hash. Only the
// coordinator revision orders writes across restores. With older unnumbered
// archives we can compare graph versions only within the legacy set.
func selectRecoveryManifest(ctx context.Context, blobs ObjectStore, tenant string, infos []ObjectInfo, after uint64, exists map[string]bool) (recoveryManifestSet, error) {
	var result recoveryManifestSet
	type archive struct {
		key        string
		revision   uint64
		epochKnown bool
	}
	files := make([]archive, 0, len(infos))
	for _, info := range infos {
		if !strings.HasSuffix(info.Key, ".parquet") {
			continue
		}
		f := archive{key: info.Key, revision: parseManifestArchiveRev(info.Key)}
		result.observedRevision = max(result.observedRevision, f.revision)
		parts := strings.SplitN(path.Base(f.key), "-", 5)
		if len(parts) == 5 && strings.HasPrefix(parts[1], "r") && strings.HasPrefix(parts[2], "e") {
			if epoch, err := strconv.ParseInt(parts[2][1:], 10, 64); err == nil && epoch >= 0 {
				f.epochKnown = true
				result.observedEpoch = max(result.observedEpoch, epoch)
			}
		}
		files = append(files, f)
	}
	sort.Slice(files, func(i, j int) bool {
		if files[i].revision != files[j].revision {
			return files[i].revision > files[j].revision
		}
		return files[i].key > files[j].key
	})
	var seenRevision uint64
	var seenPayload []byte
	for _, f := range files {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		covered := after > 0 && f.revision <= after
		older := result.best != nil && result.best.rev > f.revision
		if older && !covered {
			// Version headers are sufficient to rule out an old index. Do
			// not fetch covered graph bodies just to compare their versions.
			if version, ok := parseManifestArchiveVersion("", path.Base(f.key)); ok {
				result.indexHistory.prepend(f.revision, version)
			}
		}
		// An older named epoch still fences the next writer. Its payload
		// cannot win, so do not download it simply to read that epoch.
		if f.epochKnown && (covered || older) {
			continue
		}
		raw, err := blobs.Get(ctx, f.key)
		if errors.Is(err, ErrNotFound) {
			result.skipped++
			continue
		}
		if err != nil {
			return result, fmt.Errorf("coord rebuild: read manifest archive %q: %w", f.key, err)
		}
		m, err := decodeParquetManifest(ctx, raw)
		if err != nil || m.TenantID != tenant {
			if ctx.Err() != nil {
				return result, ctx.Err()
			}
			result.skipped++
			continue
		}
		result.observedEpoch = max(result.observedEpoch, m.WriterFenceEpoch)
		if covered || older {
			continue
		}
		// The coordinator assigns a single payload per key and revision.
		// Detect a conflict before testing references so a missing object
		// cannot make the outcome depend on filename ordering.
		if f.revision > 0 {
			if f.revision == seenRevision {
				if !bytes.Equal(seenPayload, raw) {
					return result, fmt.Errorf("coord rebuild: conflicting manifests for %q at revision %d", tenant, f.revision)
				}
				continue
			}
			seenRevision, seenPayload = f.revision, raw
		} else if prev := result.best; prev != nil && !legacyManifestNewer(m, prev.manifest) {
			continue
		}
		intact, err := manifestReferencesIntactOnDemand(ctx, blobs, m, exists)
		if err != nil {
			return result, fmt.Errorf("coord rebuild: verify manifest %q references: %w", f.key, err)
		}
		if !intact {
			result.skipped++
			continue
		}
		result.best = &recoveryManifest{key: f.key, data: raw, manifest: m, rev: f.revision}
		result.indexHistory.prepend(f.revision, m.Version)
	}
	return result, nil
}

func legacyManifestNewer(a, b Manifest) bool {
	if a.Version != b.Version {
		return a.Version > b.Version
	}
	if a.WriterFenceEpoch != b.WriterFenceEpoch {
		return a.WriterFenceEpoch > b.WriterFenceEpoch
	}
	if a.SnapshotVersion != b.SnapshotVersion {
		return a.SnapshotVersion > b.SnapshotVersion
	}
	return a.UpdatedAt.After(b.UpdatedAt)
}
