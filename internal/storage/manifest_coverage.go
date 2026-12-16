package storage

import (
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

func nextGraphVersion(v int64) (int64, error) {
	if v < 0 || v == math.MaxInt64 {
		return 0, fmt.Errorf("cannot advance graph version %d", v)
	}
	return v + 1, nil
}

func hasVerifiableGraphHash(m Manifest) bool {
	return strings.HasPrefix(m.DataHash, graph.ContentHashAlgorithm+":")
}

// A missing legacy base is encoded as zero, including on a nonempty
// snapshot. Decode the stored checksum before deriving the version. The
// snapshot reader then checks the object's own version against this base.
func manifestSnapshotBase(m Manifest) int64 {
	if m.SnapshotVersion != 0 {
		return m.SnapshotVersion
	}
	if m.SnapshotCatalogKey == "" {
		version, _ := snapshotIdentityFromKey(m.SnapshotKey)
		return version
	}
	const marker = "/snapshots/sharded/v"
	key, ok := strings.CutSuffix(m.SnapshotCatalogKey, "/catalog.parquet")
	i := strings.LastIndex(key, marker)
	if !ok || i < 0 {
		return 0
	}
	text := key[i+len(marker):]
	version, err := strconv.ParseInt(text, 10, 64)
	if err != nil || text != strconv.FormatInt(version, 10) {
		return 0
	}
	return version
}

// checkManifestCoverage checks the declared version range without opening
// each commit. One segment can straddle the compacted snapshot. No two
// references may both supply the same version above that snapshot.
func checkManifestCoverage(m Manifest) error {
	base := manifestSnapshotBase(m)
	if m.Version < 0 || base < 0 || base > m.Version || (base > 0 && m.SnapshotKey == "" && m.SnapshotCatalogKey == "") {
		return fmt.Errorf("invalid snapshot base %d for manifest version %d", base, m.Version)
	}
	cursor := base
	for _, ref := range m.CommitSegments {
		first, last := ref.FirstVersion, ref.LastVersion
		if a, b, ok := commitSegmentIdentityFromKey(ref.Key); ok {
			if first != 0 && first != a || last != 0 && last != b {
				return fmt.Errorf("commit segment version mismatch for %q", ref.Key)
			}
			first, last = a, b
		}
		if first < 1 || last < first || last > m.Version || ref.Count < 0 || ref.Count > 0 && int64(ref.Count) != last-first+1 {
			return fmt.Errorf("invalid commit segment %q range %d..%d at version %d", ref.Key, first, last, m.Version)
		}
		if last <= base {
			continue
		}
		if cursor >= m.Version || max(base+1, first) != cursor+1 {
			return fmt.Errorf("non-contiguous commit segment %q after %d", ref.Key, cursor)
		}
		cursor = last
	}
	for _, key := range m.CommitKeys {
		v, id, ok := commitIdentityFromKey(key)
		if !ok || v <= 0 {
			return fmt.Errorf("invalid commit key %q", key)
		}
		if v <= base {
			continue
		}
		if cursor >= m.Version || v != cursor+1 {
			return fmt.Errorf("non-contiguous commit version %d after %d in %q", v, cursor, key)
		}
		if v == m.Version && m.HeadCommitID != "" && id != m.HeadCommitID {
			return fmt.Errorf("head commit identity mismatch for %q", key)
		}
		cursor = v
	}
	if cursor != m.Version {
		return fmt.Errorf("manifest version mismatch: manifest version %d referenced through %d", m.Version, cursor)
	}
	return nil
}

// A segment name commits to a range, not to the identity of its final
// commit. Check a declared head when the segment carrying it is opened.
func checkSegmentHead(m Manifest, items []commitSegmentItem) error {
	if m.HeadCommitID == "" || m.Version <= m.SnapshotVersion || len(items) == 0 {
		return nil
	}
	last := items[len(items)-1].Commit
	if last.Version == m.Version && last.ID != m.HeadCommitID {
		return fmt.Errorf("head commit identity mismatch at version %d: segment ends with %q, manifest declares %q", m.Version, last.ID, m.HeadCommitID)
	}
	return nil
}
