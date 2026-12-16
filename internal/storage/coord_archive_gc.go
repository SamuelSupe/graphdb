package storage

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Both the writer and the disaster recovery tool use a timestamp, a
// 16-digit content hash and an 8-digit nonce for checkpoint spill files.
func isWALCheckpointSpill(name string) bool {
	const layout = "00000000000000000000-0000000000000000-00000000.wal"
	if len(name) != len(layout) || name[20] != '-' || name[37] != '-' || !strings.HasSuffix(name, ".wal") {
		return false
	}
	if _, err := strconv.ParseUint(name[:20], 10, 63); err != nil {
		return false
	}
	var buf [8]byte
	_, hashErr := hex.Decode(buf[:], []byte(name[21:37]))
	_, nonceErr := hex.Decode(buf[:4], []byte(name[38:46]))
	return hashErr == nil && nonceErr == nil
}

type archiveMember struct {
	info    ObjectInfo
	rev     uint64
	deleted bool
}

// The recovery reader understands unpadded legacy revision numbers as
// well. Retention must use the same order, regardless of key spelling.
func planArchiveGroup(items []archiveMember, latestSnapshot uint64, report *CoordBlobGCReport, retire func(ObjectInfo) bool) {
	if len(items) == 0 {
		return
	}
	sort.Slice(items, func(i, j int) bool { return items[i].rev < items[j].rev })
	report.Scanned += len(items)
	for i := 1; i < len(items); i++ {
		if items[i-1].rev == items[i].rev {
			// Preserve ambiguous evidence. Recovery will compare values.
			report.Referenced += len(items)
			return
		}
	}
	last := items[len(items)-1]
	unprotected := max(0, len(items)-defaultControlArchiveKeepPerKey)
	if last.deleted {
		unprotected = len(items) - 1
	}
	retired := true
	for _, entry := range items[:unprotected] {
		if !retire(entry.info) {
			retired = false
		}
	}
	// Order is significant. An interruption may remove a prefix of the
	// PUTs but cannot remove their tombstone first.
	if last.deleted && retired && last.rev <= latestSnapshot {
		retire(last.info)
	} else {
		report.Referenced += len(items) - unprotected
	}
}

func (s *CoordinatedObjectStore) saveRetirementTimes(ctx context.Context, key string, meta ObjectMeta, next map[string]time.Time) error {
	if len(next) == 0 && !meta.Exists {
		return nil
	}
	cond := PutCondition{IfNoneMatch: true}
	if meta.Exists {
		if meta.ETag == "" {
			return fmt.Errorf("missing retirement log version")
		}
		cond = PutCondition{IfMatch: meta.ETag}
		if len(next) == 0 {
			err := s.blobs.DeleteConditional(ctx, key, cond)
			if !errors.Is(err, ErrConditionalDeleteUnsupported) {
				return err
			}
			// A conditional empty replacement cannot delete a newer marker.
		}
	}
	raw, err := json.Marshal(next)
	if err != nil {
		return err
	}
	_, err = s.blobs.PutConditional(ctx, key, raw, cond)
	return err
}

// Manifest keys sort by graph version, which may decrease on restore.
// Protect the k newest distinct coordinator revisions seen in this window
// as well. A candidate below this cutoff already has k newer revisions in
// the same page(s), so no future page can put it back in the newest k.
func manifestRevisionCutoff(items []ObjectInfo, keep int) uint64 {
	if keep <= 0 || len(items) <= keep {
		return 0
	}
	revs := make([]uint64, 0, len(items))
	for _, item := range items {
		if r := parseManifestArchiveRev(item.Key); r > 0 {
			revs = append(revs, r)
		}
	}
	if len(revs) == 0 {
		return 0
	}
	sort.Slice(revs, func(i, j int) bool { return revs[i] > revs[j] })
	remaining := keep
	for i, r := range revs {
		if i == 0 || r != revs[i-1] {
			remaining--
			if remaining == 0 {
				return r
			}
		}
	}
	return revs[len(revs)-1]
}
