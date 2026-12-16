package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path"
	"sort"
	"strings"
)

// A bundle provides its value inline. Standalone archives are opened only
// if their revision wins. A retry may put the same value in both formats.
type archivedControl struct {
	key     string
	data    []byte
	rev     uint64
	deleted bool
	ties    []archivedControl
}

func (old archivedControl) merge(next archivedControl) archivedControl {
	if next.rev > old.rev {
		return next
	}
	if next.rev == old.rev {
		old.ties = append(old.ties, next)
	}
	return old
}

func (a archivedControl) read(ctx context.Context, blobs ObjectStore, logicalKey string) ([]byte, error) {
	raw := a.data
	if !a.deleted && a.key != "" {
		var err error
		raw, err = blobs.Get(ctx, a.key)
		if err != nil {
			return nil, fmt.Errorf("coord rebuild: read archive %q: %w", a.key, err)
		}
	}
	for _, other := range a.ties {
		value, err := other.read(ctx, blobs, logicalKey)
		if err != nil {
			return nil, err
		}
		if other.deleted != a.deleted || !bytes.Equal(raw, value) {
			return nil, fmt.Errorf("coord rebuild: conflicting archives for %q at revision %d", logicalKey, a.rev)
		}
	}
	return raw, nil
}

// Listing returns an entire subtree. Snapshot and individual manifest
// archives are direct children of their owning directory only.
func directArchiveChildren(items []ObjectInfo, prefix string) []ObjectInfo {
	var direct []ObjectInfo
	for i, item := range items {
		if !directObjectChild(prefix, item.Key) {
			if direct == nil {
				direct = make([]ObjectInfo, i, len(items)-1)
				copy(direct, items[:i])
			}
		} else if direct != nil {
			direct = append(direct, item)
		}
	}
	if direct == nil {
		return items
	}
	return direct
}

// Missing or invalid metadata still consumes its observed revision. The
// report records when recovery had to fall back to an earlier valid image.
func selectRecoveryMetadata(ctx context.Context, blobs ObjectStore, tenantID string, items []ObjectInfo, after uint64) (archivedControl, uint64, int, error) {
	files := make([]archivedControl, 0, len(items))
	for _, item := range items {
		if !strings.HasSuffix(item.Key, ".parquet") {
			continue
		}
		r := parseLeadingUint64(path.Base(item.Key))
		if r > after {
			files = append(files, archivedControl{key: item.Key, rev: r})
		}
	}
	sort.Slice(files, func(i, j int) bool {
		if files[i].rev != files[j].rev {
			return files[i].rev > files[j].rev
		}
		return files[i].key > files[j].key
	})
	var observed uint64
	var skipped int
	for i := 0; i < len(files); {
		head := files[i]
		observed = max(observed, head.rev)
		i++
		for i < len(files) && files[i].rev == head.rev {
			head = head.merge(files[i])
			i++
		}
		raw, err := head.read(ctx, blobs, tenantID+"/metadata.parquet")
		if errors.Is(err, ErrNotFound) && len(head.ties) == 0 {
			skipped++
			continue
		}
		if err != nil {
			return archivedControl{}, observed, skipped, err
		}
		if meta, err := decodeParquetTenantMetadata(ctx, raw); err == nil && meta.TenantID == tenantID {
			head.data = raw
			return head, observed, skipped, nil
		}
		if err := ctx.Err(); err != nil {
			return archivedControl{}, observed, skipped, err
		}
		skipped++
	}
	return archivedControl{}, observed, skipped, nil
}
