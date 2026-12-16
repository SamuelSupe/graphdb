package storage

import (
	"bytes"
	"context"
	"io"
)

type snapshotReadSource struct {
	allowCache bool
	pack       *snapshotPackSource
}

func (s *TenantStore) snapshotSource(parts int, allowCache bool) snapshotReadSource {
	src := snapshotReadSource{allowCache: allowCache}
	if parts > 1 {
		src.pack = &snapshotPackSource{ObjectStore: s.Objects}
	}
	return src
}

func (src snapshotReadSource) objects(objects ObjectStore) ObjectStore {
	if src.pack != nil {
		return src.pack
	}
	return objects
}

// A job visits adjacent logical shards of just one physical object in order.
// Fetch a bounded pack once, after decode admission. Release the underlying
// read before waiting for another decode or single-flight result.
type snapshotPackSource struct {
	ObjectStore
	key  string
	data []byte
}

func (src *snapshotPackSource) OpenReaderWithSize(ctx context.Context, key string, size int64) (fileReader, error) {
	if size <= 0 || size > snapshotPackBytes {
		return openFileReaderWithSize(ctx, src.ObjectStore, key, size)
	}
	if src.key != key || int64(len(src.data)) != size {
		f, err := openFileReaderWithSize(ctx, src.ObjectStore, key, size)
		if err != nil {
			return nil, err
		}
		defer f.Close()
		data := make([]byte, size)
		if _, err := io.ReadFull(io.NewSectionReader(f, 0, size), data); err != nil {
			return nil, err
		}
		src.key = key
		src.data = data
	}
	return &managedFileReader{ReaderAtSeeker: bytes.NewReader(src.data), ctx: ctx, close: func() error { return nil }}, nil
}

func (src *snapshotPackSource) OpenReader(ctx context.Context, key string) (fileReader, error) {
	return openFileReader(ctx, src.ObjectStore, key)
}

func snapshotObjectStarts(c ShardedSnapshotCatalog) []int {
	n := len(c.EntityPages) + len(c.EdgeShards)
	starts := make([]int, 0, n+1)
	for i, p := range c.EntityPages {
		if i == 0 || p.Key != c.EntityPages[i-1].Key {
			starts = append(starts, i)
		}
	}
	for i, e := range c.EdgeShards {
		if i == 0 || e.Key != c.EdgeShards[i-1].Key {
			starts = append(starts, i+len(c.EntityPages))
		}
	}
	return append(starts, n)
}
