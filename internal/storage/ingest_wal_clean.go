package storage

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"io"
	"math"
	"path"
	"sync"
)

// A clean stream contains only the acquired lease and, optionally, a single
// watermark frame. Verify a bounded, complete directory twice under that
// lease. Any segment, epoch bump, live record or uncertainty takes the
// ordinary streaming recovery path, with no speculative replay callbacks.
func (w *IngestWAL) cleanCheckpointState(ctx context.Context, acquired acquiredWALStreamLease) *objectWALWriterState {
	list := func() (ObjectInfo, bool) {
		return walCheckpointInventory(ctx, w.objects, w.leaseKey, w.checkpointKey, acquired.meta.ETag)
	}
	info, ok := list()
	if !ok {
		return nil
	}
	var watermark uint64
	var wait sync.WaitGroup
	valid := true
	if info.Key != "" {
		// Verify the bounded payload and the second complete inventory
		// independently against the same ETag under the acquired lease.
		wait.Go(func() { watermark, valid = readWALWatermark(ctx, w.objects, info, acquired.epoch-1) })
	}
	check, ok := list()
	wait.Wait()
	if !ok || !valid || check.Key != info.Key || check.Size != info.Size || check.ETag != info.ETag {
		return nil
	}
	return &objectWALWriterState{
		wal: w, segmentsPrefix: path.Join(w.streamPrefix, "segments") + "/",
		live:      make(map[string]*objectWALLiveRecord),
		ckptMeta:  ObjectMeta{Key: w.checkpointKey, ETag: info.ETag, LastModified: info.LastModified, Exists: info.Key != ""},
		ckptBytes: info.Size, totalBytes: info.Size,
		nextLSN: watermark + 1, nextSeq: 1, writtenLSN: watermark, durableLSN: watermark,
	}
}

func walCheckpointInventory(ctx context.Context, objects ObjectStore, leaseKey, checkpointKey, leaseETag string) (ObjectInfo, bool) {
	items, next, err := listProofPage(ctx, objects, path.Dir(leaseKey)+"/", "", 3)
	if err != nil || next != "" || len(items) > 2 {
		return ObjectInfo{}, false
	}
	var checkpoint ObjectInfo
	var owned bool
	for _, item := range items {
		switch item.Key {
		case leaseKey:
			owned = item.ETag != "" && item.ETag == leaseETag
		case checkpointKey:
			if item.ETag == "" || item.Size <= 0 || item.Size > 4096 {
				return ObjectInfo{}, false
			}
			checkpoint = item
		default:
			return ObjectInfo{}, false
		}
	}
	return checkpoint, owned
}

func readWALWatermark(ctx context.Context, objects ObjectStore, info ObjectInfo, maxEpoch int64) (uint64, bool) {
	reader, err := openFileReaderWithSize(ctx, objects, info.Key, info.Size)
	if err != nil {
		return 0, false
	}
	defer reader.Close()
	tag, tagged := reader.(interface{ ObjectETag() string })
	size, err := reader.Seek(0, io.SeekEnd)
	if err != nil || !tagged || tag.ObjectETag() != info.ETag || size != info.Size {
		return 0, false
	}
	var header [ingestWALHeaderBytes]byte
	if _, err := reader.ReadAt(header[:], 0); err != nil ||
		int64(binary.BigEndian.Uint32(header[16:20])) != size-ingestWALHeaderBytes-ingestWALChecksumBytes {
		return 0, false
	}
	var frame IngestWALRecord
	count := 0
	_, n, err := decodeIngestWALReader(io.NewSectionReader(reader, 0, size), path.Base(info.Key), func(r IngestWALRecord) error {
		count++
		frame = r
		return nil
	})
	var meta objectWALCheckpointMeta
	if err != nil || n != size || count != 1 || frame.Type != IngestWALCheckpointMeta || frame.LSN == math.MaxUint64 ||
		json.Unmarshal(frame.Payload, &meta) != nil || meta.Epoch <= 0 || meta.Epoch > maxEpoch {
		return 0, false
	}
	return frame.LSN, true
}
