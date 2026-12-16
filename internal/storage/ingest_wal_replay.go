package storage

import (
	"context"
	"fmt"
	"math"
)

// objectWALReplay checks the same contiguous suffix for the stream owner and
// for orphan recovery. A legacy pruned stream may start above one without
// a checkpoint. Once a predecessor is known, a gap or overlap is ambiguous.
type objectWALReplay struct {
	watermark     uint64
	through       uint64
	hasCheckpoint bool
	apply         func(IngestWALRecord) error
}

func (r *objectWALReplay) accept(rec IngestWALRecord) error {
	if rec.LSN <= r.watermark {
		return nil
	}
	if (r.hasCheckpoint || r.through > 0) && (r.through == math.MaxUint64 || rec.LSN != r.through+1) {
		return fmt.Errorf("%w: non-contiguous WAL at %q, LSN %d after %d", ErrIngestWALCorrupt, rec.Segment, rec.LSN, r.through)
	}
	if err := r.apply(rec); err != nil {
		return err
	}
	r.through = rec.LSN
	return nil
}

// Stream the current epoch. Only older segments with a known upper bound
// need buffering. Discard a superseded upload as a unit before checking
// continuity, even when it starts below the new epoch's first LSN.
func (r *objectWALReplay) segment(ctx context.Context, objects ObjectStore, seg parsedObjectWALSegment, upper uint64) (meta objectWALSegmentMeta, stale bool, err error) {
	var pending []IngestWALRecord
	visit := r.accept
	if upper != 0 {
		visit = func(rec IngestWALRecord) error {
			pending = append(pending, rec)
			return nil
		}
	}
	ctx = withObjectSizeHint(ctx, seg.info.Key, seg.info.Size)
	last, n, found, err := decodeObjectWALKey(ctx, objects, seg.info.Key, visit)
	if err != nil {
		return meta, false, err
	}
	if !found {
		return meta, false, fmt.Errorf("%w: listed WAL segment %q disappeared", ErrIngestWALCorrupt, seg.info.Key)
	}
	if upper != 0 && last >= upper {
		return meta, true, nil
	}
	for _, rec := range pending {
		if err := r.accept(rec); err != nil {
			return meta, false, err
		}
	}
	return objectWALSegmentMeta{epoch: seg.epoch, seq: seg.seq, firstLSN: seg.firstLSN, lastLSN: last, key: seg.info.Key, bytes: n}, false, nil
}
