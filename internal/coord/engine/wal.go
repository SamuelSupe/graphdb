package engine

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/coord"
)

const (
	walMagic                         = "GCW2"
	walFormatVersion                 = uint8(2)
	walHeaderBytes                   = coord.FrameHeaderSize
	walCRCBytes                      = coord.FrameCRCSize
	walMaxFrameBytes                 = 32 << 20
	maxSnapshotDecompressedBytes     = 256 << 20
	minSnapshotEntryBytes            = 40 // key/value lengths, revision and three timestamps
	walFilePrefix                    = "wal."
	walFileSuffix                    = ".log"
	snapMagic                        = "GCS2"
	snapFormatVersion                = uint8(2)
	snapshotFilePrefix               = "snapshot."
	snapshotFileSuffix               = ".snap.gz"
	snapshotRestoreEpochSafetyMargin = int64(1000)
)

var (
	ErrWALCorrupt       = errors.New("coord: WAL file is corrupt")
	errSnapshotTooLarge = fmt.Errorf("coord: snapshot exceeds max decompressed size %d", maxSnapshotDecompressedBytes)
)

type walOpType uint8

const (
	walOpPut walOpType = iota + 1
	walOpDelete
	walOpLease
)

type walRecord struct {
	Type     walOpType
	Revision uint64
	Key      string
	Entry    coord.Entry
	Lease    coord.Lease
	MaxEpoch int64
	Updated  time.Time
}

type snapshotPayload struct {
	Revision  uint64
	CreatedAt time.Time
	Entries   []coord.Entry
	Leases    map[string]coord.Lease
	MaxEpochs map[string]int64
}

type DecodedSnapshot = snapshotPayload

func appendWALFrame(dst []byte, rec walRecord) ([]byte, error) {
	var w coord.BinWriter
	w.U64(rec.Revision)
	switch rec.Type {
	case walOpPut:
		w.Entry(rec.Entry)
	case walOpDelete:
		w.Time(rec.Updated)
		w.Str(rec.Key)
	case walOpLease:
		w.U64(uint64(rec.MaxEpoch))
		w.Lease(rec.Lease)
	default:
		return dst, fmt.Errorf("coord: unknown WAL op %d", rec.Type)
	}
	if len(w.B) <= 0 || len(w.B) > walMaxFrameBytes {
		return dst, fmt.Errorf("coord: WAL payload length %d out of range", len(w.B))
	}
	return coord.WrapFrame(dst, walMagic, walFormatVersion, byte(rec.Type), w.B), nil
}

func decodeWALPayload(op walOpType, payload []byte) (walRecord, error) {
	r := coord.BinReader{B: payload}
	rec := walRecord{Type: op, Revision: r.U64()}
	switch op {
	case walOpPut:
		rec.Entry = r.Entry()
		rec.Entry.Revision = rec.Revision
	case walOpDelete:
		rec.Updated, rec.Key = r.Time(), r.Str()
	case walOpLease:
		rec.MaxEpoch, rec.Lease = int64(r.U64()), r.Lease()
	default:
		return walRecord{}, ErrWALCorrupt
	}
	if r.Err != nil || r.Pos != len(payload) {
		return walRecord{}, ErrWALCorrupt
	}
	return rec, nil
}

type walLog struct {
	dir      string
	seq      uint64
	file     *os.File
	fileSize atomic.Int64
	poisoned atomic.Bool
	onFsync  func(time.Duration)
	writeFn  func([]byte) (int, error)
	syncFn   func() error
}

func openWAL(dir string, onFsync func(time.Duration)) (*walLog, error) {
	files, err := listNumberedFiles(dir, walFilePrefix, walFileSuffix)
	if err != nil {
		return nil, err
	}
	seq := uint64(1)
	if len(files) > 0 {
		seq = files[len(files)-1].num
	}
	walPath := filepath.Join(dir, fmt.Sprintf("%s%020d%s", walFilePrefix, seq, walFileSuffix))
	_, statErr := os.Stat(walPath)
	existed := statErr == nil
	f, err := os.OpenFile(walPath, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o600)
	if err != nil {
		return nil, fmt.Errorf("coord: open WAL: %w", err)
	}
	if !existed {
		coord.SyncDir(dir)
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	w := &walLog{dir: dir, seq: seq, file: f, onFsync: onFsync}
	w.fileSize.Store(info.Size())
	return w, nil
}

func (w *walLog) Size() int64 { return w.fileSize.Load() }

func (w *walLog) rollbackTo(prevSize int64) {
	if err := w.file.Truncate(prevSize); err != nil {
		w.poisoned.Store(true)
		return
	}
	if _, err := w.file.Seek(prevSize, io.SeekStart); err != nil {
		w.poisoned.Store(true)
	}
}

func (w *walLog) WriteBatch(data []byte) error {
	if len(data) == 0 {
		return nil
	}
	if w.poisoned.Load() {
		return fmt.Errorf("%w: prior WAL rollback failed", ErrWALCorrupt)
	}
	prevSize, started := w.fileSize.Load(), time.Now()
	var err error
	var n int
	if w.writeFn != nil {
		n, err = w.writeFn(data)
	} else {
		n, err = w.file.Write(data)
	}
	if err == nil && n != len(data) {
		err = io.ErrShortWrite
	}
	if err != nil {
		w.rollbackTo(prevSize)
		return fmt.Errorf("coord: write WAL: %w", err)
	}
	if w.syncFn != nil {
		err = w.syncFn()
	} else {
		err = coord.Fdatasync(w.file)
	}
	if err != nil {
		w.rollbackTo(prevSize)
		return fmt.Errorf("coord: fdatasync WAL: %w", err)
	}
	w.fileSize.Add(int64(len(data)))
	if w.onFsync != nil {
		w.onFsync(time.Since(started))
	}
	return nil
}

func (w *walLog) RotateOnly() (uint64, error) {
	sealedSeq := w.seq
	nextSeq := sealedSeq + 1
	nextFile, err := os.OpenFile(filepath.Join(w.dir, fmt.Sprintf("%s%020d%s", walFilePrefix, nextSeq, walFileSuffix)), os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o600)
	if err != nil {
		return 0, fmt.Errorf("coord: rotate WAL: %w", err)
	}
	_ = w.file.Close()
	w.file, w.seq = nextFile, nextSeq
	w.fileSize.Store(0)
	coord.SyncDir(w.dir)
	return sealedSeq, nil
}

func (w *walLog) Close() error {
	if w == nil || w.file == nil {
		return nil
	}
	err := w.file.Close()
	w.file = nil
	return err
}

func replayWALFile(filePath string, allowTailTruncate bool, apply func(walRecord) error) (int, bool, error) {
	f, err := os.OpenFile(filePath, os.O_RDWR, 0o600)
	if err != nil {
		return 0, false, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return 0, false, err
	}
	fileSize, offset, replayed := info.Size(), int64(0), 0
	var header [walHeaderBytes]byte
	var body []byte
	for offset < fileSize {
		if rem := fileSize - offset; rem < walHeaderBytes {
			partial := make([]byte, rem)
			if _, err := io.ReadFull(f, partial); err != nil {
				return replayed, false, err
			}
			if !allowTailTruncate || string(partial[:min(len(partial), len(walMagic))]) != walMagic[:min(len(partial), len(walMagic))] {
				return replayed, false, fmt.Errorf("%w: invalid tail at %d in %q", ErrWALCorrupt, offset, filePath)
			}
			if err := f.Truncate(offset); err != nil {
				return replayed, false, err
			}
			_ = coord.Fdatasync(f)
			return replayed, true, nil
		}
		if _, err := io.ReadFull(f, header[:]); err != nil {
			return replayed, false, err
		}
		op, payloadLen, ok := coord.VerifyFrameHeader(header, walMagic, walFormatVersion, walMaxFrameBytes)
		if !ok {
			return replayed, false, fmt.Errorf("%w: bad header at %d in %q", ErrWALCorrupt, offset, filePath)
		}
		frameBytes := int64(walHeaderBytes) + payloadLen + walCRCBytes
		if offset+frameBytes > fileSize {
			if !allowTailTruncate {
				return replayed, false, fmt.Errorf("%w: truncated non-final WAL %q at %d", ErrWALCorrupt, filePath, offset)
			}
			if err := f.Truncate(offset); err != nil {
				return replayed, false, err
			}
			_ = coord.Fdatasync(f)
			return replayed, true, nil
		}
		need := int(payloadLen) + walCRCBytes
		if cap(body) < need {
			body = make([]byte, need)
		} else {
			body = body[:need]
		}
		if _, err := io.ReadFull(f, body); err != nil {
			return replayed, false, err
		}
		if crc32.Update(crc32.ChecksumIEEE(header[:]), crc32.IEEETable, body[:payloadLen]) != binary.BigEndian.Uint32(body[payloadLen:]) {
			return replayed, false, fmt.Errorf("%w: CRC mismatch at %d in %q", ErrWALCorrupt, offset, filePath)
		}
		rec, err := decodeWALPayload(walOpType(op), body[:payloadLen])
		if err != nil {
			return replayed, false, err
		}
		if err := apply(rec); err != nil {
			return replayed, false, err
		}
		replayed++
		offset += frameBytes
	}
	return replayed, false, nil
}

func encodeSnapshotBinary(p snapshotPayload) ([]byte, error) {
	return encodeSnapshotBinaryWithLimit(p, maxSnapshotDecompressedBytes)
}

func encodeSnapshotBinaryWithLimit(p snapshotPayload, maxBytes int64) ([]byte, error) {
	if maxBytes <= 0 {
		maxBytes = maxSnapshotDecompressedBytes
	}
	// Avoid allocating the entire buffer when the entries alone exceed the
	// restore limit. Check the final payload too, including leases and epochs.
	var entryBytes uint64
	for _, e := range p.Entries {
		entryBytes += minSnapshotEntryBytes + uint64(len(e.Key)) + uint64(len(e.Value))
	}
	if entryBytes > uint64(maxBytes) {
		return nil, fmt.Errorf("%w (limit %d)", errSnapshotTooLarge, maxBytes)
	}
	w := coord.BinWriter{B: make([]byte, 0, 128+entryBytes)}
	w.B = append(w.B, snapMagic...)
	w.U8(snapFormatVersion)
	w.U64(p.Revision)
	w.Time(p.CreatedAt)
	w.U32(uint32(len(p.Entries)))
	for _, e := range p.Entries {
		w.Entry(e)
	}
	w.U32(uint32(len(p.Leases)))
	for _, l := range p.Leases {
		w.Lease(l)
	}
	w.U32(uint32(len(p.MaxEpochs)))
	for ns, ep := range p.MaxEpochs {
		w.Str(ns)
		w.U64(uint64(ep))
	}
	if int64(len(w.B)) > maxBytes {
		return nil, fmt.Errorf("%w (limit %d)", errSnapshotTooLarge, maxBytes)
	}
	var out bytes.Buffer
	gz, err := gzip.NewWriterLevel(&out, gzip.BestSpeed)
	if err != nil {
		return nil, err
	}
	if _, err := gz.Write(w.B); err != nil {
		_ = gz.Close()
		return nil, err
	}
	if err := gz.Close(); err != nil {
		return nil, err
	}
	return out.Bytes(), nil
}

func decodeSnapshotBinary(data []byte) (snapshotPayload, error) {
	return decodeSnapshotBinaryWithLimit(data, maxSnapshotDecompressedBytes)
}

func decodeSnapshotBinaryWithLimit(data []byte, maxBytes int64) (snapshotPayload, error) {
	if maxBytes <= 0 {
		maxBytes = maxSnapshotDecompressedBytes
	}
	gz, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		return snapshotPayload{}, err
	}
	defer gz.Close()
	raw, err := io.ReadAll(io.LimitReader(gz, maxBytes+1))
	if err != nil {
		return snapshotPayload{}, err
	}
	if int64(len(raw)) > maxBytes {
		return snapshotPayload{}, fmt.Errorf("%w (limit %d)", errSnapshotTooLarge, maxBytes)
	}
	if len(raw) < 5 || string(raw[0:4]) != snapMagic || raw[4] != snapFormatVersion {
		return snapshotPayload{}, fmt.Errorf("coord: invalid snapshot header")
	}
	r := coord.BinReader{B: raw, Pos: 5}
	p := snapshotPayload{Revision: r.U64(), CreatedAt: r.Time(), Leases: make(map[string]coord.Lease), MaxEpochs: make(map[string]int64)}
	nEntries := uint64(r.U32())
	if r.Err != nil || nEntries > uint64(len(r.B)-r.Pos)/minSnapshotEntryBytes {
		return snapshotPayload{}, io.ErrUnexpectedEOF
	}
	p.Entries = make([]coord.Entry, 0, min(int(nEntries), 4096))
	for range nEntries {
		p.Entries = append(p.Entries, r.Entry())
		if r.Err != nil {
			return snapshotPayload{}, r.Err
		}
	}
	nLeases := uint64(r.U32())
	if r.Err != nil || nLeases > uint64(len(r.B)-r.Pos)/36 {
		return snapshotPayload{}, io.ErrUnexpectedEOF
	}
	for range nLeases {
		l := r.Lease()
		if r.Err != nil {
			return snapshotPayload{}, r.Err
		}
		if _, exists := p.Leases[l.Namespace]; exists {
			return snapshotPayload{}, fmt.Errorf("coord: duplicate snapshot lease %q", l.Namespace)
		}
		p.Leases[l.Namespace] = l
	}
	nEpochs := uint64(r.U32())
	if r.Err != nil || nEpochs > uint64(len(r.B)-r.Pos)/12 {
		return snapshotPayload{}, io.ErrUnexpectedEOF
	}
	for range nEpochs {
		ns := r.Str()
		ep := int64(r.U64())
		if r.Err != nil {
			return snapshotPayload{}, r.Err
		}
		if _, exists := p.MaxEpochs[ns]; exists {
			return snapshotPayload{}, fmt.Errorf("coord: duplicate snapshot watermark %q", ns)
		}
		p.MaxEpochs[ns] = ep
	}
	if r.Pos != len(raw) {
		return snapshotPayload{}, fmt.Errorf("coord: unexpected trailing snapshot data")
	}
	if err := validateSnapshotPayload(p); err != nil {
		return snapshotPayload{}, err
	}
	return p, nil
}

// A snapshot replaces the entire live map. Check the prefix and ownership
// before any key can be overwritten or any watcher can be closed.
func validateSnapshotPayload(p snapshotPayload) error {
	if !validCoordTime(p.CreatedAt) {
		return fmt.Errorf("coord: snapshot timestamp is outside the durable time range")
	}
	if p.Revision > coord.MaxDurableRevision {
		return fmt.Errorf("coord: invalid durable snapshot revision %d", p.Revision)
	}
	seen := make(map[string]struct{}, len(p.Entries))
	for _, e := range p.Entries {
		if e.Key == "" || e.Revision == 0 || e.Revision > p.Revision ||
			!validCoordTime(e.CreatedAt) || !validCoordTime(e.UpdatedAt) || !validCoordTime(e.ExpiresAt) {
			return fmt.Errorf("coord: invalid entry %q at revision %d in snapshot %d", e.Key, e.Revision, p.Revision)
		}
		if _, exists := seen[e.Key]; exists {
			return fmt.Errorf("coord: duplicate snapshot entry %q", e.Key)
		}
		seen[e.Key] = struct{}{}
	}
	for ns, l := range p.Leases {
		if ns == "" || ns != l.Namespace || l.FenceEpoch < 0 || !validCoordTime(l.ExpiresAt) ||
			!validCoordTime(l.UpdatedAt) || (!l.UpdatedAt.IsZero() && l.UpdatedAt.UnixNano() < 0) {
			return fmt.Errorf("coord: invalid snapshot lease %q", ns)
		}
	}
	for ns, ep := range p.MaxEpochs {
		if ns == "" || ep < 0 {
			return fmt.Errorf("coord: invalid snapshot watermark %q", ns)
		}
	}
	return nil
}

func DecodeSnapshot(data []byte) (DecodedSnapshot, error) { return decodeSnapshotBinary(data) }

type numberedFile struct {
	num  uint64
	path string
}

func listNumberedFiles(dir, prefix, suffix string) ([]numberedFile, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	var out []numberedFile
	for _, de := range entries {
		name := de.Name()
		if !de.IsDir() && strings.HasPrefix(name, prefix) && strings.HasSuffix(name, suffix) {
			if n, err := strconv.ParseUint(strings.TrimSuffix(strings.TrimPrefix(name, prefix), suffix), 10, 64); err == nil {
				out = append(out, numberedFile{num: n, path: filepath.Join(dir, name)})
			}
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].num < out[j].num })
	return out, nil
}

func WriteLocalSnapshotFile(dataDir string, rev uint64, data []byte) error {
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		return err
	}
	return coord.AtomicWriteFile(filepath.Join(dataDir, fmt.Sprintf("%s%020d%s", snapshotFilePrefix, rev, snapshotFileSuffix)), data)
}

func S3SnapshotPrefix(prefix string) string {
	if clean := strings.Trim(strings.TrimSpace(prefix), "/"); clean != "" {
		return path.Join(clean, "coord", "snapshots") + "/"
	}
	return "coord/snapshots/"
}

func BuildSnapshotBytes(rev uint64, entries []coord.Entry, leases map[string]coord.Lease, maxEpochs map[string]int64, now time.Time) ([]byte, error) {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	if leases == nil {
		leases = map[string]coord.Lease{}
	}
	if maxEpochs == nil {
		maxEpochs = map[string]int64{}
	}
	p := snapshotPayload{Revision: rev, CreatedAt: now, Entries: entries, Leases: leases, MaxEpochs: maxEpochs}
	if err := validateSnapshotPayload(p); err != nil {
		return nil, err
	}
	return encodeSnapshotBinary(p)
}

func (e *Engine) recoverLocal() error {
	if snaps, err := listNumberedFiles(e.cfg.DataDir, snapshotFilePrefix, snapshotFileSuffix); err != nil {
		return err
	} else if len(snaps) > 0 {
		data, err := os.ReadFile(snaps[len(snaps)-1].path)
		if err != nil {
			return err
		}
		p, err := decodeSnapshotBinaryWithLimit(data, e.maxSnapshotBytes())
		if err != nil {
			return err
		}
		if p.Revision != snaps[len(snaps)-1].num {
			return fmt.Errorf("coord: snapshot filename revision %d does not match contents %d", snaps[len(snaps)-1].num, p.Revision)
		}
		e.loadSnapshotPayload(p)
	}
	// A crash between publishing the snapshot and deleting sealed files
	// can leave a covered prefix. Never skip a duplicate in the new suffix.
	base := e.revision
	apply := func(rec walRecord) error {
		if e.revision == base && rec.Revision > 0 && rec.Revision <= base {
			return nil
		}
		return e.applyWALRecordOnRecover(rec)
	}
	walFiles, err := listNumberedFiles(e.cfg.DataDir, walFilePrefix, walFileSuffix)
	if err != nil {
		return err
	}
	for i, wf := range walFiles {
		replayed, truncated, err := replayWALFile(wf.path, i == len(walFiles)-1, apply)
		if err != nil {
			return err
		}
		if truncated && e.cfg.Logger != nil {
			e.cfg.Logger("coord_wal_truncated_tail", map[string]any{"file": wf.path, "replayed": replayed})
		}
	}
	return nil
}

func (e *Engine) Snapshot(ctx context.Context) ([]byte, uint64, error) {
	return e.snapshotWithFilter(ctx, true)
}

// SnapshotRaw captures all entries without local wall-clock expiration filtering
// so Raft replicas produce deterministic snapshots across clock skew.
func (e *Engine) SnapshotRaw(ctx context.Context) ([]byte, uint64, error) {
	return e.snapshotWithFilter(ctx, false)
}

func (e *Engine) snapshotWithFilter(ctx context.Context, filterExpired bool) ([]byte, uint64, error) {
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	e.mu.RLock()
	if e.closed {
		e.mu.RUnlock()
		return nil, 0, coord.ErrUnavailable
	}
	p := e.captureSnapshotLocked(e.now(), filterExpired)
	e.mu.RUnlock()
	raw, err := encodeSnapshotBinaryWithLimit(p, e.maxSnapshotBytes())
	return raw, p.Revision, err
}

func (e *Engine) CompactLocal(ctx context.Context) error {
	if e.cfg.Storage != StorageLocal || e.wal == nil {
		return nil
	}
	e.compactMu.Lock()
	defer e.compactMu.Unlock()
	req := commitReq{ctx: ctx, kind: cmdCompactPrepare}
	if err := e.submit(ctx, &req); err != nil {
		return err
	}
	data, err := encodeSnapshotBinaryWithLimit(req.compactSnap, e.maxSnapshotBytes())
	if err != nil {
		return err
	}
	if err := WriteLocalSnapshotFile(e.cfg.DataDir, req.compactSnap.Revision, data); err != nil {
		return err
	}
	if files, err := listNumberedFiles(e.cfg.DataDir, walFilePrefix, walFileSuffix); err == nil {
		for _, wf := range files {
			if wf.num <= req.compactSealedSeq {
				_ = os.Remove(wf.path)
			}
		}
	}
	if snaps, err := listNumberedFiles(e.cfg.DataDir, snapshotFilePrefix, snapshotFileSuffix); err == nil && len(snaps) > 2 {
		for _, old := range snaps[:len(snaps)-2] {
			_ = os.Remove(old.path)
		}
	}
	coord.SyncDir(e.cfg.DataDir)
	return nil
}

func (e *Engine) BackupSnapshotToS3(ctx context.Context) error {
	if e.cfg.BackupStore == nil {
		return nil
	}
	e.mu.RLock()
	curRev := e.revision
	e.mu.RUnlock()
	if curRev == 0 || curRev <= e.lastBackupRev.Load() {
		return nil
	}
	data, rev, err := e.Snapshot(ctx)
	if err != nil || rev == 0 || rev <= e.lastBackupRev.Load() {
		return err
	}
	key := S3SnapshotPrefix(e.cfg.BackupPrefix) + fmt.Sprintf("%020d-%s.snap.gz", rev, e.now().UTC().Format("20060102T150405Z"))
	if err := e.cfg.BackupStore.Put(ctx, key, data); err != nil {
		return err
	}
	e.lastBackupRev.Store(rev)
	e.pruneS3Snapshots(ctx)
	return nil
}

func (e *Engine) pruneS3Snapshots(ctx context.Context) {
	keep := e.cfg.SnapshotRetentionCount
	if keep < 0 || e.cfg.BackupStore == nil {
		return
	}
	if keep == 0 {
		keep = defaultS3SnapshotRetention
	}
	deleter, ok := e.cfg.BackupStore.(BlobBackupDeleter)
	if !ok {
		return
	}
	items, err := e.cfg.BackupStore.List(ctx, S3SnapshotPrefix(e.cfg.BackupPrefix))
	if err != nil || len(items) <= keep {
		return
	}
	type snapItem struct {
		key string
		rev uint64
	}
	snaps := make([]snapItem, 0, len(items))
	for _, item := range items {
		if base := path.Base(item.Key); strings.HasSuffix(base, ".snap.gz") {
			if revStr, _, _ := strings.Cut(strings.TrimSuffix(base, ".snap.gz"), "-"); revStr != "" {
				if rev, err := strconv.ParseUint(revStr, 10, 64); err == nil {
					snaps = append(snaps, snapItem{key: item.Key, rev: rev})
				}
			}
		}
	}
	if len(snaps) <= keep {
		return
	}
	sort.Slice(snaps, func(i, j int) bool {
		if snaps[i].rev != snaps[j].rev {
			return snaps[i].rev < snaps[j].rev
		}
		return snaps[i].key < snaps[j].key
	})
	for _, old := range snaps[:len(snaps)-keep] {
		if ctx.Err() != nil {
			return
		}
		_ = deleter.Delete(ctx, old.key)
	}
}

func (e *Engine) restoreLatestS3Snapshot(ctx context.Context) (uint64, error) {
	items, err := e.cfg.BackupStore.List(ctx, S3SnapshotPrefix(e.cfg.BackupPrefix))
	if err != nil {
		return 0, err
	}
	var bestKey string
	var bestRev uint64
	for _, item := range items {
		if base := path.Base(item.Key); strings.HasSuffix(base, ".snap.gz") {
			revStr, _, _ := strings.Cut(strings.TrimSuffix(base, ".snap.gz"), "-")
			if rev, err := strconv.ParseUint(revStr, 10, 64); err == nil && (bestKey == "" || rev > bestRev || (rev == bestRev && item.Key > bestKey)) {
				bestKey, bestRev = item.Key, rev
			}
		}
	}
	if bestKey == "" {
		return 0, nil
	}
	data, err := e.cfg.BackupStore.Get(ctx, bestKey)
	if err != nil {
		return 0, err
	}
	p, err := decodeSnapshotBinaryWithLimit(data, e.maxSnapshotBytes())
	if err != nil {
		return 0, err
	}
	if bestRev != p.Revision {
		return 0, fmt.Errorf("coord: snapshot object revision %d does not match contents %d", bestRev, p.Revision)
	}
	e.loadSnapshotPayload(p)
	now := e.now()
	for ns, l := range e.leases {
		e.maxEpochs[ns] = max(e.maxEpochs[ns], l.FenceEpoch)
	}
	for ns, ep := range e.maxEpochs {
		bumped, err := coord.AdvanceEpoch(ep, snapshotRestoreEpochSafetyMargin)
		if err != nil {
			return 0, err
		}
		e.maxEpochs[ns] = bumped
		if l, ok := e.leases[ns]; ok {
			e.leases[ns] = coord.Lease{Namespace: ns, FenceEpoch: bumped, ExpiresAt: now.Add(-time.Nanosecond), UpdatedAt: now}
			_ = l
		}
	}
	return p.Revision, nil
}
