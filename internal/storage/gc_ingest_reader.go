package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	pqfile "github.com/apache/arrow-go/v18/parquet/file"
	"gitlab.jiagouyun.com/guance/graphdb/internal/storage/parquetio"
)

// Metadata parsing errors are conservative retention, but underlying disk IO
// failures must still abort GC. These reads are serial; full table decoding
// below uses a separate bytes.Reader after this source has been consumed.
type gcReceiptReader struct {
	fileReader
	readErr error
}

func (r *gcReceiptReader) ReadAt(p []byte, off int64) (int, error) {
	n, err := r.fileReader.ReadAt(p, off)
	if err != nil && !errors.Is(err, io.EOF) && r.readErr == nil {
		r.readErr = err
	}
	return n, err
}

func (r *gcReceiptReader) Seek(off int64, whence int) (int64, error) {
	n, err := r.fileReader.Seek(off, whence)
	if err != nil && r.readErr == nil {
		r.readErr = err
	}
	return n, err
}

type gcIngestReceiptRead struct {
	record            IngestBatchRecord
	meta              ObjectMeta
	retained, invalid bool
}

// Reads through the normal wrappers, but uses OpenReader instead of the writer
// payload LRU. Unknown/expired receipts still undergo the complete decoder and
// content hash checks; the exact same opened file supplies the conditional ETag.
func (s *TenantStore) readIngestReceiptForGC(ctx context.Context, tenant, key string, cutoff time.Time, options GCOptions, checkpoint *gcCheckpointRunner) (result gcIngestReceiptRead, err error) {
	return s.readIngestReceiptForGCWithBuffers(ctx, tenant, key, cutoff, options, checkpoint, sharedGCReceiptBuffers)
}

func (s *TenantStore) readIngestReceiptForGCWithBuffers(ctx context.Context, tenant, key string, cutoff time.Time, options GCOptions, checkpoint *gcCheckpointRunner, buffers *gcReceiptBufferPool) (result gcIngestReceiptRead, err error) {
	files := s.localFileStore()
	if !options.UseReceiptHints || files == nil || files.runtime == nil || s.ReplicationMode || files.replicatedWrites.Load() || IsReplicatedContext(ctx) {
		data, meta, err := s.Objects.GetWithMeta(withExpectedObjectNotFound(ctx), key)
		if err != nil {
			return result, err
		}
		result.meta = meta
		if !isParquetBytes(data) {
			result.invalid = true
			return result, nil
		}
		result.record, result.retained, err = decodeParquetIngestRecordForGC(ctx, data, cutoff)
		if err != nil {
			result.invalid = true
			return result, ctx.Err()
		}
		return result, nil
	}
	// A cache hit must still obey cancellation, Close and restore failure.
	releaseOperation, err := files.beginLifecycleOperation(ctx)
	if err != nil {
		return result, err
	}
	defer releaseOperation()
	lease, hit := files.ingestReceiptHints.acquire(s.tenantObjectPrefix(tenant), key, cutoff)
	if hit {
		checkpoint.recordObject(key, "receipt_hint_hit")
		result.retained = true
		return result, ctx.Err()
	}
	checkpoint.recordObject(key, "receipt_hint_miss")
	var finished time.Time
	defer func() {
		if err != nil {
			finished = time.Time{}
		}
		files.ingestReceiptHints.finish(lease, finished)
	}()
	// Acquire decode admission before opening a read-protected handle, so
	// waiting decoders cannot exhaust the object-read permits.
	releaseDecode, err := parquetio.AcquireDecode(ctx)
	if err != nil {
		return result, err
	}
	defer releaseDecode()
	ctx = parquetio.WithDecodeAdmission(ctx)
	source, err := openFileReader(withExpectedObjectNotFound(ctx), s.Objects, key)
	if err != nil {
		return result, err
	}
	closeSource := sync.OnceValue(source.Close)
	defer func() { err = errors.Join(err, closeSource()) }()
	tracked := &gcReceiptReader{fileReader: source}
	var magic [4]byte
	if _, readErr := tracked.ReadAt(magic[:], 0); readErr != nil || string(magic[:]) != "PAR1" {
		result.invalid = true
		return result, errors.Join(tracked.readErr, ctx.Err())
	}
	size, err := tracked.Seek(0, io.SeekEnd)
	if err != nil {
		return result, err
	}
	reader, err := pqfile.NewParquetReader(borrowedParquetSource{tracked})
	if err != nil {
		result.invalid = true
		return result, errors.Join(tracked.readErr, ctx.Err())
	}
	defer reader.Close()
	if reader.NumRowGroups() > 0 && reader.NumRows() > 0 {
		if timestamp, known := ingestReceiptFooterFinishedAt(reader); known {
			if !timestamp.Before(cutoff) {
				finished, result.retained = timestamp, true
				checkpoint.recordObject(key, "receipt_hint_retained")
				return result, errors.Join(tracked.readErr, ctx.Err())
			}
		} else if keep, hintErr := keepParquetIngestReceipt(ctx, reader, cutoff); hintErr == nil && keep {
			// Older/failed/unfinished records can be retained, but unknown
			// completion timestamps must not become long-lived cache hints.
			result.retained = true
			return result, errors.Join(tracked.readErr, ctx.Err())
		}
	}
	if err := errors.Join(tracked.readErr, ctx.Err()); err != nil {
		return result, err
	}
	checkpoint.recordObject(key, "receipt_full_decode")
	// Keep the existing full-byte validation semantics. Reuse the already
	// parsed footer so a cold expired receipt does not initialize metadata twice.
	if size < 0 || uint64(size) > uint64(^uint(0)>>1) {
		return result, fmt.Errorf("invalid ingest receipt file size: %d", size)
	}
	// Only full receipt reads borrow scratch. Hits and retained footer hints do
	// not allocate payload buffers. This defer runs after full.Close and
	// table.Release below; decoded values own separate Arrow/Go allocations.
	buffer := buffers.acquire(int(size))
	defer buffer.release()
	data := buffer.data
	_, err = io.ReadFull(io.NewSectionReader(source, 0, size), data)
	// The remaining decoder reads memory; release online read permits now.
	err = errors.Join(err, closeSource())
	if err != nil {
		return result, err
	}
	if !isParquetBytes(data) {
		result.invalid = true
		return result, nil
	}
	full, err := pqfile.NewParquetReader(bytes.NewReader(data), pqfile.WithMetadata(reader.MetaData()))
	if err != nil {
		result.invalid = true
		return result, ctx.Err()
	}
	defer full.Close()
	table, err := parquetio.ReadPreparedTable(ctx, full)
	if err != nil {
		result.invalid = true
		return result, ctx.Err()
	}
	defer table.Release()
	result.record, err = decodeParquetIngestRecordTable(table)
	if err != nil {
		result.invalid = true
		return result, ctx.Err()
	}
	result.meta = ObjectMeta{Key: key, Exists: true, ETag: sha256Hex(data)}
	return result, ctx.Err()
}
