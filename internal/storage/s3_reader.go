package storage

import (
	"bytes"
	"container/list"
	"context"
	"errors"
	"fmt"
	"io"
	"sync"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

const s3RangeReaderMaxCachedBlocks = 16

// OpenReader returns an ETag-pinned random-access reader for Parquet column and
// row-group pruning over S3. Small objects (<= maxInlineObjectBytes) are fetched
// in one GET; larger objects use HTTP Range requests with tail-footer prefetch
// and a bounded per-handle block cache.
func (s *S3Store) OpenReader(ctx context.Context, key string) (fileReader, error) {
	meta, size, err := s.headWithSize(ctx, key)
	if err != nil {
		return nil, err
	}
	if size <= 0 {
		return &managedFileReader{
			ReaderAtSeeker: bytes.NewReader(nil),
			ctx:            ctx,
			etag:           meta.ETag,
			close:          func() error { return nil },
		}, nil
	}
	if size <= s.maxInlineObjectBytes {
		data, err := s.fetchRange(ctx, key, meta.ETag, 0, size-1)
		if err != nil {
			return nil, err
		}
		return &managedFileReader{
			ReaderAtSeeker: bytes.NewReader(data),
			ctx:            ctx,
			etag:           meta.ETag,
			close:          func() error { return nil },
		}, nil
	}
	return &s3RangeReader{
		store:        s,
		ctx:          ctx,
		key:          key,
		etag:         meta.ETag,
		size:         size,
		blockBytes:   s.rangeBlockBytes,
		blocks:       make(map[int64]*list.Element, s3RangeReaderMaxCachedBlocks),
		blockFlights: make(map[int64]*s3BlockFlight),
		lru:          list.New(),
	}, nil
}

func (s *S3Store) fetchRange(ctx context.Context, key string, etag string, start, end int64) ([]byte, error) {
	if start < 0 || end < start {
		return nil, fmt.Errorf("invalid S3 range %d-%d", start, end)
	}
	buf := make([]byte, end-start+1)
	n, err := s.fetchRangeInto(ctx, key, etag, start, end, buf)
	if err != nil {
		return nil, err
	}
	return buf[:n], nil
}

func (s *S3Store) fetchRangeInto(ctx context.Context, key string, etag string, start, end int64, dst []byte) (int, error) {
	if err := objectContextErr(ctx); err != nil {
		return 0, err
	}
	if start < 0 || end < start {
		return 0, fmt.Errorf("invalid S3 range %d-%d", start, end)
	}
	want := int(end - start + 1)
	if len(dst) < want {
		return 0, fmt.Errorf("S3 range buffer too small: have %d, want %d", len(dst), want)
	}
	rangeHeader := fmt.Sprintf("bytes=%d-%d", start, end)
	input := &s3.GetObjectInput{
		Bucket: aws.String(s.bucket),
		Key:    aws.String(key),
		Range:  aws.String(rangeHeader),
	}
	if etag != "" && !s.disableConditionalWrites {
		input.IfMatch = aws.String(quoteS3ETag(etag))
	}
	out, err := s.client.GetObject(ctx, input)
	if err != nil {
		translated := s.translateConditionalError(err)
		if errors.Is(translated, ErrConflict) {
			// Immutable Parquet key was concurrently deleted/replaced while open.
			return 0, ErrNotFound
		}
		return 0, translated
	}
	defer out.Body.Close()
	n, readErr := io.ReadFull(out.Body, dst[:want])
	if readErr == nil {
		// Drain trailing EOF so the underlying HTTP connection is eligible for keep-alive reuse.
		var drain [1]byte
		_, _ = out.Body.Read(drain[:])
		return n, nil
	}
	if errors.Is(readErr, io.EOF) || errors.Is(readErr, io.ErrUnexpectedEOF) {
		expected := aws.ToInt64(out.ContentLength)
		if (expected > 0 && int64(n) < expected) || (expected <= 0 && n < want) {
			if ctxErr := objectContextErr(ctx); ctxErr != nil {
				return n, ctxErr
			}
			wantBytes := expected
			if wantBytes <= 0 {
				wantBytes = int64(want)
			}
			return n, fmt.Errorf("%w: truncated S3 range %q (%s): read %d of %d bytes: %v", ErrObjectStoreUnavailable, key, rangeHeader, n, wantBytes, readErr)
		}
		return n, nil
	}
	if ctxErr := objectContextErr(ctx); ctxErr != nil {
		return n, ctxErr
	}
	return n, fmt.Errorf("%w: read S3 range %q (%s): %v", ErrObjectStoreUnavailable, key, rangeHeader, readErr)
}

type s3CachedBlock struct {
	index int64
	start int64
	data  []byte
}

type s3BytesFlight struct {
	done chan struct{}
	data []byte
	err  error
}

type s3BlockFlight struct {
	done  chan struct{}
	block s3CachedBlock
	err   error
}

type s3RangeReader struct {
	store      *S3Store
	ctx        context.Context
	key        string
	etag       string
	size       int64
	blockBytes int64

	mu           sync.Mutex
	pos          int64
	closed       bool
	tailLoaded   bool
	tailStart    int64
	tailData     []byte
	tailFlight   *s3BytesFlight
	blocks       map[int64]*list.Element
	blockFlights map[int64]*s3BlockFlight
	lru          *list.List
}

func (r *s3RangeReader) Read(p []byte) (int, error) {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return 0, io.ErrClosedPipe
	}
	off := r.pos
	r.mu.Unlock()

	n, err := r.ReadAt(p, off)
	if n > 0 {
		r.mu.Lock()
		r.pos += int64(n)
		r.mu.Unlock()
	}
	return n, err
}

func (r *s3RangeReader) Seek(offset int64, whence int) (int64, error) {
	if err := objectContextErr(r.ctx); err != nil {
		return 0, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return 0, io.ErrClosedPipe
	}
	var next int64
	switch whence {
	case io.SeekStart:
		next = offset
	case io.SeekCurrent:
		next = r.pos + offset
	case io.SeekEnd:
		next = r.size + offset
	default:
		return 0, fmt.Errorf("invalid seek whence %d", whence)
	}
	if next < 0 {
		return 0, fmt.Errorf("negative seek position %d", next)
	}
	r.pos = next
	return next, nil
}

func (r *s3RangeReader) ReadAt(p []byte, off int64) (int, error) {
	if err := objectContextErr(r.ctx); err != nil {
		return 0, err
	}
	if off < 0 {
		return 0, fmt.Errorf("negative read offset %d", off)
	}
	if len(p) == 0 {
		return 0, nil
	}
	if off >= r.size {
		return 0, io.EOF
	}
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return 0, io.ErrClosedPipe
	}
	r.mu.Unlock()

	maxAvail := r.size - off
	want := int64(len(p))
	reachedEOF := false
	if want > maxAvail {
		want = maxAvail
		reachedEOF = true
	}
	target := p[:want]

	// Fast path 1: Parquet tail/footer prefetch window [size-blockBytes, size).
	tailStart := max(int64(0), r.size-r.blockBytes)
	if off >= tailStart {
		tail, err := r.ensureTail()
		if err != nil {
			return 0, err
		}
		rel := off - tailStart
		if rel >= int64(len(tail)) {
			return 0, io.EOF
		}
		n := copy(target, tail[rel:])
		if reachedEOF || int64(n) < int64(len(p)) {
			return n, io.EOF
		}
		return n, nil
	}

	// Fast path 2: Large contiguous column chunk read (>= blockBytes) -> single zero-copy Range GET.
	if want >= r.blockBytes {
		n, err := r.store.fetchRangeInto(r.ctx, r.key, r.etag, off, off+want-1, target)
		if err != nil {
			return 0, err
		}
		if reachedEOF || int64(n) < int64(len(p)) {
			return n, io.EOF
		}
		return n, nil
	}

	// Fast path 3: Block-aligned cache for small header/dictionary/index reads.
	copied := 0
	for int64(copied) < want {
		curOff := off + int64(copied)
		if curOff >= tailStart {
			r.mu.Lock()
			loaded := r.tailLoaded && !r.closed
			tail := r.tailData
			r.mu.Unlock()
			if loaded {
				rel := curOff - tailStart
				if rel >= int64(len(tail)) {
					return copied, io.EOF
				}
				n := copy(target[copied:], tail[rel:])
				copied += n
				if n == 0 {
					break
				}
				continue
			}
		}
		blockIdx := curOff / r.blockBytes
		block, err := r.getOrLoadBlock(blockIdx)
		if err != nil {
			return copied, err
		}
		rel := curOff - block.start
		if rel >= int64(len(block.data)) {
			return copied, io.EOF
		}
		n := copy(target[copied:], block.data[rel:])
		if n == 0 {
			break
		}
		copied += n
	}
	if reachedEOF || copied < len(p) {
		return copied, io.EOF
	}
	return copied, nil
}

func (r *s3RangeReader) ensureTail() ([]byte, error) {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return nil, io.ErrClosedPipe
	}
	if r.tailLoaded {
		data := r.tailData
		r.mu.Unlock()
		return data, nil
	}
	if flight := r.tailFlight; flight != nil {
		r.mu.Unlock()
		select {
		case <-flight.done:
			return flight.data, flight.err
		case <-r.ctx.Done():
			return nil, r.ctx.Err()
		}
	}
	flight := &s3BytesFlight{done: make(chan struct{})}
	r.tailFlight = flight
	r.mu.Unlock()

	tailStart := max(int64(0), r.size-r.blockBytes)
	data, err := r.store.fetchRange(r.ctx, r.key, r.etag, tailStart, r.size-1)

	r.mu.Lock()
	if err == nil && !r.closed {
		r.tailStart = tailStart
		r.tailData = data
		r.tailLoaded = true
	}
	if r.tailFlight == flight {
		r.tailFlight = nil
	}
	flight.data = data
	flight.err = err
	close(flight.done)
	r.mu.Unlock()
	return data, err
}

func (r *s3RangeReader) getOrLoadBlock(blockIdx int64) (s3CachedBlock, error) {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return s3CachedBlock{}, io.ErrClosedPipe
	}
	if elem, ok := r.blocks[blockIdx]; ok {
		r.lru.MoveToFront(elem)
		block := elem.Value.(s3CachedBlock)
		r.mu.Unlock()
		return block, nil
	}
	if flight := r.blockFlights[blockIdx]; flight != nil {
		r.mu.Unlock()
		select {
		case <-flight.done:
			return flight.block, flight.err
		case <-r.ctx.Done():
			return s3CachedBlock{}, r.ctx.Err()
		}
	}
	flight := &s3BlockFlight{done: make(chan struct{})}
	r.blockFlights[blockIdx] = flight
	r.mu.Unlock()

	start := blockIdx * r.blockBytes
	end := min(r.size-1, start+r.blockBytes-1)
	data, err := r.store.fetchRange(r.ctx, r.key, r.etag, start, end)
	block := s3CachedBlock{index: blockIdx, start: start, data: data}

	r.mu.Lock()
	if err == nil && !r.closed && r.blocks != nil {
		if elem, ok := r.blocks[blockIdx]; ok {
			r.lru.MoveToFront(elem)
			block = elem.Value.(s3CachedBlock)
		} else {
			elem := r.lru.PushFront(block)
			r.blocks[blockIdx] = elem
			for len(r.blocks) > s3RangeReaderMaxCachedBlocks {
				back := r.lru.Back()
				if back == nil {
					break
				}
				evicted := back.Value.(s3CachedBlock)
				r.lru.Remove(back)
				delete(r.blocks, evicted.index)
			}
		}
	}
	if r.blockFlights[blockIdx] == flight {
		delete(r.blockFlights, blockIdx)
	}
	flight.block = block
	flight.err = err
	close(flight.done)
	r.mu.Unlock()
	return block, err
}

func (r *s3RangeReader) Close() error {
	r.mu.Lock()
	r.closed = true
	r.tailData = nil
	r.blocks = nil
	r.lru = nil
	r.mu.Unlock()
	return nil
}

func (r *s3RangeReader) ObjectETag() string {
	return r.etag
}
