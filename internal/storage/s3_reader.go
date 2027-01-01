package storage

import (
	"bytes"
	"container/list"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

const s3RangeReaderMaxCachedBlocks = 16

var errS3RangeNotSatisfiable = errors.New("s3 requested range not satisfiable")

// OpenReader returns an ETag-pinned random-access reader for Parquet column and
// row-group pruning over S3. When the caller provides an inline object size via
// context (or OpenReaderWithSize), the leading HEAD Object RTT is skipped. Small
// objects (<= maxInlineObjectBytes) are fetched in one GET; larger objects use
// HTTP Range requests with tail-footer prefetch backed by the shared
// ImmutableBlockCache and a bounded per-handle block cache.
func (s *S3Store) OpenReader(ctx context.Context, key string) (fileReader, error) {
	if err := objectContextErr(ctx); err != nil {
		return nil, err
	}
	if err := validateObjectKey(key); err != nil {
		return nil, err
	}
	if knownSize := objectSizeHintFromContext(ctx, key); knownSize > 0 {
		return s.OpenReaderWithSize(ctx, key, knownSize)
	}
	if s.blockCache != nil && isImmutableDataPlaneKey(key) {
		if data, etag, ok := s.blockCache.GetObjectWithETag(key); ok {
			return &managedFileReader{
				ReaderAtSeeker: bytes.NewReader(data),
				ctx:            ctx,
				etag:           etag,
				close:          func() error { return nil },
			}, nil
		}
	}
	return s.openReaderViaHead(ctx, key)
}

// OpenReaderWithSize opens a random-access reader using a caller-supplied known
// byte size (from Manifest / SnapshotCatalog / IndexCatalog), avoiding the S3
// HEAD Object round trip completely while still validating existence, exact
// object length via Content-Range, and ETag pinning before returning.
func (s *S3Store) OpenReaderWithSize(ctx context.Context, key string, knownSize int64) (fileReader, error) {
	if err := objectContextErr(ctx); err != nil {
		return nil, err
	}
	if err := validateObjectKey(key); err != nil {
		return nil, err
	}
	if knownSize <= 0 {
		return s.openReaderViaHead(ctx, key)
	}
	if s.blockCache != nil && isImmutableDataPlaneKey(key) {
		if data, etag, ok := s.blockCache.GetObjectWithETag(key); ok {
			if int64(len(data)) == knownSize {
				return &managedFileReader{
					ReaderAtSeeker: bytes.NewReader(data),
					ctx:            ctx,
					etag:           etag,
					close:          func() error { return nil },
				}, nil
			}
		}
	}
	fill := s.blockCache.beginFill(key)
	if knownSize <= s.maxInlineObjectBytes {
		data, etag, info, err := s.fetchRangeWithMeta(ctx, key, "", 0, knownSize-1)
		if errors.Is(err, errS3RangeNotSatisfiable) {
			return s.openReaderViaHead(ctx, key)
		}
		if err != nil {
			return nil, err
		}
		if int64(len(data)) != knownSize || (info.size >= 0 && info.size != knownSize) {
			// Size hint did not match actual object length (including actualSize > knownSize);
			// never poison blockCache with truncated bytes—fall back safely to HEAD.
			return s.openReaderViaHead(ctx, key)
		}
		fill.object(data, etag)
		return &managedFileReader{
			ReaderAtSeeker: bytes.NewReader(data),
			ctx:            ctx,
			etag:           etag,
			modified:       info.modified,
			close:          func() error { return nil },
		}, nil
	}
	r := &s3RangeReader{
		fill:         fill,
		store:        s,
		ctx:          ctx,
		key:          key,
		size:         knownSize,
		blockBytes:   s.rangeBlockBytes,
		blocks:       make(map[int64]*list.Element, s.effectiveRangeReaderMaxCachedBlocks()),
		blockFlights: make(map[int64]*s3BlockFlight),
		lru:          list.New(),
	}
	// Eagerly prefetch & verify the tail footer range (which Parquet always reads first):
	// still 0 HEAD RTTs, immediately propagates ErrNotFound for missing objects,
	// catches actualSize != knownSize via Content-Range, and pins r.etag before returning.
	totalSize, err := r.prefetchAndVerifyTail()
	if errors.Is(err, errS3RangeNotSatisfiable) || (err == nil && totalSize >= 0 && totalSize != knownSize) {
		_ = r.Close()
		return s.openReaderViaHead(ctx, key)
	}
	if err != nil {
		_ = r.Close()
		return nil, err
	}
	return r, nil
}

func (s *S3Store) openReaderViaHead(ctx context.Context, key string) (fileReader, error) {
	fill := s.blockCache.beginFill(key)
	meta, size, err := s.headWithSize(ctx, key)
	if err != nil {
		return nil, err
	}
	if size <= 0 {
		return &managedFileReader{
			ReaderAtSeeker: bytes.NewReader(nil),
			ctx:            ctx,
			etag:           meta.ETag,
			modified:       meta.LastModified,
			close:          func() error { return nil },
		}, nil
	}
	if size <= s.maxInlineObjectBytes {
		data, err := s.fetchRange(ctx, key, meta.ETag, 0, size-1)
		if err != nil {
			return nil, err
		}
		fill.object(data, meta.ETag)
		return &managedFileReader{
			ReaderAtSeeker: bytes.NewReader(data),
			ctx:            ctx,
			etag:           meta.ETag,
			modified:       meta.LastModified,
			close:          func() error { return nil },
		}, nil
	}
	return &s3RangeReader{
		fill:         fill,
		store:        s,
		ctx:          ctx,
		key:          key,
		etag:         meta.ETag,
		modified:     meta.LastModified,
		size:         size,
		blockBytes:   s.rangeBlockBytes,
		blocks:       make(map[int64]*list.Element, s.effectiveRangeReaderMaxCachedBlocks()),
		blockFlights: make(map[int64]*s3BlockFlight),
		lru:          list.New(),
	}, nil
}

func (s *S3Store) fetchRange(ctx context.Context, key string, etag string, start, end int64) ([]byte, error) {
	data, _, _, err := s.fetchRangeWithMeta(ctx, key, etag, start, end)
	return data, err
}

type s3RangeInfo struct {
	size     int64
	modified time.Time
}

func (s *S3Store) fetchRangeWithMeta(ctx context.Context, key string, etag string, start, end int64) ([]byte, string, s3RangeInfo, error) {
	if start < 0 || end < start {
		return nil, "", s3RangeInfo{size: -1}, fmt.Errorf("invalid S3 range %d-%d", start, end)
	}
	buf := make([]byte, end-start+1)
	n, gotETag, info, err := s.fetchRangeIntoWithMeta(ctx, key, etag, start, end, buf)
	if err != nil {
		return nil, "", s3RangeInfo{size: -1}, err
	}
	return buf[:n], gotETag, info, nil
}

func parseS3ContentRange(hdr string) (start, end, total int64, ok bool) {
	hdr = strings.TrimSpace(hdr)
	if !strings.HasPrefix(hdr, "bytes ") {
		return 0, 0, -1, false
	}
	spec := strings.TrimSpace(strings.TrimPrefix(hdr, "bytes "))
	rangePart, totalPart, found := strings.Cut(spec, "/")
	if !found {
		return 0, 0, -1, false
	}
	sStr, eStr, hasDash := strings.Cut(rangePart, "-")
	if !hasDash {
		return 0, 0, -1, false
	}
	sVal, err1 := strconv.ParseInt(strings.TrimSpace(sStr), 10, 64)
	eVal, err2 := strconv.ParseInt(strings.TrimSpace(eStr), 10, 64)
	if err1 != nil || err2 != nil || sVal < 0 || eVal < sVal {
		return 0, 0, -1, false
	}
	totalPart = strings.TrimSpace(totalPart)
	if totalPart == "*" {
		return sVal, eVal, -1, true
	}
	tVal, err3 := strconv.ParseInt(totalPart, 10, 64)
	if err3 != nil || tVal < 0 {
		return 0, 0, -1, false
	}
	return sVal, eVal, tVal, true
}

func (s *S3Store) fetchRangeIntoWithMeta(ctx context.Context, key string, etag string, start, end int64, dst []byte) (int, string, s3RangeInfo, error) {
	if err := objectContextErr(ctx); err != nil {
		return 0, "", s3RangeInfo{size: -1}, err
	}
	if start < 0 || end < start {
		return 0, "", s3RangeInfo{size: -1}, fmt.Errorf("invalid S3 range %d-%d", start, end)
	}
	want := int(end - start + 1)
	if len(dst) < want {
		return 0, "", s3RangeInfo{size: -1}, fmt.Errorf("S3 range buffer too small: have %d, want %d", len(dst), want)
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
		if s3HTTPStatusCode(err) == http.StatusRequestedRangeNotSatisfiable || isS3APIError(err, "InvalidRange") {
			return 0, "", s3RangeInfo{size: -1}, errS3RangeNotSatisfiable
		}
		translated := s.translateConditionalError(err)
		if errors.Is(translated, ErrConflict) {
			// Immutable Parquet key was concurrently deleted/replaced while open.
			return 0, "", s3RangeInfo{size: -1}, ErrNotFound
		}
		return 0, "", s3RangeInfo{size: -1}, translated
	}
	defer out.Body.Close()

	gotETag := cleanS3ETag(aws.ToString(out.ETag))
	if etag != "" && gotETag != "" && cleanS3ETag(etag) != gotETag {
		// Enforce client-side ETag pinning even when DisableConditionalWrites is true.
		return 0, gotETag, s3RangeInfo{size: -1}, ErrNotFound
	}

	totalSize := int64(-1)
	if cr := aws.ToString(out.ContentRange); cr != "" {
		crStart, _, crTotal, ok := parseS3ContentRange(cr)
		if !ok || crStart != start {
			return 0, gotETag, s3RangeInfo{size: -1}, fmt.Errorf("%w: unexpected S3 Content-Range %q for %q (%s)", ErrObjectStoreUnavailable, cr, key, rangeHeader)
		}
		totalSize = crTotal
	} else {
		// Server responded with 200 OK instead of 206 Partial Content (ignored Range).
		if start > 0 {
			return 0, gotETag, s3RangeInfo{size: -1}, fmt.Errorf("%w: S3 ignored Range header for %q (%s)", ErrObjectStoreUnavailable, key, rangeHeader)
		}
		if cl := aws.ToInt64(out.ContentLength); cl >= 0 {
			totalSize = cl
		}
	}

	info := s3RangeInfo{size: totalSize}
	if out.LastModified != nil {
		info.modified = out.LastModified.UTC()
	}
	n, readErr := io.ReadFull(out.Body, dst[:want])
	if readErr == nil {
		// Drain trailing EOF so the underlying HTTP connection is eligible for keep-alive reuse.
		var drain [1]byte
		_, _ = out.Body.Read(drain[:])
		return n, gotETag, info, nil
	}
	if errors.Is(readErr, io.EOF) || errors.Is(readErr, io.ErrUnexpectedEOF) {
		expected := aws.ToInt64(out.ContentLength)
		if (expected > 0 && int64(n) < expected) || (expected <= 0 && n < want) {
			if ctxErr := objectContextErr(ctx); ctxErr != nil {
				return n, gotETag, info, ctxErr
			}
			wantBytes := expected
			if wantBytes <= 0 {
				wantBytes = int64(want)
			}
			return n, gotETag, info, fmt.Errorf("%w: truncated S3 range %q (%s): read %d of %d bytes: %v", ErrObjectStoreUnavailable, key, rangeHeader, n, wantBytes, readErr)
		}
		return n, gotETag, info, nil
	}
	if ctxErr := objectContextErr(ctx); ctxErr != nil {
		return n, gotETag, info, ctxErr
	}
	return n, gotETag, info, fmt.Errorf("%w: read S3 range %q (%s): %v", ErrObjectStoreUnavailable, key, rangeHeader, readErr)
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

func (r *s3RangeReader) ObjectLastModified() time.Time { return r.modified }

type s3RangeReader struct {
	fill       immutableFill
	modified   time.Time // Fixed at open, before concurrent reads.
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
	tailData     []byte
	tailFlight   *s3BytesFlight
	blocks       map[int64]*list.Element
	blockFlights map[int64]*s3BlockFlight
	lru          *list.List
}

func (r *s3RangeReader) pinETagLocked(gotETag string) error {
	if gotETag == "" {
		return nil
	}
	if r.etag == "" {
		r.etag = gotETag
		return nil
	}
	if cleanS3ETag(r.etag) != cleanS3ETag(gotETag) {
		return ErrNotFound
	}
	return nil
}

func (r *s3RangeReader) prefetchAndVerifyTail() (int64, error) {
	tailStart := max(int64(0), r.size-r.blockBytes)
	if r.store.blockCache != nil {
		if cached, etag, ok := r.store.blockCache.GetTailWithETag(r.key, tailStart, r.size); ok {
			r.mu.Lock()
			if !r.closed {
				r.tailData = cached
				r.tailLoaded = true
				_ = r.pinETagLocked(etag)
			}
			r.mu.Unlock()
			return r.size, nil
		}
	}
	data, gotETag, info, err := r.store.fetchRangeWithMeta(r.ctx, r.key, r.etag, tailStart, r.size-1)
	if err != nil {
		return info.size, err
	}
	if info.size >= 0 && info.size != r.size {
		return info.size, nil
	}
	if r.store.blockCache != nil {
		r.fill.publish(func() { r.store.blockCache.PutTailWithETag(r.key, tailStart, r.size, data, gotETag) })
	}
	r.mu.Lock()
	if !r.closed {
		if pinErr := r.pinETagLocked(gotETag); pinErr != nil {
			r.mu.Unlock()
			return info.size, pinErr
		}
		r.modified = info.modified
		r.tailData = data
		r.tailLoaded = true
	}
	r.mu.Unlock()
	return info.size, nil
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

	// Fast path 2: Large contiguous column chunk read (> blockBytes, or unaligned >= blockBytes) -> single Range GET.
	// Single block-aligned reads of exact size blockBytes still share ImmutableBlockCache via Fast path 3.
	if want > r.blockBytes || (want == r.blockBytes && off%r.blockBytes != 0) {
		r.mu.Lock()
		pinETag := r.etag
		r.mu.Unlock()
		n, gotETag, _, err := r.store.fetchRangeIntoWithMeta(r.ctx, r.key, pinETag, off, off+want-1, target)
		if err != nil {
			return 0, err
		}
		if gotETag != "" {
			r.mu.Lock()
			pinErr := r.pinETagLocked(gotETag)
			r.mu.Unlock()
			if pinErr != nil {
				return 0, pinErr
			}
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

	completed := false
	defer func() {
		if !completed {
			r.mu.Lock()
			if r.tailFlight == flight {
				r.tailFlight = nil
			}
			flight.err = errors.New("s3 range tail load aborted")
			close(flight.done)
			r.mu.Unlock()
		}
	}()

	tailStart := max(int64(0), r.size-r.blockBytes)
	var (
		data    []byte
		gotETag string
		found   bool
		err     error
	)
	if r.store.blockCache != nil {
		if cached, etag, ok := r.store.blockCache.GetTailWithETag(r.key, tailStart, r.size); ok {
			data = cached
			gotETag = etag
			found = true
		}
	}
	if !found {
		r.mu.Lock()
		pinETag := r.etag
		r.mu.Unlock()
		data, gotETag, _, err = r.store.fetchRangeWithMeta(r.ctx, r.key, pinETag, tailStart, r.size-1)
		if err == nil && r.store.blockCache != nil {
			r.fill.publish(func() { r.store.blockCache.PutTailWithETag(r.key, tailStart, r.size, data, gotETag) })
		}
	}

	r.mu.Lock()
	if err == nil && !r.closed {
		if pinErr := r.pinETagLocked(gotETag); pinErr != nil {
			err = pinErr
			data = nil
		} else {
			r.tailData = data
			r.tailLoaded = true
		}
	}
	if r.tailFlight == flight {
		r.tailFlight = nil
	}
	flight.data = data
	flight.err = err
	completed = true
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

	completed := false
	defer func() {
		if !completed {
			r.mu.Lock()
			if r.blockFlights[blockIdx] == flight {
				delete(r.blockFlights, blockIdx)
			}
			flight.err = errors.New("s3 range block load aborted")
			close(flight.done)
			r.mu.Unlock()
		}
	}()

	start := blockIdx * r.blockBytes
	end := min(r.size-1, start+r.blockBytes-1)
	var (
		data    []byte
		gotETag string
		found   bool
		err     error
	)
	if r.store.blockCache != nil {
		if cached, etag, ok := r.store.blockCache.GetBlockWithETag(r.key, blockIdx, r.blockBytes); ok {
			data = cached
			gotETag = etag
			found = true
		}
	}
	if !found {
		r.mu.Lock()
		pinETag := r.etag
		r.mu.Unlock()
		data, gotETag, _, err = r.store.fetchRangeWithMeta(r.ctx, r.key, pinETag, start, end)
		if err == nil && r.store.blockCache != nil {
			r.fill.publish(func() { r.store.blockCache.PutBlockWithETag(r.key, blockIdx, r.blockBytes, data, gotETag) })
		}
	}
	block := s3CachedBlock{index: blockIdx, start: start, data: data}

	r.mu.Lock()
	if err == nil && !r.closed && r.blocks != nil {
		if pinErr := r.pinETagLocked(gotETag); pinErr != nil {
			err = pinErr
			block = s3CachedBlock{}
		} else if elem, ok := r.blocks[blockIdx]; ok {
			r.lru.MoveToFront(elem)
			block = elem.Value.(s3CachedBlock)
		} else {
			elem := r.lru.PushFront(block)
			r.blocks[blockIdx] = elem
			maxCachedBlocks := r.store.effectiveRangeReaderMaxCachedBlocks()
			for len(r.blocks) > maxCachedBlocks {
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
	completed = true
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
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.etag
}
