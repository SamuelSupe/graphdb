package storage

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/storage/parquetio"
	"github.com/apache/arrow-go/v18/parquet"
)

type fileReader interface {
	parquet.ReaderAtSeeker
	io.Closer
}

type fileOpener interface {
	OpenReader(context.Context, string) (fileReader, error)
}

type sizedFileOpener interface {
	OpenReaderWithSize(context.Context, string, int64) (fileReader, error)
}

type objectSizeHint struct {
	key  string
	size int64
}

type objectSizeHintCtxKey struct{}

// withObjectSizeHint attaches the known byte size of an immutable object key to
// ctx so S3Store.OpenReader can skip the extra HEAD Object RTT.
func withObjectSizeHint(ctx context.Context, key string, size int64) context.Context {
	if key == "" || size <= 0 {
		return ctx
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, objectSizeHintCtxKey{}, objectSizeHint{key: key, size: size})
}

func objectSizeHintFromContext(ctx context.Context, key string) int64 {
	if ctx == nil || key == "" {
		return 0
	}
	hint, ok := ctx.Value(objectSizeHintCtxKey{}).(objectSizeHint)
	if !ok || hint.key != key || hint.size <= 0 {
		return 0
	}
	return hint.size
}

type genericReaderOpener interface {
	OpenReader(context.Context, string) (interface {
		io.Reader
		io.ReaderAt
		io.Seeker
		io.Closer
	}, error)
}

type managedFileReader struct {
	modified time.Time
	parquet.ReaderAtSeeker
	ctx   context.Context
	etag  string
	close func() error
	once  sync.Once
	err   error
}

// Only a fresh backend response can supply a modification time. A block
// cache hit or a reader without metadata requires the usual HEAD for GC.
func readerLastModified(reader parquet.ReaderAtSeeker) time.Time {
	if meta, ok := reader.(interface{ ObjectLastModified() time.Time }); ok {
		return meta.ObjectLastModified()
	}
	return time.Time{}
}

func (r *managedFileReader) ObjectLastModified() time.Time {
	if !r.modified.IsZero() {
		return r.modified
	}
	return readerLastModified(r.ReaderAtSeeker)
}

func (r *managedFileReader) ObjectETag() string {
	if r.etag != "" {
		return r.etag
	}
	if e, ok := r.ReaderAtSeeker.(interface{ ObjectETag() string }); ok {
		return e.ObjectETag()
	}
	return ""
}

func (r *managedFileReader) ReadAt(p []byte, off int64) (n int, err error) {
	if err := objectContextErr(r.ctx); err != nil {
		return 0, err
	}
	return r.ReaderAtSeeker.ReadAt(p, off)
}

func (r *managedFileReader) Seek(offset int64, whence int) (position int64, err error) {
	if err := objectContextErr(r.ctx); err != nil {
		return 0, err
	}
	return r.ReaderAtSeeker.Seek(offset, whence)
}

func (r *managedFileReader) Close() error {
	r.once.Do(func() {
		r.err = r.close()
	})
	return r.err
}

func hasRandomAccessObjectStore(objects ObjectStore) bool {
	for objects != nil {
		switch objects.(type) {
		case *WriterObjectCache, *MeteredObjectStore, *ReadProtectedObjectStore, *DelayedReadObjectStore:
			// These transparent wrappers implement fileOpener only by forwarding;
			// inspect their inner store so non-random-access backends aren't misclassified.
		default:
			if _, ok := objects.(fileOpener); ok {
				return true
			}
			if _, ok := objects.(genericReaderOpener); ok {
				return true
			}
		}
		u, ok := objects.(objectStoreUnwrapper)
		if !ok {
			return false
		}
		next := u.UnwrapObjectStore()
		if next == nil || next == objects {
			return false
		}
		objects = next
	}
	return false
}

func isS3BackedStore(objects ObjectStore) bool {
	return ResolveStoreCapabilities(objects).RemoteObjectStore
}

func (s *S3Store) optimizeIngest() bool {
	return s != nil && !s.disableIngestOptimizations && !s.disableConditionalWrites
}

func underlyingS3Store(objects ObjectStore) *S3Store {
	for objects != nil {
		if store, ok := objects.(*S3Store); ok {
			return store
		}
		u, ok := objects.(objectStoreUnwrapper)
		if !ok {
			return nil
		}
		next := u.UnwrapObjectStore()
		if next == nil || next == objects {
			return nil
		}
		objects = next
	}
	return nil
}

func openFileReader(ctx context.Context, objects ObjectStore, key string) (fileReader, error) {
	if knownSize := objectSizeHintFromContext(ctx, key); knownSize > 0 {
		return openFileReaderWithSize(ctx, objects, key, knownSize)
	}
	return openFileReaderUncachedSize(ctx, objects, key)
}

func openFileReaderWithSize(ctx context.Context, objects ObjectStore, key string, knownSize int64) (fileReader, error) {
	if knownSize > 0 {
		if opener, ok := objects.(sizedFileOpener); ok {
			return opener.OpenReaderWithSize(ctx, key, knownSize)
		}
	}
	return openFileReaderUncachedSize(ctx, objects, key)
}

func openFileReaderUncachedSize(ctx context.Context, objects ObjectStore, key string) (fileReader, error) {
	if opener, ok := objects.(fileOpener); ok {
		return opener.OpenReader(ctx, key)
	}
	if opener, ok := objects.(genericReaderOpener); ok {
		r, err := opener.OpenReader(ctx, key)
		if err != nil {
			return nil, err
		}
		etag := ""
		if ep, ok := r.(interface{ ObjectETag() string }); ok {
			etag = ep.ObjectETag()
		}
		return &managedFileReader{ReaderAtSeeker: r, etag: etag, ctx: ctx, close: r.Close}, nil
	}
	data, err := objects.Get(ctx, key)
	if err != nil {
		return nil, err
	}
	return &managedFileReader{ReaderAtSeeker: bytes.NewReader(data), ctx: ctx, close: func() error { return nil }}, nil
}

type parquetDecodeFile struct {
	source  borrowedParquetSource // Arrow may close the source; the caller owns the actual handle.
	release func()
}

func (f *parquetDecodeFile) Close() error {
	defer f.release()
	return f.source.fileReader.Close()
}

// openParquetDecodeReader always takes decode admission before an object-read slot.
// The caller owns both until Close; the nested decoder reuses the admission.
func openParquetDecodeReader(ctx context.Context, objects ObjectStore, key string) (context.Context, *parquetDecodeFile, error) {
	release, err := parquetio.AcquireDecode(ctx)
	if err != nil {
		return ctx, nil, err
	}
	ctx = parquetio.WithDecodeAdmission(ctx)
	reader, err := openFileReader(ctx, objects, key)
	if err != nil {
		release()
		return ctx, nil, err
	}
	return ctx, &parquetDecodeFile{source: borrowedParquetSource{reader}, release: release}, nil
}

// Expose only the read/seek methods; ownership stays with the enclosing operation.
type borrowedParquetSource struct{ fileReader }

func (borrowedParquetSource) Close() error { return nil }

func (s *TenantStore) loadLocalEntityPage(ctx context.Context, tenantID string, version int64, spec EntityPageSpec, options EntityScanOptions, cursor scanCursor) (loaded loadedEntityScanPage, err error) {
	loaded.fill = s.indexFills.observe()
	obj, _ := firstIndexObject(spec.Objects, "page", IndexObject{Key: logicalParquetObjectKey(s.parquetEntityPageVersionKey(tenantID, version, spec.Shard))})
	key := obj.Key
	if key == "" {
		key = logicalParquetObjectKey(s.parquetEntityPageVersionKey(tenantID, version, spec.Shard))
	}
	ctx, reader, err := openParquetDecodeReader(withObjectSizeHint(ctx, key, obj.Size), s.Objects, key)
	if errors.Is(err, ErrNotFound) {
		return loaded, nil
	}
	if err != nil {
		return loaded, err
	}
	defer reader.Close()
	loaded.available = true
	loaded.meta = ObjectMeta{Key: key, Exists: true}
	if shouldScanParquetEntityCandidates(options) {
		scan, err := scanParquetEntityObjectCandidatesReader(ctx, reader.source, options)
		if err != nil {
			return loaded, err
		}
		loaded.candidates = filterParquetEntityCandidates(scan, spec.Shard, cursor)
		if len(loaded.candidates) == 0 {
			loaded.skip = true
			return loaded, nil
		}
	}
	loaded.page, err = decodeParquetEntityPageReader(ctx, reader.source, tenantID, spec.Shard, 0)
	return loaded, err
}

func (s *MeteredObjectStore) UnwrapObjectStore() ObjectStore       { return s.Inner }
func (s *ReadProtectedObjectStore) UnwrapObjectStore() ObjectStore { return s.Inner }
func (s *DelayedReadObjectStore) UnwrapObjectStore() ObjectStore   { return s.Inner }

func (s *WriterObjectCache) Exists(ctx context.Context, key string) (exists bool, err error) {
	if err := objectContextErr(ctx); err != nil {
		return false, err
	}
	if cachedExists, hit := s.getCachedExists(key); hit {
		return cachedExists, nil
	}
	return objectExists(ctx, s.Inner, key)
}

func (s *DelayedReadObjectStore) Exists(ctx context.Context, key string) (bool, error) {
	if err := s.wait(ctx); err != nil {
		return false, err
	}
	return objectExists(ctx, s.Inner, key)
}

func (s *ReadProtectedObjectStore) Exists(ctx context.Context, key string) (bool, error) {
	release, err := s.acquireRead(ctx)
	if err != nil {
		return false, err
	}
	defer release()
	return objectExists(ctx, s.Inner, key)
}

func (s *MeteredObjectStore) Exists(ctx context.Context, key string) (bool, error) {
	ctx, done := s.start(withExpectedObjectNotFound(ctx), "head", key, -1)
	ok, err := objectExists(ctx, s.Inner, key)
	if !ok && err == nil {
		done(ErrNotFound)
	} else {
		done(err)
	}
	return ok, err
}

func (s *WriterObjectCache) OpenReader(ctx context.Context, key string) (reader fileReader, err error) {
	return s.OpenReaderWithSize(ctx, key, objectSizeHintFromContext(ctx, key))
}

func (s *WriterObjectCache) OpenReaderWithSize(ctx context.Context, key string, knownSize int64) (reader fileReader, err error) {
	if err := objectContextErr(ctx); err != nil {
		return nil, err
	}
	if data, meta, hasMeta, hit, cacheErr := s.getReadOnlyDataWithMeta(key); hit || cacheErr != nil {
		if cacheErr != nil {
			return nil, cacheErr
		}
		if hasMeta && meta.ETag != "" {
			return &managedFileReader{ReaderAtSeeker: bytes.NewReader(data), etag: meta.ETag, ctx: ctx, close: func() error { return nil }}, nil
		}
	}
	return openFileReaderWithSize(ctx, s.Inner, key, knownSize)
}

func (s *DelayedReadObjectStore) OpenReader(ctx context.Context, key string) (fileReader, error) {
	return s.OpenReaderWithSize(ctx, key, objectSizeHintFromContext(ctx, key))
}

func (s *DelayedReadObjectStore) OpenReaderWithSize(ctx context.Context, key string, knownSize int64) (fileReader, error) {
	if err := s.wait(ctx); err != nil {
		return nil, err
	}
	return openFileReaderWithSize(ctx, s.Inner, key, knownSize)
}

func (s *ReadProtectedObjectStore) OpenReader(ctx context.Context, key string) (fileReader, error) {
	return s.OpenReaderWithSize(ctx, key, objectSizeHintFromContext(ctx, key))
}

func (s *ReadProtectedObjectStore) OpenReaderWithSize(ctx context.Context, key string, knownSize int64) (fileReader, error) {
	release, err := s.acquireRead(ctx)
	if err != nil {
		return nil, err
	}
	r, err := openFileReaderWithSize(ctx, s.Inner, key, knownSize)
	if err != nil {
		release()
		return nil, err
	}
	return &managedFileReader{ReaderAtSeeker: r, ctx: ctx, close: func() error { defer release(); return r.Close() }}, nil
}

func (s *MeteredObjectStore) OpenReader(ctx context.Context, key string) (fileReader, error) {
	return s.OpenReaderWithSize(ctx, key, objectSizeHintFromContext(ctx, key))
}

func (s *MeteredObjectStore) OpenReaderWithSize(ctx context.Context, key string, knownSize int64) (fileReader, error) {
	ctx, done := s.start(ctx, "read_file", key, -1)
	r, err := openFileReaderWithSize(ctx, s.Inner, key, knownSize)
	if err != nil {
		done(err)
		return nil, err
	}
	return &managedFileReader{ReaderAtSeeker: r, ctx: ctx, close: func() error { err := r.Close(); done(err); return err }}, nil
}
