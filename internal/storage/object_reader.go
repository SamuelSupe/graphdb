package storage

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync"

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

type genericReaderOpener interface {
	OpenReader(context.Context, string) (interface {
		io.Reader
		io.ReaderAt
		io.Seeker
		io.Closer
	}, error)
}

type managedFileReader struct {
	parquet.ReaderAtSeeker
	ctx   context.Context
	etag  string
	close func() error
	once  sync.Once
	err   error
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
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.ReaderAtSeeker.ReadAt(p, off)
}

func (r *managedFileReader) Seek(offset int64, whence int) (position int64, err error) {
	if err := r.ctx.Err(); err != nil {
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
		switch s := objects.(type) {
		case *WriterObjectCache:
			objects = s.Inner
			continue
		case *MeteredObjectStore:
			objects = s.Inner
			continue
		case *ReadProtectedObjectStore:
			objects = s.Inner
			continue
		case *DelayedReadObjectStore:
			objects = s.Inner
			continue
		}
		if _, ok := objects.(fileOpener); ok {
			return true
		}
		if _, ok := objects.(genericReaderOpener); ok {
			return true
		}
		if u, ok := objects.(objectStoreUnwrapper); ok {
			next := u.UnwrapObjectStore()
			if next != nil && next != objects {
				objects = next
				continue
			}
		}
		return false
	}
	return false
}

func isS3BackedStore(objects ObjectStore) bool {
	for objects != nil {
		switch s := objects.(type) {
		case *S3Store:
			return true
		case *WriterObjectCache:
			objects = s.Inner
			continue
		case *MeteredObjectStore:
			objects = s.Inner
			continue
		case *ReadProtectedObjectStore:
			objects = s.Inner
			continue
		case *DelayedReadObjectStore:
			objects = s.Inner
			continue
		}
		if u, ok := objects.(objectStoreUnwrapper); ok {
			next := u.UnwrapObjectStore()
			if next != nil && next != objects {
				objects = next
				continue
			}
		}
		return false
	}
	return false
}

func openFileReader(ctx context.Context, objects ObjectStore, key string) (fileReader, error) {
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
	key := firstIndexObjectKey(spec.Objects, "page", s.parquetEntityPageVersionKey(tenantID, version, spec.Shard))
	ctx, reader, err := openParquetDecodeReader(ctx, s.Objects, key)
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
	return openFileReader(ctx, s.Inner, key)
}

func (s *DelayedReadObjectStore) OpenReader(ctx context.Context, key string) (fileReader, error) {
	if err := s.wait(ctx); err != nil {
		return nil, err
	}
	return openFileReader(ctx, s.Inner, key)
}

func (s *ReadProtectedObjectStore) OpenReader(ctx context.Context, key string) (fileReader, error) {
	release, err := s.acquireRead(ctx)
	if err != nil {
		return nil, err
	}
	r, err := openFileReader(ctx, s.Inner, key)
	if err != nil {
		release()
		return nil, err
	}
	return &managedFileReader{ReaderAtSeeker: r, ctx: ctx, close: func() error { defer release(); return r.Close() }}, nil
}

func (s *MeteredObjectStore) OpenReader(ctx context.Context, key string) (fileReader, error) {
	ctx, done := s.start(ctx, "read_file", key, -1)
	r, err := openFileReader(ctx, s.Inner, key)
	if err != nil {
		done(err)
		return nil, err
	}
	return &managedFileReader{ReaderAtSeeker: r, ctx: ctx, close: func() error { err := r.Close(); done(err); return err }}, nil
}
