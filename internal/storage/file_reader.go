package storage

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"sync"
	"syscall"

	"github.com/SamuelSupe/graphdb/v2/internal/storage/parquetio"
	"github.com/apache/arrow-go/v18/parquet"
)

type fileReader interface {
	parquet.ReaderAtSeeker
	io.Closer
}

type fileOpener interface {
	OpenReader(context.Context, string) (fileReader, error)
}

type managedFileReader struct {
	parquet.ReaderAtSeeker
	ctx   context.Context
	close func() error
	once  sync.Once
	err   error
}

func (r *managedFileReader) ReadAt(p []byte, off int64) (n int, err error) {
	defer func() {
		if !errors.Is(err, io.EOF) {
			recordReplicationFailure(r.ctx, err)
		}
	}()
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.ReaderAtSeeker.ReadAt(p, off)
}

func (r *managedFileReader) Seek(offset int64, whence int) (position int64, err error) {
	defer func() { recordReplicationFailure(r.ctx, err) }()
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.ReaderAtSeeker.Seek(offset, whence)
}

func (r *managedFileReader) Close() error {
	r.once.Do(func() {
		r.err = r.close()
		recordReplicationFailure(r.ctx, r.err)
	})
	return r.err
}

func openFileReader(ctx context.Context, objects ObjectStore, key string) (fileReader, error) {
	if opener, ok := objects.(fileOpener); ok {
		return opener.OpenReader(ctx, key)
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

func (s *FileStore) OpenReader(ctx context.Context, key string) (result fileReader, err error) {
	defer func() { recordReplicationFailure(ctx, err) }()
	releaseOperation, operationErr := s.beginLifecycleOperation(ctx)
	if operationErr != nil {
		return nil, operationErr
	}
	transferred := false
	defer func() {
		if !transferred {
			releaseOperation()
		}
	}()
	unlock, err := s.lockDirectoryIOForKey(ctx, key)
	if err != nil {
		return nil, err
	}
	// An open descriptor remains valid across directory renames. Only opening
	// it participates in the switch barrier; its lifetime still pins Close.
	unlocked := false
	defer func() {
		if !unlocked {
			unlock()
		}
	}()
	if err := objectContextErr(ctx); err != nil {
		return nil, err
	}
	if err := validateObjectKey(key); err != nil {
		return nil, err
	}
	path, err := s.path(key)
	if err != nil {
		return nil, err
	}
	openPackedFallback := func() (fileReader, error) {
		unlock()
		unlocked = true
		data, packedErr := s.packedReceipt(ctx, key)
		if packedErr != nil {
			return nil, packedErr
		}
		transferred = true
		return &managedFileReader{ReaderAtSeeker: bytes.NewReader(data), ctx: ctx, close: func() error { releaseOperation(); return nil }}, nil
	}
	if err := s.verifySafeMutationParent(ctx, path); err != nil {
		if errors.Is(err, ErrNotFound) {
			if _, isReceipt := s.receipt(key); isReceipt {
				return openPackedFallback()
			}
		}
		return nil, err
	}
	fd, err := syscall.Open(path, syscall.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK|syscall.O_CLOEXEC, 0)
	if os.IsNotExist(err) {
		if _, isReceipt := s.receipt(key); isReceipt {
			return openPackedFallback()
		}
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	f := os.NewFile(uintptr(fd), key)
	info, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	if !info.Mode().IsRegular() {
		f.Close()
		return nil, ErrNotFound
	}
	transferred = true
	return &managedFileReader{ReaderAtSeeker: f, ctx: ctx, close: func() error { defer releaseOperation(); return f.Close() }}, nil
}

func (s *MeteredObjectStore) UnwrapObjectStore() ObjectStore       { return s.Inner }
func (s *ReadProtectedObjectStore) UnwrapObjectStore() ObjectStore { return s.Inner }
func (s *DelayedReadObjectStore) UnwrapObjectStore() ObjectStore   { return s.Inner }

func (s *WriterObjectCache) Exists(ctx context.Context, key string) (exists bool, err error) {
	defer func() { recordReplicationFailure(ctx, err) }()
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
	defer func() { recordReplicationFailure(ctx, err) }()
	if err := objectContextErr(ctx); err != nil {
		return nil, err
	}
	if data, hit, cacheErr := s.getReadOnlyData(key); hit || cacheErr != nil {
		if cacheErr != nil {
			return nil, cacheErr
		}
		return &managedFileReader{ReaderAtSeeker: bytes.NewReader(data), ctx: ctx, close: func() error { return nil }}, nil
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
