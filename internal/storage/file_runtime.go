package storage

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"

	bolt "go.etcd.io/bbolt"
	"golang.org/x/sync/semaphore"
)

var ErrDataDirectoryLocked = errors.New("data directory is in use")
var ErrFileStoreClosed = errors.New("file store is closed")

// OpenFileStore owns the entire directory until Close. All processes, including
// offline tools, must acquire this lock before accessing a live database.
// Opening performs journal recovery, but never scans the ordinary object tree
// for historical garbage. Use CleanupFileStore during offline maintenance.
func OpenFileStore(root string) (*FileStore, error) {
	return openFileStore(root, false, nil)
}

// OpenFileStoreForRecovery holds the normal directory lock while allowing the
// runtime-restore tool to finish an interrupted, journaled installation.
func OpenFileStoreForRecovery(root string) (*FileStore, error) { return openFileStore(root, true, nil) }

func openFileStore(root string, recovery bool, logger StartupCleanupLogger) (*FileStore, error) {
	root, err := filepath.Abs(root)
	if err != nil {
		return nil, err
	}
	if err := ensureDurableDirectory(root); err != nil {
		return nil, err
	}
	s := NewFileStore(root)
	if err := s.verifySafeParent(filepath.Join(root, ".graphdb.lock")); err != nil {
		return nil, err
	}
	fd, err := syscall.Open(filepath.Join(root, ".graphdb.lock"), syscall.O_CREAT|syscall.O_RDWR|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0600)
	if err != nil {
		return nil, err
	}
	f := os.NewFile(uintptr(fd), ".graphdb.lock")
	if err := syscall.Flock(fd, syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		return nil, fmt.Errorf("%w: %s: %v", ErrDataDirectoryLocked, root, err)
	}
	s.runtime = &fileRuntime{lock: f, ioGate: semaphore.NewWeighted(directoryIOCapacity), etags: make(map[string]string), views: make(map[string]*localViewGate)}
	// With exclusive ownership, no export or install can still use these
	// temporary views left by a killed process. They are not recovery state.
	if err := removeAbandonedObjectViews(root); err != nil {
		s.Close()
		return nil, fmt.Errorf("clean abandoned object views: %w", err)
	}
	if recovery {
		return s, nil
	}
	if !recovery {
		if _, err := os.Lstat(filepath.Join(root, ".graphdb-runtime-restore.json")); err == nil || !os.IsNotExist(err) {
			s.Close()
			return nil, fmt.Errorf("runtime restore is incomplete; rerun runtime-restore with the original archive")
		}
	}
	if logger != nil {
		logger.Info("startup_cleanup_skipped", map[string]any{
			"data_dir": root, "reason": "offline_maintenance", "command": "graphdb cleanup-storage",
		})
	}
	if err := s.recoverRestoreDirectories(); err != nil {
		_ = s.Close()
		return nil, fmt.Errorf("recover local restore: %w", err)
	}
	if err := s.recoverReplication(); err != nil {
		_ = s.Close()
		return nil, fmt.Errorf("recover replicated application: %w", err)
	}
	return s, nil
}

// Ordinary file operations take one permit; directory publication takes all
// permits. Unlike RWMutex, queued operations can honor request cancellation.
const directoryIOCapacity = math.MaxInt64

type fileRuntime struct {
	ioGate                   *semaphore.Weighted
	directoryChanges         map[string]chan struct{}
	ingestAdmissions         map[string]*localViewGate
	walGenerations           map[string]int64
	publicationMu            sync.Mutex
	pendingDirectories       directorySyncBarrier
	pendingIndexDirectories  directorySyncBarrier
	pendingDeleteDirectories directorySyncBarrier
	generation               uint64
	manifests                map[string]localManifestEntry
	manifestBytes            int
	closed                   bool
	restoreErr               error
	active                   sync.WaitGroup
	views                    map[string]*localViewGate
	lock                     *os.File
	mu                       sync.Mutex
	etags                    map[string]string
	listeners                map[uint64]func(string)
	contextListeners         map[uint64]func(context.Context, string)
	listenerID               uint64
	closeOnce                sync.Once
	closeErr                 error
	restoreCleanup           chan restoreCleanupJob
	parentCleanup            chan []string
	parentCleanupStop        context.CancelFunc
	replicationMu            sync.Mutex
	replicationDB            *bolt.DB
	retainedCheckpoint       atomic.Pointer[[]byte]
	directoryScans           map[*fileDirectoryScan]struct{}
	directoryMutations       map[string]int
	directoryPrunes          map[string]chan struct{}
	pendingPrunes            map[string]string
}

func (s *FileStore) Close() error {
	if s.runtime == nil {
		s.gcEnumeration.invalidate("")
		s.ingestReceiptHints.invalidatePrefix("")
		return nil
	}
	s.runtime.closeOnce.Do(func() {
		s.runtime.mu.Lock()
		s.runtime.closed = true
		if s.runtime.restoreCleanup != nil {
			close(s.runtime.restoreCleanup)
		}
		if s.runtime.parentCleanup != nil {
			s.runtime.parentCleanupStop()
			close(s.runtime.parentCleanup)
		}
		s.runtime.mu.Unlock()
		s.runtime.active.Wait()
		s.gcEnumeration.invalidate("")
		s.ingestReceiptHints.invalidatePrefix("")
		s.runtime.replicationMu.Lock()
		journalErr := s.closeReplicationJournalLocked()
		s.runtime.replicationMu.Unlock()
		s.runtime.closeErr = errors.Join(s.closeEmptyDirectorySweep(), journalErr, s.closeReceiptDBs(""), syscall.Flock(int(s.runtime.lock.Fd()), syscall.LOCK_UN), s.runtime.lock.Close())
	})
	return s.runtime.closeErr
}

func (s *FileStore) Exclusive() bool { return s.runtime != nil }

func (s *FileStore) OnChange(listener func(string)) func() {
	if s.runtime == nil {
		return func() {}
	}
	r := s.runtime
	r.mu.Lock()
	r.listenerID++
	id := r.listenerID
	if r.listeners == nil {
		r.listeners = make(map[uint64]func(string))
	}
	r.listeners[id] = listener
	r.mu.Unlock()
	return sync.OnceFunc(func() { r.mu.Lock(); delete(r.listeners, id); r.mu.Unlock() })
}

func (s *FileStore) onChangeContext(listener func(context.Context, string)) func() {
	if s.runtime == nil {
		return func() {}
	}
	r := s.runtime
	r.mu.Lock()
	r.listenerID++
	id := r.listenerID
	if r.contextListeners == nil {
		r.contextListeners = make(map[uint64]func(context.Context, string))
	}
	r.contextListeners[id] = listener
	r.mu.Unlock()
	return sync.OnceFunc(func() { r.mu.Lock(); delete(r.contextListeners, id); r.mu.Unlock() })
}

func (s *FileStore) changed(key, etag string, removed bool) {

	s.changedContext(context.Background(), key, etag, removed)
}

func (s *FileStore) changedContext(ctx context.Context, key, etag string, removed bool) {
	if strings.Contains(key, "/ingest/") {
		s.ingestReceiptHints.invalidate(key)
	}
	if s.runtime == nil {
		return
	}
	s.runtime.mu.Lock()
	s.runtime.generation++
	s.runtime.invalidateViewFile(key, removed)
	delete(s.runtime.walGenerations, key)
	delete(s.runtime.etags, key)
	if s.isReceiptDB(key) {
		receiptPrefix := strings.TrimSuffix(key, receiptDatabase)
		for cachedKey := range s.runtime.etags {
			if strings.HasPrefix(cachedKey, receiptPrefix) {
				if _, isReceipt := s.receipt(cachedKey); isReceipt {
					delete(s.runtime.etags, cachedKey)
				}
			}
		}
	}
	if entry, ok := s.runtime.manifests[key]; ok {
		s.runtime.manifestBytes -= entry.bytes
		delete(s.runtime.manifests, key)
	}
	if etag != "" {
		if len(s.runtime.etags) >= 4096 {
			clear(s.runtime.etags)
		}
		s.runtime.etags[key] = etag
	}
	listeners := make([]func(string), 0, len(s.runtime.listeners))
	for _, listener := range s.runtime.listeners {
		listeners = append(listeners, listener)
	}
	contextListeners := make([]func(context.Context, string), 0, len(s.runtime.contextListeners))
	for _, listener := range s.runtime.contextListeners {
		contextListeners = append(contextListeners, listener)
	}
	s.runtime.mu.Unlock()
	for _, listener := range listeners {
		listener(key)
	}
	for _, listener := range contextListeners {
		listener(ctx, key)
	}
}

// The cache is valid only while this process owns the directory. Every local
// mutation invalidates it while holding the same per-key lock as metadata reads.
func (s *FileStore) objectState(key, path string, hash bool, observed ...*os.FileInfo) (string, bool, error) {
	if !hash || s.runtime == nil || s.isReceiptDB(key) {
		return readFileStoreObjectState(path, hash, observed...)
	}
	s.runtime.mu.Lock()
	etag, ok := s.runtime.etags[key]
	s.runtime.mu.Unlock()
	if ok {
		if len(observed) > 0 && observed[0] != nil {
			// A cached digest alone cannot supply the old byte size. Preserve
			// the digest cache while checking metadata for this mutation.
			_, exists, err := readFileStoreObjectState(path, false, observed...)
			return etag, exists, err
		}
		return etag, true, nil
	}
	etag, exists, err := readFileStoreObjectState(path, true, observed...)
	if err == nil && exists {
		s.runtime.mu.Lock()
		if len(s.runtime.etags) >= 4096 {
			clear(s.runtime.etags)
		}
		s.runtime.etags[key] = etag
		s.runtime.mu.Unlock()
	}
	return etag, exists, err
}

func (s *FileStore) invalidateStaleObjectMeta(key string, observed ObjectMeta) {
	if s.runtime == nil {
		return
	}
	s.runtime.mu.Lock()
	if cached, ok := s.runtime.etags[key]; ok && (!observed.Exists || cached != observed.ETag) {
		delete(s.runtime.etags, key)
	}
	s.runtime.mu.Unlock()
}

func exclusiveFileStore(objects ObjectStore) *FileStore {
	for objects != nil {
		if file, ok := objects.(*FileStore); ok {
			if file.Exclusive() {
				return file
			}
			return nil
		}
		u, ok := objects.(objectStoreUnwrapper)
		if !ok {
			return nil
		}
		next := u.UnwrapObjectStore()
		if next == objects {
			return nil
		}
		objects = next
	}
	return nil
}

func ensureDurableDirectory(dir string) error {
	return ensureDurableDirectoryMode(dir, 0755)
}

func ensureDurableDirectoryMode(dir string, mode os.FileMode) error {
	info, err := os.Lstat(dir)
	if err == nil {
		if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("unsafe data directory %q", dir)
		}
		if parent := filepath.Dir(dir); parent != dir {
			return syncDir(parent)
		}
		return nil
	}
	if !os.IsNotExist(err) {
		return err
	}
	parent := filepath.Dir(dir)
	// Parents above the requested data root may be mount-point aliases. Only
	// the data root itself and paths managed inside it must reject symlinks.
	if info, err := os.Stat(parent); os.IsNotExist(err) {
		if err := ensureDurableDirectoryMode(parent, mode); err != nil {
			return err
		}
	} else if err != nil {
		return err
	} else if !info.IsDir() {
		return fmt.Errorf("unsafe data directory %q", parent)
	}
	if err := os.Mkdir(dir, mode); err != nil && !os.IsExist(err) {
		return err
	}
	info, err = os.Lstat(dir)
	if err != nil {
		return err
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("unsafe data directory %q", dir)
	}
	return syncDir(parent)
}

func (s *FileStore) readMeta(ctx context.Context, key, path string) (ObjectMeta, error) {
	if s.isReceiptDB(key) {
		if _, err := os.Lstat(path); os.IsNotExist(err) {
			return ObjectMeta{Key: key}, ErrNotFound
		} else if err != nil {
			return ObjectMeta{Key: key}, err
		}
		data, err := s.readReceiptDBSnapshot(ctx, key)
		if err != nil {
			return ObjectMeta{Key: key}, err
		}
		return ObjectMeta{Key: key, ETag: sha256Hex(data), Exists: true}, nil
	}
	unlock := s.lockObject(key)
	defer unlock()
	if err := objectContextErr(ctx); err != nil {
		return ObjectMeta{Key: key}, err
	}
	etag, exists, err := s.objectState(key, path, true)
	if err != nil {
		return ObjectMeta{Key: key}, err
	}
	if !exists {
		return ObjectMeta{Key: key}, ErrNotFound
	}
	return ObjectMeta{Key: key, ETag: etag, Exists: true}, nil
}

func (s *TenantStore) localFileStore() *FileStore {
	if s == nil {
		return nil
	}
	if s.files != nil {
		return s.files
	}
	return exclusiveFileStore(s.Objects)
}

func (s *FileStore) beginOperation(ctx context.Context, key string) (func(), error) {
	release, err := s.beginLifecycleOperation(ctx)
	if err != nil || s.runtime == nil {
		return release, err
	}
	unlock, err := s.lockDirectoryIOForKey(ctx, key)
	if err != nil {
		release()
		return nil, err
	}
	return func() { unlock(); release() }, nil
}

func (s *FileStore) lockDirectoryIO(ctx context.Context) (func(), error) {
	return s.lockDirectoryIOWeight(ctx, 1)
}

func (s *FileStore) lockDirectoryIOWeight(ctx context.Context, weight int64) (func(), error) {
	if s.runtime == nil {
		return func() {}, nil
	}
	if err := s.runtime.ioGate.Acquire(ctx, weight); err != nil {
		return nil, err
	}
	s.runtime.mu.Lock()
	operationErr := s.runtime.restoreErr
	s.runtime.mu.Unlock()
	if err := errors.Join(ctx.Err(), operationErr); err != nil {
		s.runtime.ioGate.Release(weight)
		return nil, err
	}
	return func() { s.runtime.ioGate.Release(weight) }, nil
}

func (s *FileStore) beginLifecycleOperation(ctx context.Context) (func(), error) {
	if err := objectContextErr(ctx); err != nil {
		return nil, err
	}
	if s.runtime == nil {
		return func() {}, nil
	}
	s.runtime.mu.Lock()
	defer s.runtime.mu.Unlock()
	if s.runtime.closed {
		return nil, ErrFileStoreClosed
	}
	if s.runtime.restoreErr != nil {
		return nil, s.runtime.restoreErr
	}
	s.runtime.active.Add(1)
	return s.runtime.active.Done, nil
}

// OpenFileStoreWithStartupLogger reports that full-tree cleanup is deferred to
// offline maintenance. Required journal recovery still completes before return.
func OpenFileStoreWithStartupLogger(root string, logger StartupCleanupLogger) (*FileStore, error) {
	return openFileStore(root, false, logger)
}

// Optional maintenance must not queue an exclusive waiter: semaphore fairness
// would otherwise block subsequent foreground IO behind a slow shared reader.
func (s *FileStore) tryLockDirectoryIO(ctx context.Context, weight int64) (func(), bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	if s.runtime == nil {
		return func() {}, true, nil
	}
	if !s.runtime.ioGate.TryAcquire(weight) {
		return nil, false, nil
	}
	s.runtime.mu.Lock()
	operationErr := s.runtime.restoreErr
	s.runtime.mu.Unlock()
	if err := errors.Join(ctx.Err(), operationErr); err != nil {
		s.runtime.ioGate.Release(weight)
		return nil, false, err
	}
	return func() { s.runtime.ioGate.Release(weight) }, true, nil
}

func (s *TenantStore) hasStandardLocalObjectChain() bool {
	obj := s.Objects
	for obj != nil {
		switch wrapped := obj.(type) {
		case *FileStore:
			return wrapped.Exclusive()
		case *WriterObjectCache:
			obj = wrapped.UnwrapObjectStore()
		case *MeteredObjectStore:
			obj = wrapped.UnwrapObjectStore()
		case *ReadProtectedObjectStore:
			obj = wrapped.UnwrapObjectStore()
		default:
			return false
		}
	}
	return false
}
