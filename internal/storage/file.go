package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	bolt "go.etcd.io/bbolt"
)

type FileStore struct {
	receiptPrefix          string
	receiptReadOnly        bool
	receiptMu              sync.Mutex
	receiptDBs             map[string]*receiptDBHandle
	receiptWork            map[string]uint64
	receiptRevision        uint64
	caseMu                 sync.RWMutex
	caseMode               atomic.Int32
	directorySpellings     map[string]directorySpellings
	directorySpellingBytes int
	diskPolicy             DiskSpacePolicy
	diskProbe              func(string) (DiskSpaceStatus, error)
	compactionDiskMu       sync.Mutex
	compactionInodes       int64
	replicatedWrites       atomic.Bool
	directoryMu            sync.RWMutex
	pendingDirectorySync   atomic.Pointer[string]
	runtime                *fileRuntime
	root                   string
	rootAbsOnce            sync.Once
	rootAbs                string
	rootAbsErr             error
	lockMu                 sync.Mutex
	objectLocks            map[string]*fileObjectLock
	inodes                 inodeMetrics
	emptyDirectoryGC       emptyDirectorySweep
	emptyDirectoryGCPool   emptyDirectoryPool
	gcEnumeration          gcEnumerationCache
	ingestReceiptHints     ingestReceiptHintCache
}

func (s *FileStore) Probe(ctx context.Context) error {
	// Probe only touches its own temporary file, never a published object.
	// Waiting for directory publication would turn slow maintenance into an
	// apparent disk outage and remove every healthy replica from the gateway.
	releaseOperation, operationErr := s.beginLifecycleOperation(ctx)
	if operationErr != nil {
		err := operationErr
		return err
	}
	defer releaseOperation()
	if err := objectContextErr(ctx); err != nil {
		return err
	}
	root, err := s.path("")
	if err != nil {
		return err
	}
	info, err := os.Lstat(root)
	if err != nil {
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("object directory %q is a symlink", root)
	}
	if !info.IsDir() {
		return fmt.Errorf("object root %q is not a directory", root)
	}
	file, err := os.CreateTemp(root, ".tmp-probe-*")
	if err != nil {
		return err
	}
	_, writeErr := file.Write([]byte{0})
	if writeErr == nil {
		writeErr = file.Sync()
	}
	return errors.Join(writeErr, file.Close(), os.Remove(file.Name()), ctx.Err())
}

func NewFileStore(root string) *FileStore {
	return &FileStore{root: root, objectLocks: map[string]*fileObjectLock{}}
}

func (s *FileStore) Get(ctx context.Context, key string) ([]byte, error) {
	data, _, err := s.get(ctx, key, nil, false)
	return data, err
}

// GetIfFileUnchanged checks a loose object's identity before reusing decoded
// contents. A nil body with non-nil metadata confirms the supplied file.
func (s *FileStore) GetIfFileUnchanged(ctx context.Context, key string, previous os.FileInfo) ([]byte, os.FileInfo, error) {
	return s.get(ctx, key, previous, true)
}

func (s *FileStore) get(ctx context.Context, key string, previous os.FileInfo, versioned bool) (_ []byte, _ os.FileInfo, err error) {
	defer func() { recordReplicationFailure(ctx, err) }()
	releaseOperation, operationErr := s.beginOperation(ctx, key)
	if operationErr != nil {
		return nil, nil, operationErr
	}
	defer releaseOperation()
	if err := objectContextErr(ctx); err != nil {
		return nil, nil, err
	}
	if err := validateObjectKey(key); err != nil {
		return nil, nil, err
	}
	path, err := s.path(key)
	if err != nil {
		return nil, nil, err
	}
	if err := s.verifySafeMutationParent(ctx, path); err != nil {
		if errors.Is(err, ErrNotFound) {
			data, err := s.packedReceipt(ctx, key)
			return data, nil, err
		}
		return nil, nil, err
	}
	info, err := os.Lstat(path)
	if os.IsNotExist(err) {
		data, err := s.packedReceipt(ctx, key)
		return data, nil, err
	}
	if err != nil {
		return nil, nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, nil, ErrNotFound
	}
	if s.isReceiptDB(key) {
		data, err := s.readReceiptDBSnapshot(ctx, key)
		return data, nil, err
	}
	if !versioned {
		data, err := os.ReadFile(path)
		if os.IsNotExist(err) {
			data, err = s.packedReceipt(ctx, key)
		}
		return data, nil, err
	}
	if previous != nil && sameObjectFile(previous, info) && sameFileChangeTime(previous, info) {
		return nil, info, nil
	}
	file, err := os.Open(path)
	if os.IsNotExist(err) {
		data, err := s.packedReceipt(ctx, key)
		return data, nil, err
	}
	if err != nil {
		return nil, nil, err
	}
	defer file.Close()
	opened, err := file.Stat()
	if err != nil {
		return nil, nil, err
	}
	if !opened.Mode().IsRegular() {
		return nil, nil, ErrNotFound
	}
	var data []byte
	if size := opened.Size(); size > 0 {
		var buf bytes.Buffer
		buf.Grow(int(size))
		if _, err := io.Copy(&buf, file); err != nil {
			return nil, nil, err
		}
		data = buf.Bytes()
	} else {
		data, err = io.ReadAll(file)
		if err != nil {
			return nil, nil, err
		}
	}
	after, err := file.Stat()
	if err != nil {
		return nil, nil, err
	}
	if !sameObjectFile(opened, after) {
		return nil, nil, fmt.Errorf("object %q changed while reading", key)
	}
	return data, opened, nil
}

func sameObjectFile(a, b os.FileInfo) bool {
	return os.SameFile(a, b) && a.Size() == b.Size() && a.Mode() == b.Mode() && a.ModTime().Equal(b.ModTime())
}
func (s *FileStore) GetWithMeta(ctx context.Context, key string) ([]byte, ObjectMeta, error) {
	data, err := s.Get(ctx, key)
	if err != nil {
		return nil, ObjectMeta{Key: key}, err
	}
	return data, ObjectMeta{Key: key, ETag: sha256Hex(data), Exists: true}, nil
}

func (s *FileStore) readReceiptDBSnapshot(ctx context.Context, key string) ([]byte, error) {
	return s.readReceiptDBSnapshotMode(ctx, key, false)
}

func (s *FileStore) readReceiptDBSnapshotLocked(ctx context.Context, key string) ([]byte, error) {
	return s.readReceiptDBSnapshotMode(ctx, key, true)
}

func (s *FileStore) readReceiptDBSnapshotMode(ctx context.Context, key string, objectLocked bool) ([]byte, error) {
	var snapshot bytes.Buffer
	if err := s.withReceiptDBMode(ctx, key, false, objectLocked, func(db *bolt.DB) error {
		return db.View(func(tx *bolt.Tx) error {
			_, err := tx.WriteTo(&snapshot)
			return err
		})
	}); err != nil {
		return nil, err
	}
	return snapshot.Bytes(), nil
}

func (s *FileStore) Exists(ctx context.Context, key string) (exists bool, err error) {
	defer func() { recordReplicationFailure(ctx, err) }()
	releaseOperation, operationErr := s.beginOperation(ctx, key)
	if operationErr != nil {
		return false, operationErr
	}
	defer releaseOperation()
	if err := objectContextErr(ctx); err != nil {
		return false, err
	}
	if err := validateObjectKey(key); err != nil {
		return false, err
	}
	path, err := s.path(key)
	if err != nil {
		return false, err
	}
	if err := s.verifySafeMutationParent(ctx, path); err != nil {
		if errors.Is(err, ErrNotFound) {
			_, packedErr := s.packedReceipt(ctx, key)
			if errors.Is(packedErr, ErrNotFound) {
				return false, nil
			}
			return packedErr == nil, packedErr
		}
		return false, err
	}
	_, ok, err := readFileStoreObjectState(path, false)
	if err != nil {
		return false, err
	}
	if ok {
		return true, nil
	}
	_, packedErr := s.packedReceipt(ctx, key)
	if errors.Is(packedErr, ErrNotFound) {
		return false, nil
	}
	return packedErr == nil, packedErr
}

func (s *FileStore) Head(ctx context.Context, key string) (result ObjectMeta, err error) {
	defer func() { recordReplicationFailure(ctx, err) }()
	releaseOperation, operationErr := s.beginOperation(ctx, key)
	if operationErr != nil {
		err := operationErr
		return ObjectMeta{Key: key}, err
	}
	defer releaseOperation()
	if err := objectContextErr(ctx); err != nil {
		return ObjectMeta{Key: key}, err
	}
	if err := validateObjectKey(key); err != nil {
		return ObjectMeta{Key: key}, err
	}
	path, err := s.path(key)
	if err != nil {
		return ObjectMeta{}, err
	}
	if err := s.verifySafeParent(path); err != nil && !errors.Is(err, ErrNotFound) {
		return ObjectMeta{Key: key}, err
	}
	meta, err := s.readMeta(ctx, key, path)
	if !errors.Is(err, ErrNotFound) {
		return meta, err
	}
	data, err := s.packedReceipt(ctx, key)
	if err != nil {
		return meta, err
	}
	return ObjectMeta{Key: key, ETag: sha256Hex(data), Exists: true}, nil
}

func (s *FileStore) Put(ctx context.Context, key string, data []byte) error {
	_, err := s.PutConditional(ctx, key, data, PutCondition{})
	return err
}

// PutReplicatedObject syncs the new file before renaming it. The active
// application journal still owns rollback and the directory barrier.
func (s *FileStore) PutReplicatedObject(ctx context.Context, key string, data []byte) error {
	journal := s.replicationJournal(ctx)
	if journal == nil {
		return ErrReplicationWriteRequired
	}
	_, err := s.putConditional(ctx, key, data, PutCondition{}, true)
	if err == nil {
		journal.syncOnWrite.Store(true)
	}
	return err
}

func (s *FileStore) PutConditional(ctx context.Context, key string, data []byte, condition PutCondition) (ObjectMeta, error) {
	return s.putConditional(ctx, key, data, condition, false)
}

func (s *FileStore) putConditional(ctx context.Context, key string, data []byte, condition PutCondition, syncOnWrite bool) (result ObjectMeta, err error) {
	defer func() { recordReplicationFailure(ctx, err) }()
	if err := s.checkReplicatedWrite(ctx); err != nil {
		return ObjectMeta{}, err
	}
	releaseOperation, operationErr := s.beginFileMutation(ctx, key)
	if operationErr != nil {
		err := operationErr
		return ObjectMeta{Key: key}, err
	}
	defer releaseOperation()
	if err := objectContextErr(ctx); err != nil {
		return ObjectMeta{Key: key}, err
	}
	if err := validateObjectKey(key); err != nil {
		return ObjectMeta{Key: key}, err
	}
	path, err := s.path(key)
	if err != nil {
		return ObjectMeta{}, err
	}
	unlock := s.lockObject(key)
	defer unlock()
	if meta, handled, err := s.putReceiptIfPacked(ctx, key, path, data, condition); handled {
		return meta, err
	}
	journal := s.replicationJournal(ctx)
	if err := s.ensureSafeParent(path, journal); err != nil {
		return ObjectMeta{}, err
	}
	var previous os.FileInfo
	var (
		currentETag string
		exists      bool
	)
	if s.isReceiptDB(key) && fileStorePutNeedsCurrentETag(condition) {
		snapshot, snapErr := s.readReceiptDBSnapshotLocked(ctx, key)
		if errors.Is(snapErr, ErrNotFound) {
			currentETag, exists, err = "", false, nil
		} else if snapErr != nil {
			return ObjectMeta{}, snapErr
		} else {
			currentETag, exists, err = sha256Hex(snapshot), true, nil
		}
	} else {
		currentETag, exists, err = s.objectState(key, path, fileStorePutNeedsCurrentETag(condition), &previous)
	}
	if err != nil {
		return ObjectMeta{}, err
	}
	if err := checkCondition(condition, currentETag, exists); err != nil {
		return ObjectMeta{Key: key, ETag: currentETag, Exists: exists}, err
	}
	if s.isReceiptDB(key) {
		if err := s.closeReceiptDB(ctx, key); err != nil {
			return ObjectMeta{}, err
		}
	}
	if err := objectContextErr(ctx); err != nil {
		return ObjectMeta{Key: key, ETag: currentETag, Exists: exists}, err
	}
	if files, batched := ctx.Value(fileBatchKey{}).(*FileStore); journal == nil && (!batched || files != s) {
		// A reused immutable file may belong to another in-flight batch.
		// Index/reverse-index catalogs drain index directories; foreground
		// commits, manifests and receipts only drain non-index directories.
		if isIndexObjectKey(key) {
			if err := s.syncPendingIndexDirectories(); err != nil {
				return ObjectMeta{}, err
			}
		} else {
			if err := s.syncPendingDirectories(); err != nil {
				return ObjectMeta{}, err
			}
		}
	}
	etag := ""
	defer func() { s.changedContext(ctx, key, etag, false) }()
	if err := s.journalObject(ctx, key); err != nil {
		return ObjectMeta{}, err
	}
	if !exists && condition.IfNoneMatch && !syncOnWrite {
		linked, linkErr := s.tryLinkImmutableFile(ctx, key, path, data)
		if linkErr != nil {
			return ObjectMeta{}, linkErr
		}
		if linked {
			etag = sha256Hex(data)
			return ObjectMeta{Key: key, ETag: etag, Exists: true}, nil
		}
	}
	ctx = context.WithValue(ctx, filePublicationKey{}, filePublication{files: s, key: key, exists: exists, previous: previous})
	if err := writeFileAtomicContext(ctx, s, path, data, journal, syncOnWrite); err != nil {
		return ObjectMeta{}, err
	}
	if receipt, ok := s.receipt(key); ok {
		s.queueReceiptDirectory(filepath.ToSlash(filepath.Dir(receipt.database)) + "/")
	}
	etag = sha256Hex(data)
	return ObjectMeta{Key: key, ETag: etag, Exists: true}, nil
}

func (s *FileStore) Delete(ctx context.Context, key string) error {
	return s.DeleteConditional(ctx, key, PutCondition{})
}

func (s *FileStore) DeleteConditional(ctx context.Context, key string, condition PutCondition) error {
	return s.deleteConditional(ctx, key, condition, false)
}

func (s *FileStore) deleteConditional(ctx context.Context, key string, condition PutCondition, reclaim bool) (err error) {
	if !reclaim {
		defer func() { recordReplicationFailure(ctx, err) }()
	}
	if err := s.checkReplicatedWrite(ctx); err != nil {
		return err
	}
	releaseOperation, operationErr := s.beginFileMutation(ctx, key)
	if operationErr != nil {
		err := operationErr
		return err
	}
	prune := false
	defer func() {
		releaseOperation()
		if prune {
			err = errors.Join(err, s.pruneEmptyObjectParents(ctx, []string{key}))
		}
	}()
	if err := objectContextErr(ctx); err != nil {
		return err
	}
	if err := validateObjectKey(key); err != nil {
		return err
	}
	path, err := s.path(key)
	if err != nil {
		return err
	}
	if err := objectContextErr(ctx); err != nil {
		return err
	}
	unlock := s.lockObject(key)
	defer unlock()
	if err := s.verifySafeMutationParent(ctx, path); err != nil {
		if errors.Is(err, ErrNotFound) {
			return s.deletePackedReceipt(ctx, key, condition)
		}
		return err
	}
	if reclaim {
		// A previous attempt may have unlinked the file and missed its directory barrier.
		s.replicationJournal(ctx).deferDirectorySync(filepath.Dir(path))
	}
	info, err := os.Lstat(path)
	if os.IsNotExist(err) {
		return s.deletePackedReceipt(ctx, key, condition)
	}
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		if reclaim {
			return fmt.Errorf("replication page %q is not a regular file", key)
		}
		if checkErr := checkCondition(condition, "", false); checkErr != nil {
			return checkErr
		}
		return nil
	}
	var (
		currentETag string
		exists      bool
	)
	if s.isReceiptDB(key) && condition.IfMatch != "" {
		snapshot, snapErr := s.readReceiptDBSnapshotLocked(ctx, key)
		if errors.Is(snapErr, ErrNotFound) {
			currentETag, exists, err = "", false, nil
		} else if snapErr != nil {
			return snapErr
		} else {
			currentETag, exists, err = sha256Hex(snapshot), true, nil
		}
	} else {
		currentETag, exists, err = s.objectState(key, path, condition.IfMatch != "")
	}
	if err != nil {
		return err
	}
	if err := checkCondition(condition, currentETag, exists); err != nil {
		return err
	}
	if !exists {
		return nil
	}
	if err := objectContextErr(ctx); err != nil {
		return err
	}
	if view, ok := ctx.Value(gcViewKey{}).(*gcView); ok && view.files == s && !view.canDelete(key) {
		return errGCViewPinned
	}
	if s.isReceiptDB(key) {
		if err := s.closeReceiptDB(ctx, key); err != nil {
			return err
		}
	}
	defer s.changedContext(ctx, key, "", true)
	journal := s.replicationJournal(ctx)
	gcFiles, gcBatched := ctx.Value(gcDeleteBatchKey{}).(*FileStore)
	gcBatched = gcBatched && gcFiles == s && journal == nil
	files, writeBatched := ctx.Value(fileBatchKey{}).(*FileStore)
	writeBatched = !gcBatched && writeBatched && files == s && journal == nil
	batched := gcBatched || writeBatched
	if batched {
		s.runtime.publicationMu.Lock()
	}
	unlockPublication := func() {
		if batched {
			batched = false
			s.runtime.publicationMu.Unlock()
		}
	}
	defer unlockPublication()
	if !reclaim {
		if err := s.journalObject(ctx, key); err != nil {
			return err
		}
	}
	err = os.Remove(path)
	if os.IsNotExist(err) {
		unlockPublication()
		if _, isReceipt := s.receipt(key); isReceipt {
			if packedErr := s.deletePackedReceipt(ctx, key, PutCondition{}); packedErr != nil && !errors.Is(packedErr, ErrNotFound) {
				return packedErr
			}
		}
		return nil
	}
	if err == nil {
		s.recordFileChange(ctx, key, inodeDeleted)
		s.recordObjectBytesRemoved(key, info, byteRemovalDeleted)
		if journal != nil {
			journal.forgetFileSync(path)
			journal.deferDeletedObject(filepath.Dir(path), key, !reclaim)
		} else if gcBatched {
			s.runtime.pendingDeleteDirectories.mark(filepath.Dir(path))
			unlockPublication()
		} else if writeBatched {
			s.runtime.pendingDirectories.mark(filepath.Dir(path))
			unlockPublication()
		} else {
			if err := syncDir(filepath.Dir(path)); err != nil {
				return err
			}
			prune = true
		}
		if _, isReceipt := s.receipt(key); isReceipt {
			// Clear any crash-duplicated packed copy outside publicationMu so
			// opening the receipt DB cannot self-deadlock on syncPendingDirectories
			// or invert objectLock -> publicationMu.
			if packedErr := s.deletePackedReceipt(ctx, key, PutCondition{}); packedErr != nil && !errors.Is(packedErr, ErrNotFound) {
				return packedErr
			}
		}
		return nil
	}
	return err
}

func (s *FileStore) List(ctx context.Context, prefix string) ([]ObjectInfo, error) {
	items, _, err := s.ListPage(ctx, prefix, "", 0)
	return items, err
}

func (s *FileStore) listWalkRoot(root string, prefix string) (string, error) {
	if prefix == "" {
		return root, nil
	}
	if strings.Contains(prefix, "\\") || filepath.IsAbs(filepath.FromSlash(prefix)) {
		return "", fmt.Errorf("invalid object prefix %q", prefix)
	}
	cleanPrefix := strings.Trim(prefix, "/")
	if cleanPrefix == "" {
		return root, nil
	}
	parts := strings.Split(cleanPrefix, "/")
	for _, part := range parts {
		if part == "." || part == ".." || part == "" {
			return "", fmt.Errorf("invalid object prefix %q", prefix)
		}
	}
	base := cleanPrefix
	if !strings.HasSuffix(prefix, "/") {
		base = pathPrefixDir(cleanPrefix)
	}
	if base == "" {
		return root, nil
	}
	return filepath.Join(root, filepath.FromSlash(base)), nil
}

func pathPrefixDir(prefix string) string {
	index := strings.LastIndex(prefix, "/")
	if index < 0 {
		return ""
	}
	return prefix[:index]
}

func (s *FileStore) path(key string) (string, error) {
	if err := validateFileStoreKey(key); err != nil {
		return "", err
	}
	clean := filepath.Clean(filepath.FromSlash(key))
	if clean == "." {
		clean = ""
	}
	if filepath.IsAbs(clean) {
		return "", fmt.Errorf("invalid object key %q", key)
	}
	return filepath.Join(s.root, clean), nil
}

func validateFileStoreKey(key string) error {
	if key == "" {
		return nil
	}
	if key == emptyDirectoryCheckpoint || strings.HasPrefix(key, emptyDirectoryCheckpoint+"/") {
		return fmt.Errorf("reserved object key %q", key)
	}
	if key == fileRestoreDirectory || strings.HasPrefix(key, fileRestoreDirectory+"/") || key == replicationDirectory || strings.HasPrefix(key, replicationDirectory+"/") || key == ".graphdb-raft" || strings.HasPrefix(key, ".graphdb-raft/") {
		return fmt.Errorf("reserved object key %q", key)
	}
	if strings.Contains(key, "\\") || filepath.IsAbs(filepath.FromSlash(key)) {
		return fmt.Errorf("invalid object key %q", key)
	}
	for _, part := range strings.Split(key, "/") {
		if len(part) > 255 {
			return fmt.Errorf("%w: path component exceeds 255 bytes", errFileStoreKey)
		}
		if part == "" || part == "." || part == ".." {
			return fmt.Errorf("invalid object key %q", key)
		}
	}
	return nil
}

func writeFileAtomic(path string, data []byte) error {
	return writeFileAtomicContext(context.Background(), nil, path, data, nil, false)
}

var atomicTempSeq atomic.Uint64

func createAtomicTempFile(dir string) (*os.File, error) {
	pid := os.Getpid()
	for attempt := 0; attempt < 32; attempt++ {
		seq := atomicTempSeq.Add(1)
		name := filepath.Join(dir, ".tmp-"+strconv.Itoa(pid)+"-"+strconv.FormatUint(seq, 36))
		file, err := os.OpenFile(name, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o644)
		if err == nil {
			return file, nil
		}
		if !os.IsExist(err) {
			return nil, err
		}
	}
	file, err := os.CreateTemp(dir, ".tmp-")
	if err != nil {
		return nil, err
	}
	if err := file.Chmod(0o644); err != nil {
		name := file.Name()
		_ = file.Close()
		_ = os.Remove(name)
		return nil, err
	}
	return file, nil
}

func writeAllBytes(file *os.File, data []byte) error {
	for len(data) > 0 {
		n, err := file.Write(data)
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		data = data[n:]
	}
	return nil
}

func isIndexObjectKey(key string) bool {
	return strings.Contains(key, "/indexes/") || strings.Contains(key, "/extensions/")
}

func isIndexDirectoryPath(dir string) bool {
	slash := filepath.ToSlash(dir)
	return strings.Contains(slash, "/indexes/") || strings.HasSuffix(slash, "/indexes") ||
		strings.Contains(slash, "/extensions/") || strings.HasSuffix(slash, "/extensions")
}

func writeFileAtomicContext(ctx context.Context, store *FileStore, path string, data []byte, journal *replicationJournal, syncOnWrite bool) error {
	if bytes, ok := ctx.Value(fileBatchBytesKey{}).(*atomic.Int64); ok {
		bytes.Add(int64(len(data)))
	}
	return writeAtomicContext(ctx, store, path, journal, syncOnWrite, func(file *os.File) (int64, error) {
		return int64(len(data)), writeAllBytes(file, data)
	})
}

func writeReaderAtomicContext(ctx context.Context, store *FileStore, path string, reader io.Reader, journal *replicationJournal, syncOnWrite bool) error {
	return writeAtomicContext(ctx, store, path, journal, syncOnWrite, func(file *os.File) (int64, error) {
		return io.Copy(file, reader)
	})
}

func writeAtomicContext(ctx context.Context, store *FileStore, path string, journal *replicationJournal, syncOnWrite bool, write func(*os.File) (int64, error)) error {
	dir := filepath.Dir(path)
	// The destination may already use the filesystem's full component limit.
	file, err := createAtomicTempFile(dir)
	if err != nil {
		return err
	}
	publication, observed := ctx.Value(filePublicationKey{}).(filePublication)
	if observed {
		publication.files.inodes.temp[0].Add(1)
	}
	temp := file.Name()
	cleanup := true
	defer func() {
		if cleanup {
			err := os.Remove(temp)
			if observed {
				if err == nil {
					publication.files.inodes.temp[2].Add(1)
				} else if !os.IsNotExist(err) {
					publication.files.inodes.temp[3].Add(1)
				}
			}
		}
	}()
	written, err := write(file)
	if err != nil {
		_ = file.Close()
		return err
	}
	if journal == nil || syncOnWrite {
		files, batched := ctx.Value(fileBatchKey{}).(*FileStore)
		isBatched := batched && store != nil && files == store && files.runtime != nil && journal == nil
		var syncErr error
		if isBatched {
			syncErr = syncStorageFileData(file)
		} else {
			syncErr = syncStorageFile(file)
		}
		if syncErr != nil {
			_ = file.Close()
			return syncErr
		}
	}
	if err := file.Close(); err != nil {
		return err
	}
	return publishAtomicTempFile(ctx, store, dir, temp, path, journal, syncOnWrite, &cleanup, written)
}

func publishAtomicTempFile(ctx context.Context, store *FileStore, dir, temp, path string, journal *replicationJournal, syncOnWrite bool, cleanup *bool, written int64) error {
	files, batched := ctx.Value(fileBatchKey{}).(*FileStore)
	batched = batched && store != nil && files == store && files.runtime != nil && journal == nil
	if batched {
		files.runtime.publicationMu.Lock()
		defer files.runtime.publicationMu.Unlock()
	}
	if err := os.Rename(temp, path); err != nil {
		return err
	}
	*cleanup = false
	if publication, observed := ctx.Value(filePublicationKey{}).(filePublication); observed {
		operation := inodeCreated
		if publication.exists {
			operation = inodeReplaced
		}
		publication.files.inodes.temp[1].Add(1)
		publication.files.recordFileChange(ctx, publication.key, operation)
		publication.files.recordObjectBytesPublished(publication.key, publication.previous, written)
	}
	if journal != nil {
		if syncOnWrite {
			journal.forgetFileSync(path)
		} else {
			journal.deferFileSync(path)
		}
		journal.deferDirectorySync(dir)
		return nil
	}
	if batched {
		if isIndexDirectoryPath(dir) {
			files.runtime.pendingIndexDirectories.mark(dir)
		} else {
			files.runtime.pendingDirectories.mark(dir)
		}
		return nil
	}
	return syncDir(dir)
}

func syncDir(dir string) error {
	if GetDiskSyncMode() == DiskSyncAsync {
		return nil
	}
	file, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer file.Close()
	return syncStorageDir(file)
}

// Dot-prefixed business names are valid. Only runtime-owned root paths and
// unfinished atomic writes are excluded from a complete application snapshot.
func fileStoreInternalPath(key string) bool {
	root, _, _ := strings.Cut(key, "/")
	if root == emptyDirectoryCheckpoint {
		return true
	}
	if root == replicationDirectory || root == fileRestoreDirectory || root == ".graphdb-raft" || root == ".graphdb.lock" || root == ".graphdb-runtime-restore.json" || root == objectViewMarker {
		return true
	}
	for _, prefix := range []string{".snapshot-view-", ".graphdb-replication-snapshot-", ".maintenance-", ".runtime-restore-"} {
		if strings.HasPrefix(root, prefix) {
			return true
		}
	}
	return false
}

func isFileStoreTemp(path string) bool {
	name := filepath.Base(path)
	return (strings.HasPrefix(name, ".tmp-") && !strings.HasSuffix(name, ".parquet")) || name == ".graphdb.lock"
}

func fileStorePutNeedsCurrentETag(condition PutCondition) bool {
	return condition.IfMatch != "" || condition.IfNoneMatch
}
