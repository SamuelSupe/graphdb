package storage

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/SamuelSupe/graphdb/v2/internal/observability"
	bolt "go.etcd.io/bbolt"
)

const replicationDirectory = ".graphdb-replication"
const maxReusableJournalBytes = 1 << 20
const replicationCheckpointPath = replicationDirectory + "/checkpoint.json"

// ReplicationIngestQueue identifies pending receipts at this applied position.
// A nil hint means the writer did not index the queue. Spilled queues use
// journaled membership objects instead of growing every Raft checkpoint.
type ReplicationIngestQueue struct {
	Count   int      `json:"count"`
	Keys    []string `json:"keys,omitempty"`
	Spilled bool     `json:"spilled,omitempty"`
}

type ReplicationCheckpoint struct {
	IngestQueue *ReplicationIngestQueue `json:"ingest_queue,omitempty"`
	Index       uint64                  `json:"index"`
	Response    []byte                  `json:"response,omitempty"`
}

// Only this replica owns the reclaim list. Snapshots carry the public checkpoint.
type replicationCommitMarker struct {
	ReplicationCheckpoint
	Reclaim []string `json:"reclaim,omitempty"`
}

// ReplicationRejectedError carries a deterministic application rejection. Only
// a clean rollback without a recorded file failure may return it directly.
type ReplicationRejectedError struct {
	Response []byte
}

func (*ReplicationRejectedError) Error() string {
	return "replicated application rejected the mutation"
}

type replicationJournal struct {
	ingestQueue *ReplicationIngestQueue
	retainsBase bool
	db          *bolt.DB
	files       *FileStore
	onCommit    []func()
	mu          sync.Mutex
	failure     error
	writers     atomic.Int32
	batched     atomic.Bool
	syncOnWrite atomic.Bool
	directoryMu sync.Mutex
	directories map[string]struct{}
	deleted     map[string]string
	fileMu      sync.Mutex
	fileSyncs   map[string]struct{}
	recordedMu  sync.RWMutex
	recorded    map[string]struct{}
	reclaim     []string
}

func (j *replicationJournal) isRecorded(key string) bool {
	j.recordedMu.RLock()
	_, ok := j.recorded[key]
	j.recordedMu.RUnlock()
	return ok
}

func (j *replicationJournal) markRecorded(key string) {
	j.recordedMu.Lock()
	if j.recorded == nil {
		j.recorded = make(map[string]struct{})
	}
	j.recorded[key] = struct{}{}
	j.recordedMu.Unlock()
}

func (j *replicationJournal) markRecordedSlice(entries []journalBeforeEntry) {
	j.recordedMu.Lock()
	if j.recorded == nil {
		j.recorded = make(map[string]struct{}, len(entries))
	}
	for _, entry := range entries {
		j.recorded[entry.key] = struct{}{}
	}
	j.recordedMu.Unlock()
}

type journalBeforeEntry struct {
	key   string
	value []byte
}

type replicationJournalKey struct{}

type replicationMetricsKey struct{}

type checkpointInReplicationJournalKey struct{}

// WithCheckpointInReplicationJournal lets a reusable journal hold the durable
// checkpoint. The caller must have activated a protocol that supports recovery.
func WithCheckpointInReplicationJournal(ctx context.Context) context.Context {
	return context.WithValue(ctx, checkpointInReplicationJournalKey{}, true)
}

func WithReplicationMetrics(ctx context.Context, metrics *observability.OperationMetrics) context.Context {
	if metrics == nil {
		return ctx
	}
	return context.WithValue(ctx, replicationMetricsKey{}, metrics)
}

func replicationOperation(ctx context.Context, name string) func(error) {
	metrics, _ := ctx.Value(replicationMetricsKey{}).(*observability.OperationMetrics)
	return metrics.Start(name)
}

func (s *FileStore) ReplicationCheckpoint() (ReplicationCheckpoint, error) {
	var data []byte
	if s.runtime != nil {
		if cached := s.runtime.retainedCheckpoint.Load(); cached != nil {
			data = *cached
		}
	}
	if data == nil {
		var err error
		data, err = os.ReadFile(filepath.Join(s.root, replicationCheckpointPath))
		if os.IsNotExist(err) {
			return ReplicationCheckpoint{}, nil
		}
		if err != nil {
			return ReplicationCheckpoint{}, err
		}
	}
	var checkpoint ReplicationCheckpoint
	err := json.Unmarshal(data, &checkpoint)
	return checkpoint, err
}

func (s *FileStore) closeReplicationJournalLocked() error {
	if s.runtime == nil {
		return nil
	}
	var closeErr error
	if s.runtime.replicationDB != nil {
		closeErr = s.runtime.replicationDB.Close()
		s.runtime.replicationDB = nil
	}
	s.runtime.mu.Lock()
	fenced := s.runtime.restoreErr != nil
	s.runtime.mu.Unlock()
	if closeErr != nil || fenced {
		return closeErr
	}
	cached := s.runtime.retainedCheckpoint.Load()
	if cached == nil {
		return nil
	}
	if err := writeFileAtomic(filepath.Join(s.root, replicationCheckpointPath), *cached); err != nil {
		return err
	}
	s.runtime.retainedCheckpoint.Store(nil)
	dir := filepath.Join(s.root, replicationDirectory)
	if err := os.Remove(filepath.Join(dir, "pending.db")); err != nil && !os.IsNotExist(err) {
		return err
	}
	return syncDir(dir)
}

func deferReplicationCommit(ctx context.Context, fn func()) bool {
	if ctx == nil || fn == nil {
		return false
	}
	journal, ok := ctx.Value(replicationJournalKey{}).(*replicationJournal)
	if !ok || journal == nil {
		return false
	}
	journal.mu.Lock()
	journal.onCommit = append(journal.onCommit, fn)
	journal.mu.Unlock()
	return true
}

// ApplyReplicated journals before-images before touching live objects. The
// commit marker covers both graph publication and the applied log position.
// Startup rolls back an interrupted application before any reader is admitted.
func (s *FileStore) ApplyReplicated(ctx context.Context, index uint64, id string, at time.Time, apply func(context.Context) ([]byte, error)) ([]byte, error) {
	if s.runtime != nil {
		s.runtime.replicationMu.Lock()
		defer s.runtime.replicationMu.Unlock()
	}
	end, err := s.beginLifecycleOperation(ctx)
	if err != nil {
		return nil, err
	}
	defer end()
	checkpoint, err := s.ReplicationCheckpoint()
	if err != nil {
		return nil, err
	}
	if index <= checkpoint.Index {
		return checkpoint.Response, nil
	}
	dir := filepath.Join(s.root, replicationDirectory)
	err = s.ensureSafeDirectory(dir, nil)
	if err != nil {
		return nil, err
	}
	finishOpen := replicationOperation(ctx, "replication_journal_open")
	pending := filepath.Join(dir, "pending.db")
	reused := s.runtime != nil && s.runtime.replicationDB != nil
	db, err := s.openReplicationJournal(pending, checkpoint)
	finishOpen(err)
	if err != nil {
		return nil, err
	}
	journal := &replicationJournal{db: db, files: s, ingestQueue: checkpoint.IngestQueue,
		retainsBase: s.runtime != nil && s.runtime.retainedCheckpoint.Load() != nil}
	applyCtx := context.WithValue(ReplicatedContext(ctx, id, at), replicationJournalKey{}, journal)
	response, applyErr := apply(applyCtx)
	journal.mu.Lock()
	// A handler can translate cancellation into an HTTP response before any
	// file operation records a failure. That response must not become durable.
	failure := errors.Join(journal.failure, ctx.Err())
	journal.mu.Unlock()
	if applyErr != nil || failure != nil {
		rejected, isRejection := applyErr.(*ReplicationRejectedError)
		if reused && isRejection && failure == nil && len(journal.directories) == 0 && len(journal.deleted) == 0 &&
			len(journal.fileSyncs) == 0 && len(journal.reclaim) == 0 {
			// The first before-image clears the previous commit marker.
			// With that marker intact this application wrote no live objects.
			untouched := false
			if err := db.View(func(tx *bolt.Tx) error {
				meta := tx.Bucket([]byte("meta"))
				untouched = meta != nil && meta.Get([]byte("committed")) != nil
				return nil
			}); err == nil && untouched {
				s.runtime.replicationDB = db
				return nil, rejected
			}
		}
		closeErr := db.Close()
		rollbackErr := errors.Join(closeErr, s.recoverReplicationOrFence())
		if isRejection && failure == nil && rollbackErr == nil {
			return nil, rejected
		}
		return nil, errors.Join(applyErr, failure, rollbackErr)
	}
	if err := s.syncReplicationObjects(ctx, journal); err != nil {
		return nil, errors.Join(err, db.Close(), s.recoverReplicationOrFence())
	}
	finishCheckpoint := replicationOperation(ctx, "replication_checkpoint")
	checkpoint = ReplicationCheckpoint{Index: index, Response: response, IngestQueue: journal.ingestQueue}
	data, err := json.Marshal(checkpoint)
	marker := data
	if err == nil && len(journal.reclaim) != 0 {
		marker, err = json.Marshal(replicationCommitMarker{ReplicationCheckpoint: checkpoint, Reclaim: journal.reclaim})
	}
	keep := false
	if err == nil {
		err = db.Update(func(tx *bolt.Tx) error {
			meta, err := tx.CreateBucketIfNotExists([]byte("meta"))
			if err != nil {
				return err
			}
			return meta.Put([]byte("committed"), marker)
		})
		if err == nil {
			err = db.View(func(tx *bolt.Tx) error {
				keep = tx.Size() <= maxReusableJournalBytes
				return nil
			})
		}
	}
	if err != nil || !keep || s.runtime == nil {
		err = errors.Join(err, db.Close())
		db = nil
	}
	if err != nil {
		finishCheckpoint(err)
		s.fenceReplicationFailure(err)
		return nil, err
	}
	// Publish the applied position only after all local unlinks are durable.
	// On interruption recovery finishes this list before any later prepare
	// can reuse one of its content-addressed pages.
	if err := s.reclaimReplicatedPages(applyCtx, journal); err != nil {
		if db != nil {
			err = errors.Join(err, db.Close())
		}
		finishCheckpoint(err)
		s.fenceReplicationFailure(err)
		return nil, err
	}
	retain := db != nil && ctx.Value(checkpointInReplicationJournalKey{}) == true
	if retain {
		s.runtime.retainedCheckpoint.Store(&data)
	} else {
		err = writeFileAtomic(filepath.Join(s.root, replicationCheckpointPath), data)
		if err == nil && s.runtime != nil {
			s.runtime.retainedCheckpoint.Store(nil)
		}
	}
	if err == nil && !keep {
		// The next application syncs a newly created name before any write.
		// Until then, a surviving journal can only recover this checkpoint.
		err = os.Remove(pending)
	}
	finishCheckpoint(err)
	if err != nil {
		if db != nil {
			err = errors.Join(err, db.Close())
		}
		s.fenceReplicationFailure(err)
		return nil, err
	}
	if db != nil {
		s.runtime.replicationDB = db
	}
	journal.mu.Lock()
	onCommit := journal.onCommit
	journal.onCommit = nil
	journal.mu.Unlock()
	for _, fn := range onCommit {
		fn()
	}
	// Keep rollback's parent directories intact until the checkpoint is durable.
	// Empty-directory cleanup is local housekeeping and cannot reject that entry.
	if len(journal.deleted) != 0 {
		keys := make([]string, 0, len(journal.deleted))
		for _, key := range journal.deleted {
			keys = append(keys, key)
		}
		s.pruneReplicatedObjectParents(ctx, keys)
	}
	return response, nil
}

func (s *FileStore) openReplicationJournal(pending string, checkpoint ReplicationCheckpoint) (*bolt.DB, error) {
	if s.runtime != nil && s.runtime.replicationDB != nil {
		db := s.runtime.replicationDB
		s.runtime.replicationDB = nil
		return db, nil
	}
	_, statErr := os.Stat(pending)
	if statErr != nil && !os.IsNotExist(statErr) {
		return nil, statErr
	}
	db, err := bolt.Open(pending, 0600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		return nil, err
	}
	// Coalesce concurrent before-images without delaying serial applications.
	db.MaxBatchSize = 8
	db.MaxBatchDelay = 100 * time.Microsecond
	if statErr == nil {
		err = db.View(func(tx *bolt.Tx) error {
			meta := tx.Bucket([]byte("meta"))
			if meta == nil || meta.Get([]byte("committed")) == nil {
				return fmt.Errorf("replication journal requires recovery before reuse")
			}
			var committed ReplicationCheckpoint
			if err := json.Unmarshal(meta.Get([]byte("committed")), &committed); err != nil {
				return err
			}
			if committed.Index != checkpoint.Index || !bytes.Equal(committed.Response, checkpoint.Response) {
				return fmt.Errorf("replication journal differs from the published checkpoint")
			}
			return nil
		})
	} else {
		err = syncDir(filepath.Dir(pending))
	}
	if err != nil {
		s.fenceReplicationFailure(err)
		return nil, errors.Join(err, db.Close())
	}
	return db, nil
}

func (s *FileStore) syncReplicationObjects(ctx context.Context, journal *replicationJournal) (err error) {
	finish := replicationOperation(ctx, "replication_object_sync")
	defer func() { finish(err) }()
	if err := s.syncPendingDirectories(); err != nil {
		return err
	}
	finishFiles := replicationOperation(ctx, "replication_sync_files")
	err = journal.syncFiles()
	finishFiles(err)
	if err != nil {
		return err
	}
	finishDirectories := replicationOperation(ctx, "replication_sync_directories")
	err = journal.syncDirectories()
	finishDirectories(err)
	return err
}

// SetReplicationIngestQueue publishes the hint with the same commit marker
// as the receipt changes. The application owns this journal exclusively.
func (s *FileStore) SetReplicationIngestQueue(ctx context.Context, hint *ReplicationIngestQueue) error {
	journal := s.replicationJournal(ctx)
	if journal == nil {
		return fmt.Errorf("ingest queue checkpoint requires a replicated application")
	}
	journal.ingestQueue = hint
	return nil
}

func (s *FileStore) replicationJournal(ctx context.Context) *replicationJournal {
	journal, _ := ctx.Value(replicationJournalKey{}).(*replicationJournal)
	if journal != nil && journal.files == s {
		return journal
	}
	return nil
}

// Before-images are durable before each mutation. A crash before this barrier
// restores them, so intermediate renames need no separate directory sync.
// Every affected directory must be synced before the durable commit marker.
// Directory bookkeeping must not wait behind another file's before-image I/O.
func (j *replicationJournal) deferDirectorySync(dir string) {
	j.directoryMu.Lock()
	defer j.directoryMu.Unlock()
	if j.directories == nil {
		j.directories = make(map[string]struct{})
	}
	j.directories[dir] = struct{}{}
}

func (j *replicationJournal) deferDeletedObject(dir, key string, durable bool) {
	if durable {
		j.deferDirectorySync(dir)
	}
	j.directoryMu.Lock()
	defer j.directoryMu.Unlock()
	if j.deleted == nil {
		j.deleted = make(map[string]string)
	}
	j.deleted[dir] = key
}

func (j *replicationJournal) syncDirectories() error {
	j.directoryMu.Lock()
	defer j.directoryMu.Unlock()
	dirs := make([]string, 0, len(j.directories))
	for dir := range j.directories {
		dirs = append(dirs, dir)
	}
	sort.Strings(dirs)
	// Batched page publication can touch dozens of independent directories
	// after its file writers finish. Keep the smaller pool for deletion batches.
	workers := indexWriteConcurrency
	if j.batched.Load() && j.syncOnWrite.Load() && len(j.deleted) == 0 {
		workers = 16
	}
	if err := runWriteJobs(context.Background(), len(dirs), workers, func(_ context.Context, index int) error {
		return syncDir(dirs[index])
	}); err != nil {
		return err
	}
	clear(j.directories)
	return nil
}

func (s *FileStore) journalObject(ctx context.Context, key string) error {
	journal := s.replicationJournal(ctx)
	if journal == nil {
		return nil
	}
	// The first before-image is already durable. A repeated mutation needs no
	// new transaction; committing an empty bbolt update would still sync disk.
	if journal.isRecorded(key) {
		return nil
	}
	filename, err := s.path(key)
	if err != nil {
		return err
	}
	before, err := readBeforeImage(filename)
	if err != nil {
		return err
	}
	// Callers hold the object lock or the directory replacement gate until
	// Batch returns. Its callback may be retried; file reads stay outside it.
	persist := func(tx *bolt.Tx) error {
		bucket, err := beforeImages(tx, journal.retainsBase)
		if err != nil {
			return err
		}
		if bucket.Get([]byte(key)) != nil {
			return nil
		}
		return bucket.Put([]byte(key), before)
	}
	active := journal.writers.Add(1)
	defer journal.writers.Add(-1)
	if active == 1 {
		err = journal.db.Update(persist)
	} else {
		err = journal.db.Batch(persist)
	}
	if err == nil {
		journal.markRecorded(key)
	}
	return err
}

func beforeImages(tx *bolt.Tx, retainBase bool) (*bolt.Bucket, error) {
	var base []byte
	if meta := tx.Bucket([]byte("meta")); meta != nil && meta.Get([]byte("committed")) != nil {
		// The previous command left a durable marker. Reset it in the same
		// transaction as the first new before-images, before any object changes.
		if retainBase {
			base = bytes.Clone(meta.Get([]byte("committed")))
		}
		if err := meta.Delete([]byte("committed")); err != nil {
			return nil, err
		}
		if tx.Bucket([]byte("objects")) != nil {
			if err := tx.DeleteBucket([]byte("objects")); err != nil {
				return nil, err
			}
		}
	}
	bucket, err := tx.CreateBucketIfNotExists([]byte("objects"))
	if err != nil {
		return nil, err
	}
	if base != nil {
		// The internal path also prevents an older reader from rolling back
		// a retained checkpoint using the out-of-date JSON file.
		if err := bucket.Put([]byte(replicationCheckpointPath), base); err != nil {
			return nil, err
		}
	}
	return bucket, nil
}

// Prepared publication owns the application barrier, so none of these objects
// can change while their before-images are captured. Persist bounded groups
// before any mutation instead of syncing one rollback transaction per object.
// Small GC objects share up to 4096 entries; the 16 MiB bound still limits
// retained before-images. A 64-entry limit amplifies fsync for small files.
func (s *FileStore) journalObjects(ctx context.Context, keys []string) error {
	journal := s.replicationJournal(ctx)
	if journal == nil || len(keys) == 0 {
		return nil
	}
	for start := 0; start < len(keys); {
		before := make([]journalBeforeEntry, 0, min(len(keys)-start, 4096))
		seen := make(map[string]struct{}, min(len(keys)-start, 4096))
		bytes := 0
		for start < len(keys) && len(before) < 4096 && bytes < 16<<20 {
			if err := ctx.Err(); err != nil {
				return err
			}
			key := keys[start]
			start++
			if _, dup := seen[key]; dup || journal.isRecorded(key) {
				continue
			}
			seen[key] = struct{}{}
			filename, err := s.path(key)
			if err != nil {
				return err
			}
			if err := s.verifySafeMutationParent(ctx, filename); err != nil && !errors.Is(err, ErrNotFound) {
				return err
			}
			if info, err := os.Lstat(filename); err == nil && !info.Mode().IsRegular() {
				return fmt.Errorf("non-regular replication object %s", filename)
			} else if err != nil && !os.IsNotExist(err) {
				return err
			}
			value, err := readBeforeImage(filename)
			if err != nil {
				return err
			}
			before = append(before, journalBeforeEntry{key: key, value: value})
			bytes += len(value)
		}
		if len(before) == 0 {
			continue
		}
		sort.Slice(before, func(i, j int) bool { return before[i].key < before[j].key })
		if err := journal.db.Update(func(tx *bolt.Tx) error {
			bucket, err := beforeImages(tx, journal.retainsBase)
			if err != nil {
				return err
			}
			for _, entry := range before {
				if bucket.Get([]byte(entry.key)) == nil {
					if err := bucket.Put([]byte(entry.key), entry.value); err != nil {
						return err
					}
				}
			}
			return nil
		}); err != nil {
			return err
		}
		journal.markRecordedSlice(before)
	}
	return nil
}

// JournalReplicatedObjects records a set of before-images before the caller
// changes it. The replicated application must own all keys until it finishes.
func (s *FileStore) JournalReplicatedObjects(ctx context.Context, keys []string) (err error) {
	if journal := s.replicationJournal(ctx); journal != nil {
		journal.batched.Store(true)
		finish := replicationOperation(ctx, "replication_before_images")
		defer func() { finish(err) }()
	}
	return s.journalObjects(ctx, keys)
}

func (s *FileStore) journalDirectory(ctx context.Context, targetKey, incoming string) error {
	if _, ok := ctx.Value(replicationJournalKey{}).(*replicationJournal); !ok {
		return nil
	}
	target, err := s.path(targetKey)
	if err != nil {
		return err
	}
	keys := make(map[string]struct{})
	for _, root := range []string{target, incoming} {
		err := filepath.WalkDir(root, func(filename string, entry os.DirEntry, walkErr error) error {
			if os.IsNotExist(walkErr) {
				return nil
			}
			if walkErr != nil {
				return walkErr
			}
			if entry.IsDir() {
				return nil
			}
			if isFileStoreTemp(entry.Name()) {
				return nil
			}
			if !entry.Type().IsRegular() {
				return fmt.Errorf("non-regular replication object %s", filename)
			}
			relative, err := filepath.Rel(root, filename)
			if err != nil {
				return err
			}
			keys[filepath.ToSlash(filepath.Join(targetKey, relative))] = struct{}{}
			return ctx.Err()
		})
		if err != nil {
			return err
		}
	}
	ordered := make([]string, 0, len(keys))
	for key := range keys {
		ordered = append(ordered, key)
	}
	sort.Strings(ordered)
	return s.journalObjects(ctx, ordered)
}

func (s *FileStore) recoverReplication() error {
	dir := filepath.Join(s.root, replicationDirectory)
	filename := filepath.Join(dir, "pending.db")
	if _, err := os.Stat(filename); os.IsNotExist(err) {
		return nil
	} else if err != nil {
		return err
	}
	db, err := bolt.Open(filename, 0600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		return err
	}
	err = db.View(func(tx *bolt.Tx) error {
		if meta := tx.Bucket([]byte("meta")); meta != nil {
			if data := meta.Get([]byte("committed")); data != nil {
				var marker replicationCommitMarker
				if err := json.Unmarshal(data, &marker); err != nil {
					return err
				}
				if len(marker.Reclaim) != 0 {
					journal := &replicationJournal{files: s, reclaim: marker.Reclaim}
					ctx := context.WithValue(context.Background(), replicationJournalKey{}, journal)
					if err := s.reclaimReplicatedPages(ctx, journal); err != nil {
						return err
					}
					var err error
					data, err = json.Marshal(marker.ReplicationCheckpoint)
					if err != nil {
						return err
					}
				}
				return writeFileAtomic(filepath.Join(s.root, replicationCheckpointPath), data)
			}
		}
		bucket := tx.Bucket([]byte("objects"))
		if bucket == nil {
			return nil
		}
		var base []byte
		if data := bucket.Get([]byte(replicationCheckpointPath)); data != nil {
			var checkpoint ReplicationCheckpoint
			if err := json.Unmarshal(data, &checkpoint); err != nil || checkpoint.Index == 0 {
				return fmt.Errorf("invalid replication rollback checkpoint")
			}
			var err error
			base, err = json.Marshal(checkpoint)
			if err != nil {
				return err
			}
		}
		if err := bucket.ForEach(func(key, value []byte) error {
			name := string(key)
			if name == replicationCheckpointPath {
				return nil
			}
			if err := validateObjectKey(name); err != nil {
				return err
			}
			filename, err := s.path(name)
			if err != nil {
				return err
			}
			if err := s.ensureSafeParent(filename, nil); err != nil {
				return err
			}
			if len(value) == 0 {
				return fmt.Errorf("empty replication before-image")
			}
			unlock := s.lockObject(name)
			defer unlock()
			if value[0] == 0 {
				if err := os.Remove(filename); err != nil && !os.IsNotExist(err) {
					return err
				}
				if err := syncDir(filepath.Dir(filename)); err != nil {
					return err
				}
			} else if value[0] == 1 {
				if err := writeFileAtomic(filename, value[1:]); err != nil {
					return err
				}
			} else {
				return fmt.Errorf("invalid replication before-image")
			}
			s.changed(name, "", value[0] == 0)
			return nil
		}); err != nil {
			return err
		}
		if base != nil {
			return writeFileAtomic(filepath.Join(s.root, replicationCheckpointPath), base)
		}
		return nil
	})
	err = errors.Join(err, db.Close())
	if err != nil {
		return err
	}
	if err := os.Remove(filename); err != nil {
		return err
	}
	return syncDir(dir)
}

func recordReplicationFailure(ctx context.Context, err error) {
	if err == nil || errors.Is(err, ErrConflict) || errors.Is(err, ErrNotFound) || errors.Is(err, errFileStoreKey) {
		return
	}
	if journal, ok := ctx.Value(replicationJournalKey{}).(*replicationJournal); ok {
		journal.mu.Lock()
		journal.failure = errors.Join(journal.failure, err)
		journal.mu.Unlock()
	}
}

var ErrReplicationWriteRequired = errors.New("HA data changes require a committed Raft application")
var ErrRaftDataDirectory = errors.New("Raft replica data cannot be opened in standalone mode; restore the Raft configuration or import into a new standalone directory")

func (s *FileStore) CheckStandaloneDirectory() error {
	for _, dir := range []string{replicationDirectory, ".graphdb-raft"} {
		if _, err := os.Lstat(filepath.Join(s.root, dir)); err == nil {
			return ErrRaftDataDirectory
		} else if !os.IsNotExist(err) {
			return err
		}
	}
	return nil
}

// Persist the mode before joining, even when the Raft log is stored elsewhere
// and this replica has not applied its first entry yet.
func (s *FileStore) RequireReplicatedWrites() error {
	if err := s.ensureSafeDirectory(filepath.Join(s.root, replicationDirectory), nil); err != nil {
		return err
	}
	s.replicatedWrites.Store(true)
	return nil
}

func (s *FileStore) checkReplicatedWrite(ctx context.Context) error {
	if !s.replicatedWrites.Load() {
		return nil
	}
	journal, ok := ctx.Value(replicationJournalKey{}).(*replicationJournal)
	if !ok || journal.files != s {
		return ErrReplicationWriteRequired
	}
	return nil
}

func (s *FileStore) recoverReplicationOrFence() error {
	err := s.recoverReplication()
	if err != nil {
		s.fenceReplicationFailure(err)
	}
	return err
}

func (s *FileStore) fenceReplicationFailure(err error) {
	if err == nil || s.runtime == nil {
		return
	}
	s.runtime.mu.Lock()
	if s.runtime.restoreErr == nil {
		s.runtime.restoreErr = fmt.Errorf("replication journal recovery incomplete: %w", err)
	}
	s.runtime.mu.Unlock()
}

func readBeforeImage(filename string) ([]byte, error) {
	file, err := os.Open(filename)
	if os.IsNotExist(err) {
		return []byte{0}, nil
	}
	if err != nil {
		return nil, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return nil, err
	}
	size := info.Size()
	if size < 0 {
		size = 0
	}
	buf := make([]byte, 1, size+1)
	buf[0] = 1
	for {
		if len(buf) == cap(buf) {
			grown := make([]byte, len(buf), max(cap(buf)*2, len(buf)+512))
			copy(grown, buf)
			buf = grown
		}
		n, readErr := file.Read(buf[len(buf):cap(buf)])
		buf = buf[:len(buf)+n]
		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				return buf, nil
			}
			return nil, readErr
		}
	}
}
