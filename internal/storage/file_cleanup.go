package storage

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"syscall"
	"time"

	"go.opentelemetry.io/otel/attribute"
)

// Pruning runs after object operations and their publication barriers. Trying
// all IO permits excludes the gap between another writer's mkdir and rename
// without queuing an exclusive waiter ahead of foreground IO.
// Replication retains its directories until journal recovery/commit completes.
func (s *FileStore) pruneEmptyObjectParents(ctx context.Context, keys []string) error {
	_, err := s.pruneEmptyObjectParentsStep(ctx, keys)
	return err
}

func (s *FileStore) pruneEmptyObjectParentsStep(ctx context.Context, keys []string) (more bool, result error) {
	if s.runtime == nil || IsReplicatedContext(ctx) {
		return false, nil
	}
	release, err := s.beginLifecycleOperation(ctx)
	if err != nil {
		return false, err
	}
	defer release()
	keys = s.takePendingParentPrunes(keys)
	if len(keys) == 0 {
		return false, nil
	}
	ctx, span := startStorageSpan(ctx, "graphdb.storage.gc.prune_empty_directories")
	outcome, removed := 0, 0
	defer func() {
		if result != nil {
			outcome = 4
			if errors.Is(result, context.Canceled) || errors.Is(result, context.DeadlineExceeded) {
				outcome = 3
			}
		}
		s.inodes.prune[outcome].Add(1)
		span.SetAttributes(attribute.String("graphdb.prune.result", pruneOutcomes[outcome]),
			attribute.Int("graphdb.prune.candidate_keys", len(keys)), attribute.Int("graphdb.prune.deleted_directories", removed))
		endStorageSpan(span, result)
	}()
	processed := 0
	defer func() {
		more = processed < len(keys)
		if more {
			s.deferParentPrunes(keys[processed:])
		}
	}()
	var unlock func()
	dirty := make(map[string]struct{})
	syncParents := func() error {
		parents := make([]string, 0, len(dirty))
		for dir := range dirty {
			parents = append(parents, dir)
		}
		sort.Strings(parents)
		err := runIndexWriteJobs(context.Background(), len(parents), func(_ context.Context, index int) error {
			err := syncDir(parents[index])
			if os.IsNotExist(err) {
				return nil
			}
			return err
		})
		clear(dirty)
		return err
	}
	defer func() {
		if unlock != nil {
			result = errors.Join(result, syncParents())
			unlock()
		}
	}()
	root, err := filepath.Abs(s.root)
	if err != nil {
		return false, err
	}
	seen := make(map[string]bool)
	started := time.Now()
	for ; processed < len(keys); processed++ {
		key := keys[processed]
		if err := ctx.Err(); err != nil {
			return false, err
		}
		filename, err := s.path(key)
		if err != nil {
			return false, err
		}
		// Retain a bounded retry set for later deletes/GC, including GC passes
		// with no new deletions. Optional pruning never extends a busy batch.
		if processed >= maxParentPruneKeys || time.Since(started) >= parentPruneBudget {
			outcome = 2
			return false, nil
		}
		if seen[filepath.Dir(filename)] {
			continue
		}
		if unlock == nil {
			// Most control-file deletes leave a populated parent. Avoid queuing
			// a global barrier (which also blocks new readers) in that case.
			empty, err := s.emptyObjectParent(ctx, filename)
			if err != nil {
				return false, err
			}
			if !empty {
				continue
			}
			if time.Since(started) >= parentPruneBudget {
				outcome = 2
				return false, nil
			}
			var acquired bool
			unlock, acquired, err = s.tryLockDirectoryIO(ctx, directoryIOCapacity)
			if err != nil {
				return false, err
			}
			if !acquired {
				outcome = 1
				return false, nil
			}
			if err := s.syncPendingDirectories(); err != nil {
				return false, err
			}
			if err := s.syncPendingIndexDirectories(); err != nil {
				return false, err
			}
			clear(seen)
		}
		for dir := filepath.Dir(filename); dir != root; dir = filepath.Dir(dir) {
			if err := ctx.Err(); err != nil {
				return false, err
			}
			if time.Since(started) >= parentPruneBudget {
				outcome = 2
				return false, nil
			}
			if seen[dir] {
				break
			}
			rel, err := filepath.Rel(root, dir)
			if err != nil {
				return false, err
			}
			if fileStoreInternalPath(filepath.ToSlash(rel)) {
				break
			}
			s.runtime.mu.Lock()
			changing := s.directoryChangeLocked(filepath.ToSlash(rel)+"/") != nil
			s.runtime.mu.Unlock()
			if changing {
				break
			}
			if err := s.walkSafeDir(dir, false, nil); err != nil {
				if errors.Is(err, ErrNotFound) || os.IsNotExist(err) {
					continue
				}
				return false, err
			}
			if err := syscall.Rmdir(dir); err != nil {
				if errors.Is(err, syscall.ENOTEMPTY) || errors.Is(err, syscall.EEXIST) {
					break
				}
				if os.IsNotExist(err) {
					continue
				}
				return false, err
			}
			s.recordDirectoryChange(ctx, dir, inodeDeleted)
			removed++
			seen[dir] = true
			s.caseMu.Lock()
			for _, path := range []string{dir, filepath.Dir(dir)} {
				if cached, ok := s.directorySpellings[path]; ok {
					s.directorySpellingBytes -= cached.bytes
					delete(s.directorySpellings, path)
				}
			}
			s.caseMu.Unlock()
			delete(dirty, dir)
			dirty[filepath.Dir(dir)] = struct{}{}
		}
	}
	return false, nil
}

// Large replicated deletions should not spend their application deadline on
// empty directories. The bounded queue applies backpressure if pruning falls
// behind. Historical directory GC can recover any remaining directories after restart.
func (s *FileStore) pruneReplicatedObjectParents(ctx context.Context, keys []string) {
	if s.runtime == nil || len(keys) == 0 {
		return
	}
	if len(keys) <= 8 {
		pruneCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
		more, err := s.pruneEmptyObjectParentsStep(pruneCtx, keys)
		cancel()
		if err == nil && !more {
			return
		}
	}
	sort.Strings(keys)
	runtime := s.runtime
	runtime.mu.Lock()
	if runtime.closed {
		runtime.mu.Unlock()
		return
	}
	if runtime.parentCleanup == nil {
		runtime.parentCleanup = make(chan []string, 64)
		cleanup, cancel := context.WithCancel(context.Background())
		runtime.parentCleanupStop = cancel
		runtime.active.Add(1)
		go s.runParentCleanup(cleanup, runtime.parentCleanup)
	}
	select {
	case runtime.parentCleanup <- keys:
		runtime.mu.Unlock()
	default:
		runtime.mu.Unlock()
		pruneCtx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
		err := s.pruneEmptyObjectParents(pruneCtx, keys)
		cancel()
		if err != nil && !errors.Is(err, context.Canceled) {
			slog.Warn("replica directory cleanup queue saturated", "error", err)
		}
	}
}

func (s *FileStore) runParentCleanup(ctx context.Context, queue <-chan []string) {
	defer s.runtime.active.Done()
	for keys := range queue {
		for start := 0; start < len(keys) && ctx.Err() == nil; {
			end := min(len(keys), start+32)
			// A newer uncommitted application may have deleted another
			// file here. Its journal still needs the parent directory.
			s.runtime.replicationMu.Lock()
			step, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
			more, err := s.pruneEmptyObjectParentsStep(step, keys[start:end])
			cancel()
			s.runtime.replicationMu.Unlock()
			if errors.Is(err, context.DeadlineExceeded) || (err == nil && more) {
				select {
				case <-ctx.Done():
				case <-time.After(20 * time.Millisecond):
				}
				continue
			}
			if err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, ErrFileStoreClosed) {
				slog.Warn("prune empty replica object directories", "error", err)
			}
			start = end
		}
	}
}

// This is only a hint: rmdir rechecks emptiness under the exclusive IO gate.
// Reading one entry keeps the check bounded even in a very large directory.
func (s *FileStore) emptyObjectParent(ctx context.Context, filename string) (bool, error) {
	unlock, err := s.lockDirectoryIO(ctx)
	if err != nil {
		return false, err
	}
	defer unlock()
	dir := filepath.Dir(filename)
	if err := s.walkSafeDir(dir, false, nil); err != nil {
		if errors.Is(err, ErrNotFound) || os.IsNotExist(err) {
			return true, nil
		}
		return false, err
	}
	file, err := os.Open(dir)
	if os.IsNotExist(err) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	defer file.Close()
	_, err = file.Readdirnames(1)
	if errors.Is(err, io.EOF) {
		return true, nil
	}
	return false, err
}

// The process owns the data-directory lock and no writers have started yet.
// Walk in bounded batches, do not follow symlinks, and preserve all recovery
// namespaces. This also reclaims directories left by older binaries.
func cleanAbandonedObjectFiles(ctx context.Context, root string, logger StartupCleanupLogger) (err error) {
	progress := startStartupCleanupProgress(root, logger)
	defer func() { progress.finish(err) }()
	var walk func(string, string) error
	walk = func(dir, prefix string) (result error) {
		if err := ctx.Err(); err != nil {
			return err
		}
		progress.setOperation(dir, "open_dir")
		file, err := os.Open(dir)
		if err != nil {
			return err
		}
		progress.count(0, 1, 0, 0)
		defer file.Close()
		changed := false
		defer func() {
			if changed {
				progress.setOperation(dir, "sync_dir")
				result = errors.Join(result, syncDir(dir))
			}
		}()
		for {
			if err := ctx.Err(); err != nil {
				return err
			}
			progress.setOperation(dir, "read_dir")
			entries, err := file.ReadDir(256)
			progress.count(int64(len(entries)), 0, 0, 0)
			if err != nil && !errors.Is(err, io.EOF) {
				return err
			}
			for _, entry := range entries {
				if err := ctx.Err(); err != nil {
					return err
				}
				key := prefix + entry.Name()
				if fileStoreInternalPath(key) {
					continue
				}
				path := filepath.Join(dir, entry.Name())
				if entry.IsDir() {
					if err := walk(path, key+"/"); err != nil {
						return err
					}
					progress.setOperation(path, "remove_dir")
					if err := syscall.Rmdir(path); err == nil {
						changed = true
						progress.count(0, 0, 0, 1)
					} else if !errors.Is(err, syscall.ENOTEMPTY) && !errors.Is(err, syscall.EEXIST) {
						return err
					}
				} else if entry.Type().IsRegular() && isFileStoreTemp(path) {
					progress.setOperation(dir, "remove_temp_file")
					if err := os.Remove(path); err != nil {
						return err
					}
					changed = true
					progress.count(0, 0, 1, 0)
				}
			}
			if errors.Is(err, io.EOF) {
				return nil
			}
		}
	}
	return walk(root, "")
}

const (
	maxPendingParentPrunes = 1024
	maxParentPruneKeys     = 64
	parentPruneBudget      = 50 * time.Millisecond
)

func (s *FileStore) takePendingParentPrunes(keys []string) []string {
	r := s.runtime
	r.mu.Lock()
	pending := r.pendingPrunes
	r.pendingPrunes = nil
	r.mu.Unlock()
	if len(pending) == 0 {
		return keys
	}
	result := make([]string, 0, len(pending)+len(keys))
	for _, key := range pending {
		result = append(result, key)
	}
	return append(result, keys...)
}

// Only empty-directory reclamation is deferred; object deletion and its
// durability barrier have already completed. Bound memory and leave overflow
// or restart leftovers to explicit offline cleanup, never a full-tree scan.
func (s *FileStore) deferParentPrunes(keys []string) {
	r := s.runtime
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, key := range keys {
		parent := pathPrefixDir(key)
		if parent == "" {
			continue
		}
		if r.pendingPrunes == nil {
			r.pendingPrunes = make(map[string]string)
		}
		if _, exists := r.pendingPrunes[parent]; exists || len(r.pendingPrunes) < maxPendingParentPrunes {
			r.pendingPrunes[parent] = key
		} else {
			s.inodes.pruneDropped.Add(1)
		}
	}
}

// CleanupFileStore is explicit offline maintenance for a standalone data root.
// It acquires the normal ownership lock and completes required journal recovery
// before scanning. No FileStore is exposed to concurrent readers or writers.
func CleanupFileStore(ctx context.Context, root string, logger StartupCleanupLogger) (err error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	files, err := OpenFileStore(root)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, files.Close()) }()
	if err := files.CheckStandaloneDirectory(); err != nil {
		return err
	}
	if err := cleanAbandonedObjectFiles(ctx, files.root, logger); err != nil {
		return fmt.Errorf("clean abandoned object files: %w", err)
	}
	return nil
}
