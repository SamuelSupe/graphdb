package storage

import (
	"context"
	"path/filepath"
	"strings"
)

// Mutations pin their parent and its ancestors from before mkdir/validation
// through rename/unlink and the durability barrier (or pending-sync handoff).
// Reads need no pin: rmdir cannot remove a directory containing a live file.
// Pins only contain active operations, not a cache of historical directories.
func (s *FileStore) beginFileMutation(ctx context.Context, key string) (func(), error) {
	release, err := s.beginOperation(ctx, key)
	if err != nil || s.runtime == nil {
		return release, err
	}
	if err := validateObjectKey(key); err != nil {
		release()
		return nil, err
	}
	filename, err := s.path(key)
	if err != nil {
		release()
		return nil, err
	}
	parent := directoryMutationKey(filepath.Dir(filename))
	root := directoryMutationKey(s.root)
	r := s.runtime
	for {
		if err := ctx.Err(); err != nil {
			release()
			return nil, err
		}
		r.mu.Lock()
		var wait <-chan struct{}
		for dir, done := range r.directoryPrunes {
			if directoryContains(dir, parent) {
				wait = done
				break
			}
		}
		if wait == nil {
			if r.directoryMutations == nil {
				r.directoryMutations = make(map[string]int)
			}
			for dir := parent; dir != root; dir = filepath.Dir(dir) {
				r.directoryMutations[dir]++
			}
			r.mu.Unlock()
			return func() {
				r.mu.Lock()
				for dir := parent; dir != root; dir = filepath.Dir(dir) {
					if r.directoryMutations[dir]--; r.directoryMutations[dir] == 0 {
						delete(r.directoryMutations, dir)
					}
				}
				r.mu.Unlock()
				release()
			}, nil
		}
		r.mu.Unlock()
		// Only a mutation beneath the directory being removed waits. Both
		// operations already hold shared IO permits; the pruner never acquires
		// another permit while holding this guard, even if a restore queues.
		select {
		case <-wait:
		case <-ctx.Done():
			release()
			return nil, ctx.Err()
		}
	}
}

// Case-fold coordination keys conservatively cover aliases on case-insensitive
// filesystems. Object path validation and spelling checks are unchanged.
func directoryMutationKey(dir string) string { return strings.ToLower(dir) }

func directoryContains(parent, child string) bool {
	return parent == child || strings.HasPrefix(child, parent+string(filepath.Separator))
}

// Caller holds one shared IO permit against directory replacement and legacy
// parent pruning. The mutex protects only registrations, never filesystem IO.
func (s *FileStore) tryBeginDirectoryPrune(key string) (func(), string) {
	r := s.runtime
	filename := filepath.Join(s.root, filepath.FromSlash(key))
	canonical := directoryMutationKey(filename)
	r.mu.Lock()
	defer r.mu.Unlock()
	if s.directoryChangeLocked(key+"/") != nil {
		return nil, "directory_change"
	}
	if r.directoryMutations[canonical] != 0 {
		return nil, "active_mutation"
	}
	if r.pendingDirectories.pending(filename) || r.pendingIndexDirectories.pending(filename) || r.pendingDeleteDirectories.pending(filename) {
		return nil, "pending_batch_sync"
	}
	if pending := s.pendingDirectorySync.Load(); pending != nil && directoryMutationKey(*pending) == canonical {
		return nil, "pending_mkdir_sync"
	}
	for dir := range r.directoryPrunes {
		if directoryContains(dir, canonical) || directoryContains(canonical, dir) {
			return nil, "directory_prune"
		}
	}
	if r.directoryPrunes == nil {
		r.directoryPrunes = make(map[string]chan struct{})
	}
	done := make(chan struct{})
	r.directoryPrunes[canonical] = done
	return func() {
		r.mu.Lock()
		delete(r.directoryPrunes, canonical)
		close(done)
		r.mu.Unlock()
	}, ""
}
