package storage

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
)

type immutableFileLinkKey struct{}

// Only the catalog publisher supplies this hint, from a content-addressed
// immutable catalog to its first-publication compatibility path. In particular,
// there are no reverse links, mutable sources or cross-tenant lock ordering.
type immutableFileLink struct {
	files          *FileStore
	source, target string
}

// Called with the destination's mutation pin, object lock and IfNoneMatch
// check held. All FileStore writes replace files atomically; later replacement
// or GC unlink of either path never modifies the other path's bytes.
func (s *FileStore) tryLinkImmutableFile(ctx context.Context, key, target string, data []byte) (bool, error) {
	hint, ok := ctx.Value(immutableFileLinkKey{}).(immutableFileLink)
	if !ok || hint.files != s || hint.target != key || hint.source == key ||
		s.runtime == nil || s.replicatedWrites.Load() || IsReplicatedContext(ctx) {
		return false, nil
	}
	if err := validateObjectKey(hint.source); err != nil {
		return false, err
	}
	source, err := s.path(hint.source)
	if err != nil {
		return false, err
	}
	unlock := s.lockObject(hint.source)
	defer unlock()
	if err := s.verifySafeParent(source); err != nil {
		if errors.Is(err, ErrNotFound) {
			return false, nil
		}
		return false, err
	}
	info, err := os.Lstat(source)
	if os.IsNotExist(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !info.Mode().IsRegular() {
		return false, fmt.Errorf("%w: immutable link source is not a regular file", errFileStoreKey)
	}
	etag, exists, err := s.objectState(hint.source, source, true)
	if err != nil {
		return false, err
	}
	if !exists || etag != sha256Hex(data) {
		// Semantic catalog equality need not imply identical parquet encoding.
		// Preserve PutConditional's exact byte contract on such retries.
		return false, nil
	}
	if err := objectContextErr(ctx); err != nil {
		return false, err
	}
	batch, batched := ctx.Value(fileBatchKey{}).(*FileStore)
	batched = batched && batch == s
	if batched {
		s.runtime.publicationMu.Lock()
		defer s.runtime.publicationMu.Unlock()
	}
	if err := os.Link(source, target); err != nil {
		if os.IsExist(err) {
			return false, ErrConflict
		}
		if os.IsNotExist(err) || errors.Is(err, syscall.EXDEV) || errors.Is(err, syscall.EOPNOTSUPP) ||
			errors.Is(err, syscall.EPERM) || errors.Is(err, syscall.EMLINK) {
			return false, nil // Unsupported filesystems retain the copy path.
		}
		return false, err
	}
	s.recordFileChange(ctx, key, inodeLinked)
	s.inodes.objectBytes.linked[inodeObjectKind(key)].Add(uint64(len(data)))
	dir := filepath.Dir(target)
	if batched {
		s.deferBatchDirectorySync(dir)
		return true, nil
	}
	// The source file was fsynced by its publication; the new directory entry
	// must become durable before the current catalog can point at this version.
	err = syncDir(dir)
	if err != nil {
		// Keep a failed barrier for the next publication to drain, even if
		// a retry sees the already linked path and skips the immutable write.
		// The destination mutation pin remains held through this handoff.
		s.runtime.publicationMu.Lock()
		s.deferBatchDirectorySync(dir)
		s.runtime.publicationMu.Unlock()
	}
	return true, err
}
