package storage

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
)

var errFileStoreKey = fmt.Errorf("%w: invalid local object path", ErrInvalidArgument)

type preparedFileParentsKey struct{}

type preparedFileParents struct {
	files   *FileStore
	mu      sync.Mutex
	checked map[string]bool
}

// WithPreparedFileParents caches verified parent directories across a bounded
// multi-object read pass on the underlying local FileStore.
func WithPreparedFileParents(ctx context.Context, objects ObjectStore) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	files := unwrapAnyFileStore(objects)
	if files == nil {
		return ctx
	}
	if existing, ok := ctx.Value(preparedFileParentsKey{}).(*preparedFileParents); ok && existing.files == files {
		return ctx
	}
	return context.WithValue(ctx, preparedFileParentsKey{}, &preparedFileParents{
		files:   files,
		checked: make(map[string]bool),
	})
}

func unwrapAnyFileStore(objects ObjectStore) *FileStore {
	for objects != nil {
		if files, ok := objects.(*FileStore); ok {
			return files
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

func (s *FileStore) verifySafeMutationParent(ctx context.Context, filename string) error {
	parents, ok := ctx.Value(preparedFileParentsKey{}).(*preparedFileParents)
	if !ok || parents.files != s {
		return s.verifySafeParent(filename)
	}
	parents.mu.Lock()
	defer parents.mu.Unlock()
	parent := filepath.Dir(filename)
	if parents.checked[parent] {
		return nil
	}
	if err := s.verifySafeParent(filename); err != nil {
		return err
	}
	parents.checked[parent] = true
	return nil
}

func (s *FileStore) verifySafeParent(filePath string) error {
	return s.walkSafeDir(filepath.Dir(filePath), false, nil)
}

func (s *FileStore) ensureSafeParent(filePath string, journal *replicationJournal) error {
	return s.ensureSafeDirectory(filepath.Dir(filePath), journal)
}

func (s *FileStore) ensureSafeDirectory(dir string, journal *replicationJournal) error {
	// Standalone writers require an immediate parent barrier. Replicated
	// writers share the journal's rollback and final publication barrier.
	s.directoryMu.RLock()
	if s.pendingDirectorySync.Load() == nil {
		err := s.walkSafeDir(dir, false, nil)
		if !errors.Is(err, ErrNotFound) {
			s.directoryMu.RUnlock()
			return err
		}
	}
	s.directoryMu.RUnlock()
	// Creation and failed directory barriers stay exclusive: another writer
	// must not publish beneath a mkdir whose parent has not been synced yet.
	s.directoryMu.Lock()
	defer s.directoryMu.Unlock()
	if pending := s.pendingDirectorySync.Load(); pending != nil {
		if err := syncDir(*pending); err != nil {
			return err
		}
		s.pendingDirectorySync.Store(nil)
	}
	return s.walkSafeDir(dir, true, journal)
}

func (s *FileStore) absRoot() (string, error) {
	s.rootAbsOnce.Do(func() {
		s.rootAbs, s.rootAbsErr = filepath.Abs(s.root)
	})
	return s.rootAbs, s.rootAbsErr
}

func (s *FileStore) walkSafeDir(dir string, create bool, journal *replicationJournal) error {
	rootAbs, err := s.absRoot()
	if err != nil {
		return err
	}
	dirAbs := dir
	if !filepath.IsAbs(dirAbs) {
		dirAbs, err = filepath.Abs(dir)
		if err != nil {
			return err
		}
	} else {
		dirAbs = filepath.Clean(dirAbs)
	}
	var rel string
	if dirAbs == rootAbs {
		rel = "."
	} else if strings.HasPrefix(dirAbs, rootAbs) && len(dirAbs) > len(rootAbs) && dirAbs[len(rootAbs)] == filepath.Separator {
		rel = dirAbs[len(rootAbs)+1:]
	} else {
		rel, err = filepath.Rel(rootAbs, dirAbs)
		if err != nil {
			return err
		}
		if rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
			return fmt.Errorf("object directory %q is outside root %q", dirAbs, rootAbs)
		}
	}
	parentInfo, err := s.ensureSafeDirComponent(rootAbs, create, journal)
	if err != nil {
		return err
	}
	if rel == "." {
		return nil
	}
	if err := s.detectDirectoryCase(rootAbs); err != nil {
		return err
	}
	checkCase := s.caseMode.Load() == 2
	current := rootAbs
	const sep = string(filepath.Separator)
	for rest := rel; rest != ""; {
		var part string
		part, rest, _ = strings.Cut(rest, sep)
		if part == "" || part == "." {
			continue
		}
		if checkCase {
			if err := s.checkDirectorySpellingWithInfo(current, parentInfo, part); err != nil {
				return err
			}
		}
		current += sep + part
		parentInfo, err = s.ensureSafeDirComponent(current, create, journal)
		if err != nil {
			return err
		}
	}
	return nil
}

// Cache the filesystem capability, not tenant names: aliases must also be
// rejected for legacy records and after directory replacement or creation.
func (s *FileStore) detectDirectoryCase(root string) error {
	if s.caseMode.Load() != 0 {
		return nil
	}
	s.caseMu.Lock()
	defer s.caseMu.Unlock()
	if s.caseMode.Load() != 0 {
		return nil
	}
	probe, err := os.CreateTemp(root, ".tmp-case-A-*")
	if err != nil {
		return err
	}
	info, statErr := probe.Stat()
	alias, aliasErr := os.Stat(filepath.Join(root, strings.ToLower(filepath.Base(probe.Name()))))
	err = errors.Join(statErr, probe.Close(), os.Remove(probe.Name()))
	if aliasErr != nil && !os.IsNotExist(aliasErr) {
		err = errors.Join(err, aliasErr)
	}
	if err != nil {
		return err
	}
	mode := int32(1)
	if aliasErr == nil && os.SameFile(info, alias) {
		mode = 2
	}
	s.caseMode.Store(mode)
	return nil
}

func (s *FileStore) ensureSafeDirComponent(path string, create bool, journal *replicationJournal) (os.FileInfo, error) {
	info, err := os.Lstat(path)
	if os.IsNotExist(err) {
		if !create {
			return nil, ErrNotFound
		}
		if err := os.Mkdir(path, 0o755); err == nil {
			s.recordDirectoryChange(context.Background(), path, inodeCreated)
		} else if !os.IsExist(err) {
			return nil, err
		}
		if journal != nil {
			journal.deferDirectorySync(filepath.Dir(path))
		} else {
			parent := filepath.Dir(path)
			s.pendingDirectorySync.Store(&parent)
			if err := syncDir(parent); err != nil {
				return nil, err
			}
			s.pendingDirectorySync.Store(nil)
		}
		info, err = os.Lstat(path)
	}
	if err != nil {
		return nil, err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return nil, fmt.Errorf("object directory %q is a symlink", path)
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("object path component %q is not a directory", path)
	}
	return info, nil
}

func readFileStoreObjectState(path string, includeETag bool, observed ...*os.FileInfo) (string, bool, error) {
	info, err := os.Lstat(path)
	if os.IsNotExist(err) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	if !info.Mode().IsRegular() {
		return "", false, fmt.Errorf("object path %q is not a regular file", path)
	}
	if len(observed) > 0 && observed[0] != nil {
		*observed[0] = info
	}
	if !includeETag {
		return "", true, nil
	}
	data, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	return sha256Hex(data), true, nil
}
