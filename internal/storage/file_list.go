package storage

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

type fileListBeforeKey struct{}
type fileListDirectoriesKey struct{}
type fileListDirectories map[string][]os.DirEntry

// ListPage retains only one page and the entries of directories on its path.
// Completed subtrees are skipped using the exclusive object-key cursor.
func (s *FileStore) ListPage(ctx context.Context, prefix, after string, limit int) (result []ObjectInfo, next string, err error) {
	// Only the candidate prefetch path opts in. Root marking and ordinary
	// listings must retain their read-only, lexicographic paging contract.
	if scan, ok := ctx.Value(gcIndexListingKey{}).(*gcIndexListing); ok && scan.prefix == prefix && limit > 0 &&
		!s.replicatedWrites.Load() && !IsReplicatedContext(ctx) {
		return s.listGCIndexPage(ctx, scan, after, limit)
	}
	defer func() { recordReplicationFailure(ctx, err) }()
	release, err := s.beginLifecycleOperation(ctx)
	if err != nil {
		return nil, "", err
	}
	defer release()
	finishScan, err := s.beginDirectoryScan(ctx, prefix)
	if err != nil {
		return nil, "", err
	}
	defer finishScan()
	root, err := s.path("")
	if err != nil {
		return nil, "", err
	}
	walkRoot, err := s.listWalkRoot(root, prefix)
	if err != nil {
		return nil, "", err
	}
	unlock, err := s.lockDirectoryIO(ctx)
	if err != nil {
		return nil, "", err
	}
	err = s.walkSafeDir(walkRoot, false, nil)
	unlock()
	if err != nil {
		if errors.Is(err, ErrNotFound) || os.IsNotExist(err) {
			return []ObjectInfo{}, "", nil
		}
		return nil, "", err
	}
	before, _ := ctx.Value(fileListBeforeKey{}).(time.Time)
	// A GC sweep reuses sorted entries along the current path. This avoids
	// rescanning a large flat directory for every page without caching a tree.
	directories, _ := ctx.Value(fileListDirectoriesKey{}).(fileListDirectories)
	enumeration, _ := ctx.Value(gcEnumerationKey{}).(*gcEnumerationLease)
	if limit <= 0 {
		directories = nil
		enumeration = nil
	}
	if enumeration != nil {
		// The shared LRU bounds retained names across all local GC sessions.
		// Do not also retain an unbounded per-call directory map.
		directories = nil
		enumeration.restrict(walkRoot)
	}
	for dir := range directories {
		if dir != walkRoot && !strings.HasPrefix(dir, walkRoot+string(filepath.Separator)) && !strings.HasPrefix(walkRoot, dir+string(filepath.Separator)) {
			delete(directories, dir)
		}
	}
	items := make([]ObjectInfo, 0)
	var walk func(string) error
	walk = func(dir string) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		// A directory's slash participates in object-key ordering: a.parquet
		// must precede a/part.parquet, even though ReadDir sorts "a" first.
		name := func(e os.DirEntry) string {
			if e.IsDir() {
				return e.Name() + "/"
			}
			return e.Name()
		}
		entries, cached := directories[dir]
		if enumeration != nil {
			entries, cached = enumeration.get(dir)
		}
		if !cached {
			entries, err = s.readListDirectory(ctx, dir)
			if os.IsNotExist(err) {
				return nil
			}
			if err != nil {
				return err
			}
			sort.Slice(entries, func(i, j int) bool { return name(entries[i]) < name(entries[j]) })
			if directories != nil {
				directories[dir] = entries
			}
			if enumeration != nil {
				enumeration.put(dir, entries)
			}
		}
		relDir, err := filepath.Rel(root, dir)
		if err != nil {
			return err
		}
		dirPrefix := ""
		if relDir != "." {
			dirPrefix = filepath.ToSlash(relDir) + "/"
		}
		start := 0
		if strings.HasPrefix(after, dirPrefix) {
			seek := strings.TrimPrefix(after, dirPrefix)
			if slash := strings.IndexByte(seek, '/'); slash >= 0 {
				seek = seek[:slash+1]
			}
			start = sort.Search(len(entries), func(i int) bool { return name(entries[i]) >= seek })
		}
		for _, entry := range entries[start:] {
			if err := ctx.Err(); err != nil {
				return err
			}
			path := filepath.Join(dir, entry.Name())
			rel, err := filepath.Rel(root, path)
			if err != nil {
				return err
			}
			key := filepath.ToSlash(rel)
			if fileStoreInternalPath(key) || (!entry.IsDir() && isFileStoreTemp(path)) {
				continue
			}
			if entry.IsDir() {
				subtree := key + "/"
				if (!strings.HasPrefix(subtree, prefix) && !strings.HasPrefix(prefix, subtree)) ||
					(subtree < after && !strings.HasPrefix(after, subtree)) {
					continue
				}
				if enumeration != nil {
					unlock, err := s.lockDirectoryIO(ctx)
					if err != nil {
						return err
					}
					info, err := os.Lstat(path)
					unlock()
					if os.IsNotExist(err) {
						continue
					}
					if err != nil {
						return err
					}
					// A cached directory name must not cause a later replacement
					// file or symlink to be traversed as the old subtree.
					if !info.IsDir() {
						continue
					}
				}
				if err := walk(path); err != nil {
					return err
				}
				continue
			}
			if key <= after || !strings.HasPrefix(key, prefix) {
				continue
			}
			unlock, err := s.lockDirectoryIO(ctx)
			if err != nil {
				return err
			}
			var info os.FileInfo
			if enumeration != nil {
				// A name can outlive its original inode between GC turns. Never
				// reuse DirEntry.Info's potentially cached size/type/modification
				// time, including when this path was replaced by a new write.
				info, err = os.Lstat(path)
			} else {
				info, err = entry.Info()
			}
			unlock()
			if os.IsNotExist(err) {
				continue
			}
			if err != nil {
				return err
			}
			if !info.Mode().IsRegular() || (!before.IsZero() && !info.ModTime().Before(before)) {
				continue
			}
			items = append(items, ObjectInfo{Key: key, Size: info.Size()})
			if limit > 0 && len(items) > limit {
				return filepath.SkipAll
			}
		}
		delete(directories, dir)
		if enumeration != nil {
			enumeration.forget(dir)
		}
		return nil
	}
	if err := walk(walkRoot); err != nil && !errors.Is(err, filepath.SkipAll) {
		return nil, "", fmt.Errorf("list %q: %w", prefix, err)
	}
	if limit > 0 && len(items) > limit {
		return items[:limit], items[limit-1].Key, nil
	}
	return items, "", nil
}

// Read in bounded batches, releasing the IO permit between filesystem calls.
// The scan's subtree pin prevents restore from replacing these directories;
// concurrent GC may remove empty directories, which the caller tolerates.
func (s *FileStore) readListDirectory(ctx context.Context, dir string) ([]os.DirEntry, error) {
	unlock, err := s.lockDirectoryIO(ctx)
	if err != nil {
		return nil, err
	}
	file, err := os.Open(dir)
	unlock()
	if err != nil {
		return nil, err
	}
	defer file.Close()
	var entries []os.DirEntry
	for {
		unlock, err := s.lockDirectoryIO(ctx)
		if err != nil {
			return nil, err
		}
		batch, readErr := file.ReadDir(256)
		unlock()
		entries = append(entries, batch...)
		if errors.Is(readErr, io.EOF) {
			return entries, nil
		}
		if readErr != nil {
			return nil, readErr
		}
	}
}
