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
	"sync"
	"time"
)

type fileListBeforeKey struct{}
type fileListDirectoriesKey struct{}

type fileListDirectories struct {
	mu      sync.Mutex
	store   *FileStore
	entries map[string][]os.DirEntry
}

func newFileListDirectories() *fileListDirectories {
	return &fileListDirectories{
		entries: make(map[string][]os.DirEntry),
	}
}

func (d *fileListDirectories) reset() {
	if d == nil {
		return
	}
	d.mu.Lock()
	clear(d.entries)
	d.mu.Unlock()
}

func (d *fileListDirectories) bind(store *FileStore) bool {
	if d == nil || store == nil {
		return false
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.store == nil {
		d.store = store
		return true
	}
	return d.store == store
}

func (d *fileListDirectories) pruneOutside(walkRoot string) {
	if d == nil {
		return
	}
	d.mu.Lock()
	for dir := range d.entries {
		if dir != walkRoot && !strings.HasPrefix(dir, walkRoot+string(filepath.Separator)) && !strings.HasPrefix(walkRoot, dir+string(filepath.Separator)) {
			delete(d.entries, dir)
		}
	}
	d.mu.Unlock()
}

func (d *fileListDirectories) get(dir string) ([]os.DirEntry, bool) {
	if d == nil {
		return nil, false
	}
	d.mu.Lock()
	entries, ok := d.entries[dir]
	d.mu.Unlock()
	return entries, ok
}

func (d *fileListDirectories) set(dir string, entries []os.DirEntry) {
	if d == nil {
		return
	}
	d.mu.Lock()
	if d.entries == nil {
		d.entries = make(map[string][]os.DirEntry)
	}
	d.entries[dir] = entries
	d.mu.Unlock()
}

func (d *fileListDirectories) delete(dir string) {
	if d == nil {
		return
	}
	d.mu.Lock()
	delete(d.entries, dir)
	d.mu.Unlock()
}

// WithFileListPageCache reuses the directory entries on the active list path
// across one sequential scan. Start a new context for each complete pass.
func WithFileListPageCache(ctx context.Context) context.Context {
	return context.WithValue(ctx, fileListDirectoriesKey{}, newFileListDirectories())
}

// ResetFileListPageCache discards cached directory entries when a sequential
// scan has to restart within the same context.
func ResetFileListPageCache(ctx context.Context) {
	directories, _ := ctx.Value(fileListDirectoriesKey{}).(*fileListDirectories)
	directories.reset()
}

// ListPage retains only one page and the entries of directories on its path.
// Completed subtrees are skipped using the exclusive object-key cursor.
func (s *FileStore) ListPage(ctx context.Context, prefix, after string, limit int) ([]ObjectInfo, string, error) {
	// Only the candidate prefetch path opts in. Root marking and ordinary
	// listings must retain their read-only, lexicographic paging contract.
	if scan, ok := ctx.Value(gcIndexListingKey{}).(*gcIndexListing); ok && scan.prefix == prefix && limit > 0 &&
		!s.replicatedWrites.Load() && !IsReplicatedContext(ctx) {
		return s.listGCIndexPage(ctx, scan, after, limit)
	}
	loose, next, err := s.listLoosePage(ctx, prefix, after, limit)
	if err != nil {
		return nil, "", err
	}
	return s.mergePackedIngestPage(ctx, prefix, after, limit, loose, next)
}

func (s *FileStore) listLoosePage(ctx context.Context, prefix, after string, limit int) ([]ObjectInfo, string, error) {
	return s.listLoosePageMatching(ctx, prefix, after, limit, nil)
}

func (s *FileStore) listLoosePageMatching(ctx context.Context, prefix, after string, limit int, descend func(string) bool) (result []ObjectInfo, next string, err error) {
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
	directories, _ := ctx.Value(fileListDirectoriesKey{}).(*fileListDirectories)
	enumeration, _ := ctx.Value(gcEnumerationKey{}).(*gcEnumerationLease)
	if limit <= 0 {
		directories = nil
		enumeration = nil
	}
	if !directories.bind(s) {
		directories = nil
	}
	if enumeration != nil {
		// The shared LRU bounds retained names across all local GC sessions.
		// Do not also retain an unbounded per-call directory map.
		directories = nil
		enumeration.restrict(walkRoot)
	}
	directories.pruneOutside(walkRoot)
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
		entries, cached := directories.get(dir)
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
			sort.Slice(entries, func(i, j int) bool { return compareDirEntry(entries[i], entries[j]) < 0 })
			if directories != nil {
				directories.set(dir, entries)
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
					(subtree < after && !strings.HasPrefix(after, subtree)) || (descend != nil && !descend(subtree)) {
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
		directories.delete(dir)
		if enumeration != nil {
			enumeration.forget(dir)
		}
		return nil
	}
	if err := walk(walkRoot); err != nil && !errors.Is(err, filepath.SkipAll) {
		return nil, "", fmt.Errorf("list %q: %w", prefix, err)
	}
	if err := ctx.Err(); err != nil {
		return nil, "", err
	}
	if limit > 0 && len(items) > limit {
		return items[:limit], items[limit-1].Key, nil
	}
	return items, "", nil
}

func compareDirEntry(a, b os.DirEntry) int {
	na, nb := a.Name(), b.Name()
	da, db := a.IsDir(), b.IsDir()
	la, lb := len(na), len(nb)
	minLen := min(la, lb)
	if na[:minLen] != nb[:minLen] {
		return strings.Compare(na[:minLen], nb[:minLen])
	}
	if la == lb {
		if da == db {
			return 0
		}
		if da {
			return 1
		}
		return -1
	}
	if la < lb {
		if da {
			if '/' < nb[la] {
				return -1
			}
			if '/' > nb[la] {
				return 1
			}
			return -1
		}
		return -1
	}
	if db {
		if na[lb] < '/' {
			return -1
		}
		if na[lb] > '/' {
			return 1
		}
		return 1
	}
	return 1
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
