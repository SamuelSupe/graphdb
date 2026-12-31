package storage

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

const (
	gcIndexListSteps    = 256
	gcIndexListDuration = 20 * time.Millisecond
	// Numeric ordering must never enter the ordinary lexicographic cache used
	// by reachability marking. Both snapshots share the same memory budget.
	gcIndexOrderCacheSuffix = "\x00gc-index-numeric"
)

type gcIndexListingKey struct{}

// Private to candidate prefetch; it must not propagate into root marking.
// Limits are cooperative at directory/entry boundaries, not syscall deadlines.
// A single cold directory still has to be read and sorted before it can yield
// its first entry. The existing cache bounds retained names, not that cold read.
type gcIndexListing struct {
	prefix, scope                                                 string
	beforeVersion                                                 int64
	dryRun                                                        bool
	invoked                                                       bool
	maxSteps                                                      int
	duration                                                      time.Duration
	steps, directories, removed, skippedVersions, busyDirectories int
}

func (s *FileStore) listGCIndexPage(ctx context.Context, scan *gcIndexListing, after string, limit int) (items []ObjectInfo, next string, err error) {
	scan.invoked = true
	release, err := s.beginLifecycleOperation(ctx)
	if err != nil {
		return nil, "", err
	}
	defer release()
	finish, err := s.beginDirectoryScan(ctx, scan.prefix)
	if err != nil {
		return nil, "", err
	}
	defer finish()
	root, err := s.path("")
	if err != nil {
		return nil, "", err
	}
	walkRoot, err := s.listWalkRoot(root, scan.prefix)
	if err != nil {
		return nil, "", err
	}
	before, _ := ctx.Value(fileListBeforeKey{}).(time.Time)
	lease, _ := ctx.Value(gcEnumerationKey{}).(*gcEnumerationLease)
	if lease != nil {
		lease.restrict(walkRoot)
		lease.retireIndexDirectories(root, scan.prefix, after)
	}
	budget := scan.maxSteps
	if budget <= 0 {
		budget = gcIndexListSteps
	}
	duration := scan.duration
	if duration <= 0 {
		duration = gcIndexListDuration
	}
	started := time.Now()
	afterPosition := parseGCIndexPosition(after)
	position := afterPosition
	advance := func(key string, done bool) {
		if next, valid := newGCIndexPosition(scan.prefix, key, done); valid && next.compare(position) > 0 {
			position = next
		}
	}
	yield := func() bool {
		// Even a page with no files must make durable logical progress. A
		// directory-entry or completed-subtree cursor survives cache eviction.
		return position.compare(afterPosition) > 0 &&
			(len(items) >= limit || scan.steps >= budget || time.Since(started) >= duration)
	}
	var walk func(string, string) error
	walk = func(dir, key string) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if strings.Count(key, "/") >= emptyDirectoryMaxDepth {
			advance(key, true)
			return nil
		}
		if end, valid := newGCIndexPosition(scan.prefix, key, true); !valid || end.compare(afterPosition) <= 0 {
			return nil
		}
		// A cache entry is only names, never an authorization to traverse a
		// replaced inode or to remove a directory. Validate the live path first.
		unlock, err := s.lockDirectoryIO(ctx)
		if err != nil {
			return err
		}
		info, safe, err := s.emptyDirectoryInfo(key)
		unlock()
		if err != nil {
			return err
		}
		if !safe {
			advance(key, true)
			return nil
		}
		dev, ino, ok := fileDeviceInode(info)
		if !ok {
			advance(key, true)
			return nil
		}
		frame := emptyDirectoryFrame{Key: key, Device: dev, Inode: ino}
		scan.steps++
		scan.directories++
		cacheKey := dir
		if dir == walkRoot {
			cacheKey += gcIndexOrderCacheSuffix
		}
		var entries []os.DirEntry
		var cached *gcEnumerationDirectory
		if lease != nil {
			var release func()
			cached, release = lease.borrowIndexDirectory(cacheKey)
			if release != nil {
				defer release()
			}
		}
		if cached != nil {
			entries = cached.entries
		} else {
			entries, err = s.readListDirectory(ctx, dir)
			if os.IsNotExist(err) {
				advance(key, true)
				return nil
			}
			if err != nil {
				return err
			}
			sortGCIndexEntries(entries, dir == walkRoot)
			if lease != nil {
				if err := lease.keepIndexDirectory(ctx, cacheKey, entries); err != nil {
					return err
				}
			}
		}
		advance(key+"/", false)
		if yield() {
			return filepath.SkipAll
		}
		// Seek directly to the continuation branch. Completed siblings need
		// neither Lstat nor recursive descent, even without cached names.
		afterCursor := func(entry os.DirEntry) bool {
			entryKey := key + "/" + entry.Name()
			var position gcIndexPosition
			if entry.IsDir() {
				// Invalid paths have the same empty position as a rejected
				// envelope; they cannot move the seek past a valid candidate.
				position, _ = newGCIndexPosition(scan.prefix, entryKey, true)
			} else {
				position = parseGCIndexPosition(entryKey)
			}
			return position.compare(afterPosition) > 0
		}
		visit := func(entry os.DirEntry) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			childKey := key + "/" + entry.Name()
			child := filepath.Join(dir, entry.Name())
			scan.steps++
			// Business directories may start with .tmp- too. Like ListPage,
			// apply the unfinished-write filter only to non-directory entries.
			// Runtime paths and hidden-directory removal stay protected.
			if fileStoreInternalPath(childKey) || (!entry.IsDir() && isFileStoreTemp(child)) {
				advance(childKey, entry.IsDir())
			} else if entry.IsDir() {
				// A catalog is the published boundary, never the maximum directory
				// name. Current and in-progress future versions need no descent.
				version, _, _, versioned := gcIndexVersionPosition("", entry.Name())
				if dir == walkRoot && versioned && version >= scan.beforeVersion {
					scan.skippedVersions++
					advance(childKey, true)
				} else {
					advance(childKey+"/", false)
					if yield() {
						return filepath.SkipAll
					}
					if err := walk(child, childKey); err != nil {
						return err
					}
				}
			} else {
				unlock, err := s.lockDirectoryIO(ctx)
				if err != nil {
					return err
				}
				live, statErr := os.Lstat(child)
				unlock()
				if statErr != nil && !os.IsNotExist(statErr) {
					return statErr
				}
				if statErr == nil && live.Mode().IsRegular() && (before.IsZero() || live.ModTime().Before(before)) {
					items = append(items, ObjectInfo{Key: childKey, Size: live.Size()})
				}
				advance(childKey, false)
			}
			if yield() {
				return filepath.SkipAll
			}
			return nil
		}
		if cached != nil && cached.spill != nil {
			if err := cached.spill.visit(ctx, afterCursor, visit); err != nil {
				return err
			}
		} else {
			start := sort.Search(len(entries), func(i int) bool { return afterCursor(entries[i]) })
			for _, entry := range entries[start:] {
				if err := visit(entry); err != nil {
					return err
				}
			}
		}
		// No file deletion happens here. Even a directory whose candidates
		// were all filtered may still contain live/temporary files: only rmdir,
		// under mutation and publication guards, can establish emptiness.
		if !scan.dryRun && s.runtime != nil && s.emptyDirectoryRemovable(scan.scope, key) {
			removed, reason, err := s.removeHistoricalEmptyDirectory(ctx, &frame)
			if err != nil {
				return err
			}
			if removed {
				scan.removed++
			}
			if reason != "" {
				scan.busyDirectories++
			}
		}
		advance(key, true)
		// Retain snapshots until the caller consumes the whole page. EOF alone
		// does not mean its file candidates have survived the deletion budget.
		return nil
	}
	err = walk(walkRoot, strings.TrimSuffix(scan.prefix, "/"))
	if errors.Is(err, filepath.SkipAll) {
		return items, marshalGCIndexCursor(scan.prefix, position.original, position.directoryDone), nil
	}
	if err != nil {
		return nil, "", fmt.Errorf("list GC indexes %q: %w", scan.prefix, err)
	}
	return items, "", nil
}

// Match listObjectPage's routing without bypassing wrapper admission or metrics.
// An opaque store with only List has lexical fallback pagination and cannot
// consume ordered cursors. A custom page lister must forward the private marker;
// prefetch verifies that FileStore actually handled it before using the page.
func supportsGCIndexListing(objects ObjectStore) bool {
	switch store := objects.(type) {
	case *FileStore:
		return true
	case *WriterObjectCache:
		return supportsGCIndexListing(store.Inner)
	case *MeteredObjectStore:
		return supportsGCIndexListing(store.Inner)
	case *ReadProtectedObjectStore:
		return supportsGCIndexListing(store.Inner)
	case *DelayedReadObjectStore:
		return supportsGCIndexListing(store.Inner)
	default:
		_, ok := objects.(objectPageLister)
		return ok
	}
}

// Only the versions root needs numeric keys. The temporary sort records are
// discarded before caching names and share no metadata/deletion state.
func sortGCIndexEntries(entries []os.DirEntry, versions bool) {
	if !versions {
		sort.Slice(entries, func(i, j int) bool {
			return compareGCIndexNames(entries[i].Name(), entries[i].IsDir(), entries[j].Name(), entries[j].IsDir()) < 0
		})
		return
	}
	type versionEntry struct {
		entry     os.DirEntry
		version   int64
		versioned bool
	}
	ordered := make([]versionEntry, len(entries))
	for i, entry := range entries {
		version, _, _, valid := gcIndexVersionPosition("", entry.Name())
		ordered[i] = versionEntry{entry: entry, version: version, versioned: valid}
	}
	sort.Slice(ordered, func(i, j int) bool {
		a, b := ordered[i], ordered[j]
		if a.versioned != b.versioned {
			return a.versioned
		}
		if a.versioned {
			if a.version != b.version {
				return a.version < b.version
			}
			if a.entry.Name() != b.entry.Name() {
				return a.entry.Name() < b.entry.Name()
			}
		}
		return compareGCIndexNames(a.entry.Name(), a.entry.IsDir(), b.entry.Name(), b.entry.IsDir()) < 0
	})
	for i, entry := range ordered {
		entries[i] = entry.entry
	}
}
