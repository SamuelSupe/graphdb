package storage

import (
	"container/list"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

const (
	gcEnumerationMaxBytes     = 128 << 20
	gcEnumerationDirectoryMax = 32 << 20
	gcEnumerationMaxSessions  = 256
	gcEnumerationTTL          = 5 * time.Minute
)

type gcEnumerationKey struct{}

// Only enumeration survives a RunGC yield. Roots, eligibility, object metadata,
// read views, IO permits and directory handles must never enter this cache.
// Resident name lists and anonymous scratch files have separate bounds. A cold
// ListPage may transiently read a larger directory before sorting its names.
type gcEnumerationCache struct {
	mu         sync.Mutex
	sessions   map[string]*gcEnumerationSession
	lru        list.List
	bytes      int
	spillFiles int
	spillBytes int64
	// Zero uses the production defaults. Tests can exercise eviction cheaply.
	maxBytes, directoryMax, maxSessions int
	ttl                                 time.Duration
}

type gcEnumerationPolicy struct {
	keepSnapshots                            int
	deadLetterAge, taskAge, receiptAge       time.Duration
	readerAge                                time.Duration
	readerLimit                              int
	cleanupIndexes, dryRun, skipEntityRecord bool
}

func enumerationPolicy(options GCOptions) gcEnumerationPolicy {
	// Budgets may change between turns; every option affecting eligibility or
	// traversal must match before accepting an exclusive continuation cursor.
	return gcEnumerationPolicy{options.KeepSnapshots, options.DeadLetterMaxAge,
		options.TaskMaxAge, options.IngestReceiptMaxAge, options.ReaderMaxAge,
		options.ReaderScanLimit, options.CleanupIndexOrphans, options.DryRun,
		options.SkipEntityRecordCleanup}
}

type gcEnumerationSession struct {
	prefix      string
	policy      gcEnumerationPolicy
	cursor      string
	before      time.Time
	touched     time.Time
	inUse       bool
	valid       bool
	directories map[string]*list.Element
}

type gcEnumerationLease struct {
	cache       *gcEnumerationCache
	session     *gcEnumerationSession
	resumed     bool
	hits, reads int
}

type gcEnumerationDirectory struct {
	session *gcEnumerationSession
	path    string
	entries []os.DirEntry
	spill   *gcIndexDirectoryFile
	bytes   int
}

// gcEnumerationName deliberately contains no FileInfo. ListPage uses Lstat on
// the current path, even on filesystems whose original DirEntry cached metadata.
type gcEnumerationName struct {
	name  string
	isDir bool
}

func (e gcEnumerationName) Name() string { return e.name }
func (e gcEnumerationName) IsDir() bool  { return e.isDir }
func (e gcEnumerationName) Type() fs.FileMode {
	if e.isDir {
		return fs.ModeDir
	}
	return 0
}
func (e gcEnumerationName) Info() (fs.FileInfo, error) { return nil, fs.ErrInvalid }

func (c *gcEnumerationCache) limits() (total, directory, sessions int, ttl time.Duration) {
	total, directory, sessions, ttl = c.maxBytes, c.directoryMax, c.maxSessions, c.ttl
	if total == 0 {
		total = gcEnumerationMaxBytes
	}
	if directory == 0 {
		directory = gcEnumerationDirectoryMax
	}
	if sessions == 0 {
		sessions = gcEnumerationMaxSessions
	}
	if ttl == 0 {
		ttl = gcEnumerationTTL
	}
	return
}

func (c *gcEnumerationCache) acquire(prefix string, options GCOptions, now time.Time) *gcEnumerationLease {
	c.mu.Lock()
	defer c.mu.Unlock()
	_, _, capacity, ttl := c.limits()
	for _, session := range c.sessions {
		if !session.inUse && now.Sub(session.touched) >= ttl {
			c.removeSession(session)
		}
	}
	policy := enumerationPolicy(options)
	if previous := c.sessions[prefix]; previous != nil {
		if previous.inUse {
			// Manual and automatic GC can overlap. They must not share traversal
			// state or take ownership of one another's checkpoint.
			return nil
		}
		if options.CheckpointCursor != "" && previous.cursor == options.CheckpointCursor && previous.policy == policy {
			previous.inUse = true
			return &gcEnumerationLease{cache: c, session: previous, resumed: true}
		}
		c.removeSession(previous)
	}
	if len(c.sessions) >= capacity {
		var oldest *gcEnumerationSession
		for _, session := range c.sessions {
			if !session.inUse && (oldest == nil || session.touched.Before(oldest.touched)) {
				oldest = session
			}
		}
		if oldest == nil {
			return nil
		}
		c.removeSession(oldest)
	}
	if c.sessions == nil {
		c.sessions = make(map[string]*gcEnumerationSession)
	}
	session := &gcEnumerationSession{prefix: prefix, policy: policy, before: now,
		touched: now, inUse: true, valid: true, directories: make(map[string]*list.Element)}
	c.sessions[prefix] = session
	return &gcEnumerationLease{cache: c, session: session}
}

func (l *gcEnumerationLease) finish(cursor string, keep bool, now time.Time) {
	c := l.cache
	c.mu.Lock()
	defer c.mu.Unlock()
	session := l.session
	if !keep || !session.valid {
		c.removeSession(session)
		return
	}
	session.cursor, session.touched, session.inUse = cursor, now, false
}

func (l *gcEnumerationLease) get(dir string) ([]os.DirEntry, bool) {
	c := l.cache
	c.mu.Lock()
	defer c.mu.Unlock()
	if l.session.valid {
		if item := l.session.directories[dir]; item != nil && item.Value.(*gcEnumerationDirectory).spill == nil {
			c.lru.MoveToFront(item)
			l.hits++
			return item.Value.(*gcEnumerationDirectory).entries, true
		}
	}
	l.reads++
	return nil, false
}

func (l *gcEnumerationLease) put(dir string, entries []os.DirEntry) {
	bytes, _ := gcDirectoryNameSize(dir, entries)
	l.putNames(dir, entries, bytes)
}

func gcDirectoryNameSize(dir string, entries []os.DirEntry) (resident, width int) {
	resident, width = 256+len(dir), 1
	for _, entry := range entries {
		size := len(entry.Name())
		resident += 96 + size // interface, name copy, LRU and map overhead
		width = max(width, 1+size)
	}
	return resident, width
}

func (l *gcEnumerationLease) putNames(dir string, entries []os.DirEntry, bytes int) {
	c := l.cache
	c.mu.Lock()
	defer c.mu.Unlock()
	total, directory, _, _ := c.limits()
	if !l.session.valid || bytes > directory || bytes > total {
		return
	}
	if previous := l.session.directories[dir]; previous != nil {
		c.removeDirectory(previous)
	}
	for c.bytes+bytes > total {
		// A checked-out ListPage may still be traversing an ancestor's slice.
		// Keep its allocation charged until the caller forgets the directory
		// or returns the session; active scans use the cold path when full.
		var victim *list.Element
		for item := c.lru.Back(); item != nil; item = item.Prev() {
			if !item.Value.(*gcEnumerationDirectory).session.inUse {
				victim = item
				break
			}
		}
		if victim == nil {
			return
		}
		c.removeDirectory(victim)
	}
	names := make([]os.DirEntry, len(entries))
	for i, entry := range entries {
		names[i] = gcEnumerationName{name: strings.Clone(entry.Name()), isDir: entry.IsDir()}
	}
	item := c.lru.PushFront(&gcEnumerationDirectory{session: l.session, path: dir, entries: names, bytes: bytes})
	l.session.directories[dir] = item
	c.bytes += bytes
}

func (l *gcEnumerationLease) forget(dir string) {
	c := l.cache
	c.mu.Lock()
	defer c.mu.Unlock()
	if item := l.session.directories[dir]; item != nil {
		c.removeDirectory(item)
	}
}

// Drop completed/unrelated branches rather than retaining a tenant's tree.
func (l *gcEnumerationLease) restrict(walkRoot string) {
	c := l.cache
	c.mu.Lock()
	defer c.mu.Unlock()
	for dir, item := range l.session.directories {
		physical := strings.TrimSuffix(dir, gcIndexOrderCacheSuffix)
		if physical != walkRoot && !strings.HasPrefix(physical, walkRoot+string(os.PathSeparator)) && !strings.HasPrefix(walkRoot, physical+string(os.PathSeparator)) {
			c.removeDirectory(item)
		}
	}
}

// Retire a completed subtree only after the GC caller has acknowledged that
// boundary. Reaching listing EOF is too early when its candidates are only
// partly consumed before a deletion/time-budget yield.
func (l *gcEnumerationLease) retireIndexDirectories(root, prefix, after string) {
	if after == "" {
		return
	}
	afterPosition := parseGCIndexPosition(after)
	c := l.cache
	c.mu.Lock()
	defer c.mu.Unlock()
	for dir, item := range l.session.directories {
		physical := strings.TrimSuffix(dir, gcIndexOrderCacheSuffix)
		rel, err := filepath.Rel(root, physical)
		if err != nil {
			continue
		}
		key := filepath.ToSlash(rel)
		if !strings.HasPrefix(key+"/", prefix) {
			continue
		}
		if end, valid := newGCIndexPosition(prefix, key, true); !valid || end.compare(afterPosition) <= 0 {
			c.removeDirectory(item)
		}
	}
}

func (c *gcEnumerationCache) removeDirectory(item *list.Element) {
	entry := item.Value.(*gcEnumerationDirectory)
	delete(entry.session.directories, entry.path)
	c.bytes -= entry.bytes
	if entry.spill != nil {
		c.releaseIndexFile(entry.spill)
	}
	c.lru.Remove(item)
}

func (c *gcEnumerationCache) removeSession(session *gcEnumerationSession) {
	session.valid = false
	for _, item := range session.directories {
		c.removeDirectory(item)
	}
	if c.sessions[session.prefix] == session {
		delete(c.sessions, session.prefix)
	}
}

// Restore, purge and directory replacement invalidate both idle and active
// leases. Ordinary publications intentionally do not: candidates are rechecked
// against fresh roots and read views, and new names belong to the next sweep.
func (c *gcEnumerationCache) invalidate(prefix string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, session := range c.sessions {
		if strings.HasPrefix(prefix, session.prefix) || strings.HasPrefix(session.prefix, prefix) {
			c.removeSession(session)
		}
	}
}
