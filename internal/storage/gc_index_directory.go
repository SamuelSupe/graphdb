package storage

import (
	"bufio"
	"bytes"
	"context"
	"os"
	"sort"
	"strings"
	"sync/atomic"
)

var configuredTempDir atomic.Value

// ConfigureTempDir sets the directory used for storage scratch spill files
// (empty uses the OS temporary directory).
func ConfigureTempDir(dir string) {
	configuredTempDir.Store(strings.TrimSpace(dir))
}

// StorageTempDir returns the configured scratch directory, or "" for OS default.
func StorageTempDir() string {
	if v, ok := configuredTempDir.Load().(string); ok {
		return v
	}
	return ""
}

// Oversized sorted name lists go in anonymous temporary files. Fixed-width
// records allow a logical cursor to seek without reading the directory again.
// No directory descriptor, FileInfo or deletion authority survives a yield.
const (
	gcIndexSpillMaxBytes  = 1 << 30
	gcIndexSpillMaxFiles  = 64
	gcIndexSpillReadBatch = 256
)

type gcIndexDirectoryFile struct {
	file         *os.File
	width, count int
	refs         int // under gcEnumerationCache.mu, including borrowed readers
}

func (f *gcIndexDirectoryFile) size() int64 { return int64(f.width) * int64(f.count) }

func (c *gcEnumerationCache) releaseIndexFile(f *gcIndexDirectoryFile) {
	f.refs--
	if f.refs == 0 {
		if f.file != nil {
			f.file.Close()
		}
		c.spillFiles--
		c.spillBytes -= f.size()
	}
}

func (l *gcEnumerationLease) borrowIndexDirectory(dir string) (*gcEnumerationDirectory, func()) {
	c := l.cache
	c.mu.Lock()
	defer c.mu.Unlock()
	if item := l.session.directories[dir]; item != nil && l.session.valid {
		directory := item.Value.(*gcEnumerationDirectory)
		l.hits++
		c.lru.MoveToFront(item)
		if f := directory.spill; f != nil {
			f.refs++
			return directory, func() {
				c.mu.Lock()
				defer c.mu.Unlock()
				c.releaseIndexFile(f)
			}
		}
		return directory, nil
	}
	l.reads++
	return nil, nil
}

func (l *gcEnumerationLease) keepIndexDirectory(ctx context.Context, dir string, entries []os.DirEntry) error {
	bytes, width := gcDirectoryNameSize(dir, entries)
	c := l.cache
	c.mu.Lock()
	total, perDirectory, _, _ := c.limits()
	if bytes <= perDirectory && bytes <= total {
		c.mu.Unlock()
		l.putNames(dir, entries, bytes)
		return nil
	}
	f := &gcIndexDirectoryFile{width: width, count: len(entries), refs: 1}
	if !l.session.valid || c.spillFiles >= gcIndexSpillMaxFiles || f.size() > gcIndexSpillMaxBytes-c.spillBytes {
		c.mu.Unlock()
		return nil
	}
	c.spillFiles++
	c.spillBytes += f.size()
	c.mu.Unlock()

	// Creating/writing scratch files must not hold the cache mutex or an IO permit.
	err := f.write(ctx, entries)
	c.mu.Lock()
	defer c.mu.Unlock()
	if err != nil || !l.session.valid {
		c.releaseIndexFile(f)
		// Scratch storage is optional. The durable key cursor and cold scan
		// still work on a read-only/full TMPDIR or after invalidation.
		return ctx.Err()
	}
	if previous := l.session.directories[dir]; previous != nil {
		c.removeDirectory(previous)
	}
	item := c.lru.PushFront(&gcEnumerationDirectory{session: l.session, path: dir, spill: f})
	l.session.directories[dir] = item
	return nil
}

func (f *gcIndexDirectoryFile) write(ctx context.Context, entries []os.DirEntry) error {
	tempDir := StorageTempDir()
	if tempDir != "" {
		if err := os.MkdirAll(tempDir, 0o700); err != nil {
			return err
		}
	}
	file, err := os.CreateTemp(tempDir, "graphdb-gc-index-*")
	if err != nil {
		return err
	}
	f.file = file
	// Unlink immediately so an interrupted process cannot leak scratch files.
	if err := os.Remove(file.Name()); err != nil {
		return err
	}
	w := bufio.NewWriterSize(file, 64<<10)
	record := make([]byte, f.width)
	for i, e := range entries {
		if i%gcIndexSpillReadBatch == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		clear(record)
		if e.IsDir() {
			record[0] = 1
		}
		copy(record[1:], e.Name())
		if _, err := w.Write(record); err != nil {
			return err
		}
	}
	return w.Flush()
}

func gcIndexFileName(record []byte) gcEnumerationName {
	name := record[1:]
	if n := bytes.IndexByte(name, 0); n >= 0 {
		name = name[:n]
	}
	return gcEnumerationName{name: string(name), isDir: record[0] != 0}
}

func (f *gcIndexDirectoryFile) visit(ctx context.Context, after func(os.DirEntry) bool, visit func(os.DirEntry) error) error {
	buffer := make([]byte, f.width*min(f.count, gcIndexSpillReadBatch))
	var readErr error
	start := sort.Search(f.count, func(i int) bool {
		if readErr != nil {
			return true
		}
		_, readErr = f.file.ReadAt(buffer[:f.width], int64(i)*int64(f.width))
		return readErr != nil || after(gcIndexFileName(buffer[:f.width]))
	})
	if readErr != nil {
		return readErr
	}
	for start < f.count {
		if err := ctx.Err(); err != nil {
			return err
		}
		n := min(gcIndexSpillReadBatch, f.count-start)
		page := buffer[:n*f.width]
		if _, err := f.file.ReadAt(page, int64(start)*int64(f.width)); err != nil {
			return err
		}
		for i := 0; i < len(page); i += f.width {
			if err := visit(gcIndexFileName(page[i : i+f.width])); err != nil {
				return err
			}
		}
		start += n
	}
	return nil
}
