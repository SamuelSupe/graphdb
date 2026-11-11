package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"golang.org/x/sys/unix"
)

const (
	emptyDirectoryCheckpoint = ".graphdb-empty-directory-gc.json"
	emptyDirectoryMaxDepth   = 64
	emptyDirectoryStateBytes = 1 << 20
	emptyDirectorySaveEvery  = 5 * time.Second
	emptyDirectoryPassDelay  = 5 * time.Minute
)

// This is local, advisory traversal state, never a deletion authorization or
// replicated object. A directory is rechecked under the IO gate before rmdir.
type emptyDirectoryFrame struct {
	Key     string   `json:"key"`
	Device  uint64   `json:"device"`
	Inode   uint64   `json:"inode"`
	Offset  int64    `json:"offset"`
	Pending []string `json:"pending,omitempty"`
	EOF     bool     `json:"eof,omitempty"`
	file    *os.File
	replay  int64 // portable fallback only; replay also consumes the batch budget
}

type emptyDirectoryState struct {
	Version  int                    `json:"version"`
	Platform string                 `json:"platform"`
	Scope    string                 `json:"scope"`
	Passes   uint64                 `json:"passes"`
	NextPass time.Time              `json:"next_pass,omitempty"`
	Stack    []*emptyDirectoryFrame `json:"stack,omitempty"`
}

type emptyDirectorySweep struct {
	mu      sync.Mutex
	loaded  bool
	dirty   bool
	savedAt time.Time
	state   emptyDirectoryState
}

type emptyDirectoryBudget struct {
	steps, deletes int
	duration       time.Duration
}

// EmptyDirectoryGCReport is a batch observation, not a count of on-disk garbage.
type EmptyDirectoryGCReport struct {
	Result              string         `json:"result"`
	ScannedEntries      int            `json:"scanned_entries"`
	VisitedDirectories  int            `json:"visited_directories"`
	DeletedDirectories  int            `json:"deleted_directories"`
	Protected           int            `json:"protected"`
	Steps               int            `json:"steps"`
	Depth               int            `json:"depth"`
	Passes              uint64         `json:"passes"`
	Cursor              string         `json:"cursor,omitempty"`
	Resumed             bool           `json:"resumed"`
	DurationMS          float64        `json:"duration_ms"`
	TraceID             string         `json:"trace_id,omitempty"`
	BusyReason          string         `json:"busy_reason,omitempty"`
	BusyCursor          string         `json:"busy_cursor,omitempty"`
	BusyReasons         map[string]int `json:"busy_reasons,omitempty"`
	DeferredDirectories int            `json:"deferred_directories"`
}

func (r *EmptyDirectoryGCReport) busy(reason, cursor string) {
	if r.BusyReasons == nil {
		r.BusyReasons = make(map[string]int)
	}
	r.BusyReasons[reason]++
	r.BusyReason, r.BusyCursor = reason, cursor
}

// RunEmptyDirectoryGC is independent of object GC/tenant locks and admission
// backpressure. Only standalone writers start it. It never removes files,
// follows symlinks, or scans WAL, recovery, backup, task or Raft namespaces.
func (s *TenantStore) RunEmptyDirectoryGC(ctx context.Context) (EmptyDirectoryGCReport, error) {
	files := s.localFileStore()
	if files == nil || s.ReplicationMode || files.replicatedWrites.Load() || IsReplicatedContext(ctx) {
		return EmptyDirectoryGCReport{Result: "disabled"}, nil
	}
	scope := path.Join(s.Prefix, "tenants")
	return files.sweepEmptyDirectories(ctx, scope, emptyDirectoryBudget{256, 16, 20 * time.Millisecond})
}

func (s *FileStore) sweepEmptyDirectories(ctx context.Context, scope string, budget emptyDirectoryBudget) (report EmptyDirectoryGCReport, err error) {
	report.Result = "paused"
	started := time.Now()
	ctx, span := startStorageSpan(ctx, "graphdb.storage.gc.empty_directories")
	if span.SpanContext().IsValid() {
		report.TraceID = span.SpanContext().TraceID().String()
	}
	defer func() {
		report.DurationMS = float64(time.Since(started)) / float64(time.Millisecond)
		if err != nil {
			report.Result = "error"
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				report.Result = "canceled"
			}
		}
		s.recordEmptyDirectorySweep(report)
		span.SetAttributes(attribute.String("graphdb.empty_directory_gc.result", report.Result),
			attribute.Int("graphdb.empty_directory_gc.scanned_entries", report.ScannedEntries),
			attribute.Int("graphdb.empty_directory_gc.deleted_directories", report.DeletedDirectories),
			attribute.Int("graphdb.empty_directory_gc.depth", report.Depth),
			attribute.String("graphdb.empty_directory_gc.busy_reason", report.BusyReason),
			attribute.String("graphdb.empty_directory_gc.busy_cursor", report.BusyCursor),
			attribute.Int("graphdb.empty_directory_gc.deferred_directories", report.DeferredDirectories))
		for _, reason := range emptyDirectoryBusyReasons {
			if count := report.BusyReasons[reason]; count != 0 {
				span.SetAttributes(attribute.Int("graphdb.empty_directory_gc.busy."+reason, count))
			}
		}
		endStorageSpan(span, err)
	}()
	if s.runtime == nil || s.replicatedWrites.Load() || IsReplicatedContext(ctx) {
		report.Result = "disabled"
		return report, nil
	}
	if err := validateFileStoreKey(scope); err != nil || scope == "" || fileStoreInternalPath(scope) || len(scope) > 4096 || strings.Count(scope, "/") >= emptyDirectoryMaxDepth {
		return report, fmt.Errorf("invalid empty-directory scan scope %q", scope)
	}
	if budget.steps <= 0 || budget.deletes <= 0 || budget.duration <= 0 {
		return report, fmt.Errorf("invalid empty-directory scan budget")
	}
	release, err := s.beginLifecycleOperation(ctx)
	if err != nil {
		return report, err
	}
	defer release()
	g := &s.emptyDirectoryGC
	if !g.mu.TryLock() {
		report.Result = "busy"
		report.busy("scanner_running", "")
		return report, nil
	}
	defer g.mu.Unlock()
	if !g.loaded {
		if err := s.loadEmptyDirectorySweep(scope); err != nil {
			return report, err
		}
		report.Resumed = len(g.state.Stack) != 0
	}
	if g.state.Scope != scope {
		return report, fmt.Errorf("empty-directory scan scope changed")
	}
	defer func() {
		report.Depth, report.Passes = len(g.state.Stack), g.state.Passes
		if report.Depth != 0 {
			report.Cursor = g.state.Stack[report.Depth-1].Key
		}
		// Checkpoint IO never holds the foreground IO gate. A failed save keeps
		// dirty state for retry, and an old checkpoint is safe to replay.
		if g.dirty && (time.Since(g.savedAt) >= emptyDirectorySaveEvery || report.Result == "completed") {
			err = errors.Join(err, s.saveEmptyDirectorySweep())
		}
	}()
	if len(g.state.Stack) == 0 {
		if time.Now().Before(g.state.NextPass) {
			report.Result = "idle"
			return report, nil
		}
		g.state.Stack = []*emptyDirectoryFrame{{Key: scope}}
		g.dirty = true
	}
	for report.Steps < budget.steps && report.DeletedDirectories < budget.deletes && time.Since(started) < budget.duration {
		if err := ctx.Err(); err != nil {
			return report, err
		}
		frame := g.state.Stack[len(g.state.Stack)-1]
		report.Steps++
		// Do not queue behind a directory publication or restore. Each step
		// takes at most a shared permit; no permit survives a batch or yield.
		unlock, acquired, lockErr := s.tryLockDirectoryIO(ctx, 1)
		if lockErr != nil {
			return report, lockErr
		}
		if !acquired {
			report.Result = "busy"
			report.busy("io_gate", frame.Key)
			break
		}
		s.runtime.mu.Lock()
		// A frozen child does not freeze enumeration of all its siblings.
		// The shared permit still excludes the actual directory switch.
		changing := false
		for prefix := range s.runtime.directoryChanges {
			if strings.HasPrefix(frame.Key+"/", prefix) {
				changing = true
				break
			}
		}
		s.runtime.mu.Unlock()
		if changing {
			unlock()
			report.busy("directory_change", frame.Key)
			report.DeferredDirectories++
			s.finishEmptyDirectoryFrame(&report)
			if report.Result == "completed" {
				break
			}
			continue
		}
		stepErr := s.emptyDirectoryStep(frame, &report)
		unlock()
		if stepErr != nil {
			return report, stepErr
		}
		if frame.EOF && len(frame.Pending) == 0 && g.state.Stack[len(g.state.Stack)-1] == frame {
			if time.Since(started) >= budget.duration {
				break
			}
			// rmdir rechecks emptiness under a shared IO permit and a guard for
			// this directory only. Unrelated readers/writers do not prevent it.
			if s.emptyDirectoryRemovable(scope, frame.Key) {
				removed, reason, pruneErr := s.removeHistoricalEmptyDirectory(ctx, frame)
				if pruneErr != nil {
					return report, pruneErr
				}
				if reason != "" {
					report.busy(reason, frame.Key)
					if reason == "io_gate" {
						report.Result = "busy"
						break
					}
					// A hot directory must not pin the cursor ahead of all other
					// tenants. Retain it on disk and revisit on the next pass.
					report.DeferredDirectories++
				}
				if removed {
					report.DeletedDirectories++
				}
			}
			s.finishEmptyDirectoryFrame(&report)
			if report.Result == "completed" {
				break
			}
		}
	}
	return report, nil
}

func (s *FileStore) finishEmptyDirectoryFrame(report *EmptyDirectoryGCReport) {
	g := &s.emptyDirectoryGC
	frame := g.state.Stack[len(g.state.Stack)-1]
	if frame.file != nil {
		_ = frame.file.Close()
	}
	g.state.Stack = g.state.Stack[:len(g.state.Stack)-1]
	g.dirty = true
	if len(g.state.Stack) == 0 {
		g.state.Passes++
		g.state.NextPass = time.Now().Add(emptyDirectoryPassDelay)
		report.Result = "completed"
	}
}

// The scope and tenant roots are retained. Only generated object trees are
// traversed; even empty WAL/control/task/backup and hidden paths are preserved.
func (s *FileStore) emptyDirectoryAllowed(scope, key string) bool {
	if key == scope {
		return true
	}
	if !strings.HasPrefix(key, scope+"/") || validateFileStoreKey(key) != nil || len(key) > 4096 || strings.Count(key, "/") >= emptyDirectoryMaxDepth {
		return false
	}
	parts := strings.Split(strings.TrimPrefix(key, scope+"/"), "/")
	if ValidateTenantID(parts[0]) != nil {
		return false
	}
	for _, part := range parts {
		if strings.HasPrefix(part, ".") {
			return false
		}
	}
	return len(parts) == 1 || parts[1] == "indexes" || parts[1] == "snapshots" || parts[1] == "commits"
}

func (s *FileStore) emptyDirectoryRemovable(scope, key string) bool {
	return s.emptyDirectoryAllowed(scope, key) && strings.Count(strings.TrimPrefix(key, scope+"/"), "/") >= 2 && key != scope
}

func (s *FileStore) emptyDirectoryStep(frame *emptyDirectoryFrame, report *EmptyDirectoryGCReport) error {
	g := &s.emptyDirectoryGC
	filename := filepath.Join(s.root, filepath.FromSlash(frame.Key))
	if frame.file == nil && (!frame.EOF || len(frame.Pending) != 0) {
		// Verify every ancestor before opening; symlinks/mounts are never
		// followed. Do not use the writer's spelling cache here: a cache miss
		// on case-insensitive filesystems can enumerate an entire directory.
		_, safe, err := s.emptyDirectoryInfo(frame.Key)
		if err != nil {
			return err
		}
		if !safe {
			frame.EOF, frame.Pending = true, nil
			g.dirty = true
			report.Protected++
			return nil
		}
		file, err := os.Open(filename)
		if err != nil {
			return err
		}
		info, err := file.Stat()
		if err != nil {
			file.Close()
			return err
		}
		stat := info.Sys().(*syscall.Stat_t)
		device, inode := uint64(stat.Dev), uint64(stat.Ino)
		if frame.Inode != 0 && (frame.Inode != inode || frame.Device != device) {
			frame.Offset, frame.Pending, frame.EOF = 0, nil, false
		}
		frame.Device, frame.Inode, frame.file, frame.replay = device, inode, file, 0
		if err := seekEmptyDirectoryFrame(frame); err != nil {
			file.Close()
			frame.file = nil
			return err
		}
		report.VisitedDirectories++
		g.dirty = true
		return nil
	}
	if len(frame.Pending) != 0 {
		name := frame.Pending[0]
		frame.Pending = frame.Pending[1:]
		report.ScannedEntries++
		g.dirty = true
		key := frame.Key + "/" + name
		if !s.emptyDirectoryAllowed(g.state.Scope, key) || len(g.state.Stack) >= emptyDirectoryMaxDepth {
			report.Protected++
			return nil
		}
		// Resolve against the enumerated directory descriptor, not a path
		// whose ancestor may have been replaced between batches. Never follow
		// a symlink while inspecting a buffered child name.
		var stat unix.Stat_t
		err := unix.Fstatat(int(frame.file.Fd()), name, &stat, unix.AT_SYMLINK_NOFOLLOW)
		if os.IsNotExist(err) {
			return nil
		}
		if err != nil {
			return err
		}
		mode := stat.Mode & unix.S_IFMT
		if mode == unix.S_IFDIR && uint64(stat.Dev) == frame.Device {
			g.state.Stack = append(g.state.Stack, &emptyDirectoryFrame{Key: key})
		} else if mode == unix.S_IFLNK || mode == unix.S_IFDIR {
			report.Protected++
		}
		return nil
	}
	if !frame.EOF {
		names, err := readEmptyDirectoryFrame(frame)
		if err != nil && !errors.Is(err, io.EOF) {
			return err
		}
		frame.Pending, frame.EOF = names, errors.Is(err, io.EOF)
		g.dirty = true
	}
	return nil
}

func (s *FileStore) removeHistoricalEmptyDirectory(ctx context.Context, frame *emptyDirectoryFrame) (removed bool, reason string, err error) {
	unlock, acquired, err := s.tryLockDirectoryIO(ctx, 1)
	if err != nil {
		return false, "", err
	}
	if !acquired {
		return false, "io_gate", nil
	}
	defer unlock()
	release, reason := s.tryBeginDirectoryPrune(frame.Key)
	if reason != "" {
		return false, reason, nil
	}
	defer release()
	filename := filepath.Join(s.root, filepath.FromSlash(frame.Key))
	info, safe, err := s.emptyDirectoryInfo(frame.Key)
	if err != nil || !safe {
		return false, "", err
	}
	stat := info.Sys().(*syscall.Stat_t)
	if frame.Inode != uint64(stat.Ino) || frame.Device != uint64(stat.Dev) {
		return false, "", nil // a replacement belongs to a subsequent pass
	}
	if err := syscall.Rmdir(filename); err != nil {
		if errors.Is(err, syscall.EBUSY) {
			return false, "filesystem_busy", nil
		}
		if os.IsNotExist(err) || errors.Is(err, syscall.ENOTEMPTY) || errors.Is(err, syscall.EEXIST) {
			return false, "", nil
		}
		return false, "", err
	}
	s.recordDirectoryChange(ctx, filename, inodeDeleted)
	s.caseMu.Lock()
	for _, dir := range []string{filename, filepath.Dir(filename)} {
		if cached, ok := s.directorySpellings[dir]; ok {
			s.directorySpellingBytes -= cached.bytes
			delete(s.directorySpellings, dir)
		}
	}
	s.caseMu.Unlock()
	// Empty-directory reclamation has no data durability obligation. Avoid
	// fsync under the global gate; a crash can at worst resurrect an empty dir,
	// which a later pass rediscovers. Object publication barriers remain intact.
	return true, "", nil
}

// The caller owns a shared/exclusive IO permit against GraphDB directory
// replacement. Lstat each bounded-depth component; never enumerate siblings,
// create a case probe, follow symlinks or cross into another filesystem.
func (s *FileStore) emptyDirectoryInfo(key string) (os.FileInfo, bool, error) {
	current := s.root
	info, err := os.Lstat(current)
	if err != nil {
		return nil, false, err
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return nil, false, nil
	}
	device := uint64(info.Sys().(*syscall.Stat_t).Dev)
	for _, part := range strings.Split(key, "/") {
		current = filepath.Join(current, part)
		info, err = os.Lstat(current)
		if os.IsNotExist(err) {
			return nil, false, nil
		}
		if err != nil {
			return nil, false, err
		}
		if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 || uint64(info.Sys().(*syscall.Stat_t).Dev) != device {
			return nil, false, nil
		}
	}
	return info, true, nil
}

func (s *FileStore) loadEmptyDirectorySweep(scope string) error {
	if err := s.CheckStandaloneDirectory(); err != nil {
		return err
	}
	g := &s.emptyDirectoryGC
	state := emptyDirectoryState{Version: 1, Platform: runtime.GOOS, Scope: scope}
	filename := filepath.Join(s.root, emptyDirectoryCheckpoint)
	info, err := os.Lstat(filename)
	if err == nil {
		if !info.Mode().IsRegular() || info.Size() > emptyDirectoryStateBytes {
			return fmt.Errorf("unsafe empty-directory checkpoint")
		}
		data, err := os.ReadFile(filename)
		if err != nil {
			return err
		}
		if err := json.Unmarshal(data, &state); err != nil {
			return fmt.Errorf("read empty-directory checkpoint: %w", err)
		}
		if state.Version != 1 || state.Scope != scope || state.Platform != runtime.GOOS || len(state.Stack) > emptyDirectoryMaxDepth {
			return fmt.Errorf("incompatible empty-directory checkpoint")
		}
		for i, frame := range state.Stack {
			if frame == nil || frame.Offset < 0 || !s.emptyDirectoryAllowed(scope, frame.Key) ||
				(i == 0 && frame.Key != scope) || (i > 0 && path.Dir(frame.Key) != state.Stack[i-1].Key) || len(frame.Pending) > 256 {
				return fmt.Errorf("invalid empty-directory checkpoint frame")
			}
			for _, name := range frame.Pending {
				if name == "" || name == "." || name == ".." || strings.ContainsAny(name, "/\\\x00") || len(name) > 255 {
					return fmt.Errorf("invalid empty-directory checkpoint entry")
				}
			}
		}
	} else if !os.IsNotExist(err) {
		return err
	}
	g.state, g.loaded = state, true
	return nil
}

func (s *FileStore) saveEmptyDirectorySweep() error {
	g := &s.emptyDirectoryGC
	data, err := json.Marshal(g.state)
	if err != nil {
		return err
	}
	if len(data) > emptyDirectoryStateBytes {
		return fmt.Errorf("empty-directory checkpoint exceeds size bound")
	}
	if err := writeFileAtomic(filepath.Join(s.root, emptyDirectoryCheckpoint), data); err != nil {
		return fmt.Errorf("save empty-directory checkpoint: %w", err)
	}
	g.dirty, g.savedAt = false, time.Now()
	return nil
}

func (s *FileStore) closeEmptyDirectorySweep() error {
	g := &s.emptyDirectoryGC
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, frame := range g.state.Stack {
		if frame.file != nil {
			_ = frame.file.Close()
			frame.file = nil
		}
	}
	if g.loaded && g.dirty {
		return s.saveEmptyDirectorySweep()
	}
	return nil
}
