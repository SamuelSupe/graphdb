package storage

import (
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"
)

// MaxEmptyDirectoryGCWorkers bounds scan state, open directory descriptors,
// checkpoint size and metric cardinality independently of the tenant count.
const MaxEmptyDirectoryGCWorkers = 32

type emptyDirectoryPool struct {
	mu            sync.Mutex
	saveMu        sync.Mutex
	scope         string
	sweeps        []*emptyDirectorySweep
	snapshots     []json.RawMessage
	resumed       []bool
	revision      uint64
	savedRevision uint64
	savedAt       time.Time
}

type emptyDirectoryPoolCheckpoint struct {
	Version  int               `json:"version"`
	Platform string            `json:"platform"`
	Scope    string            `json:"scope"`
	Workers  int               `json:"workers"`
	States   []json.RawMessage `json:"states"`
}

// Case folding also keeps aliases on case-insensitive filesystems in the same
// partition. Only tenant names are hashed; no per-tenant in-memory inventory.
func emptyDirectoryTenantWorker(tenant string, workers int) int {
	h := fnv.New64a()
	_, _ = h.Write([]byte(strings.ToLower(tenant)))
	return int(h.Sum64() % uint64(workers))
}

func (s *FileStore) emptyDirectorySweepFor(scope string, worker, workers int) (*emptyDirectorySweep, error) {
	p := &s.emptyDirectoryGCPool
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.sweeps) != 0 {
		if len(p.sweeps) != workers || p.scope != scope {
			return nil, fmt.Errorf("empty-directory worker layout changed while store is open")
		}
		return p.sweeps[worker], nil
	}
	if err := s.CheckStandaloneDirectory(); err != nil {
		return nil, err
	}
	states, err := s.readEmptyDirectoryCheckpoint(scope, workers)
	if err != nil {
		return nil, err
	}
	snapshots := make([]json.RawMessage, workers)
	for i := range states {
		snapshots[i], err = marshalEmptyDirectoryState(states[i])
		if err != nil {
			return nil, err
		}
	}
	p.scope, p.snapshots = scope, snapshots
	p.sweeps, p.resumed = make([]*emptyDirectorySweep, workers), make([]bool, workers)
	for i := range states {
		g := &emptyDirectorySweep{}
		if i == 0 {
			// Keep the original scanner as partition zero, including the one-
			// worker embedded API and its checkpoint format.
			g = &s.emptyDirectoryGC
		}
		g.worker, g.workers, g.state = i, workers, states[i]
		p.sweeps[i], p.resumed[i] = g, len(states[i].Stack) != 0
	}
	p.revision++
	s.inodes.emptyDirectories.workers.Store(int64(workers))
	return p.sweeps[worker], nil
}

func (p *emptyDirectoryPool) takeResumed(worker int) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	resumed := p.resumed[worker]
	p.resumed[worker] = false
	return resumed
}

func (s *FileStore) readEmptyDirectoryCheckpoint(scope string, workers int) ([]emptyDirectoryState, error) {
	fresh := func() []emptyDirectoryState {
		states := make([]emptyDirectoryState, workers)
		for i := range states {
			states[i] = emptyDirectoryState{Version: 1, Platform: runtime.GOOS, Scope: scope}
		}
		return states
	}
	filename := filepath.Join(s.root, emptyDirectoryCheckpoint)
	info, err := os.Lstat(filename)
	if os.IsNotExist(err) {
		return fresh(), nil
	}
	if err != nil {
		return nil, err
	}
	const maxBytes = MaxEmptyDirectoryGCWorkers*emptyDirectoryStateBytes + 4096
	if !info.Mode().IsRegular() || info.Size() > maxBytes {
		return nil, fmt.Errorf("unsafe empty-directory checkpoint")
	}
	file, err := os.Open(filename)
	if err != nil {
		return nil, err
	}
	data, readErr := io.ReadAll(io.LimitReader(file, maxBytes+1))
	if err := errors.Join(readErr, file.Close()); err != nil {
		return nil, err
	}
	if len(data) > maxBytes {
		return nil, fmt.Errorf("empty-directory checkpoint exceeds size bound")
	}
	var saved emptyDirectoryPoolCheckpoint
	if err := json.Unmarshal(data, &saved); err != nil {
		return nil, fmt.Errorf("read empty-directory checkpoint: %w", err)
	}
	if saved.Version == 1 {
		if len(data) > emptyDirectoryStateBytes {
			return nil, fmt.Errorf("unsafe empty-directory checkpoint")
		}
		var legacy emptyDirectoryState
		if err := json.Unmarshal(data, &legacy); err != nil {
			return nil, err
		}
		if err := s.validateEmptyDirectoryState(scope, legacy, 0, 1); err != nil {
			return nil, err
		}
		states := make([]emptyDirectoryState, workers)
		for i := range states {
			// Separate frame/pending slices are essential: each worker mutates
			// its own root cursor. Already visited tenants need not be rescanned.
			if err := json.Unmarshal(data, &states[i]); err != nil {
				return nil, err
			}
			if len(states[i].Stack) > 1 {
				tenant := strings.TrimPrefix(states[i].Stack[1].Key, scope+"/")
				if emptyDirectoryTenantWorker(tenant, workers) != i {
					states[i].Stack = states[i].Stack[:1]
				}
			}
		}
		return states, nil
	}
	if saved.Version != 2 || saved.Scope != scope || saved.Platform != runtime.GOOS ||
		saved.Workers < 1 || saved.Workers > MaxEmptyDirectoryGCWorkers || len(saved.States) != saved.Workers {
		return nil, fmt.Errorf("incompatible empty-directory checkpoint")
	}
	states := make([]emptyDirectoryState, saved.Workers)
	for i, raw := range saved.States {
		if len(raw) > emptyDirectoryStateBytes {
			return nil, fmt.Errorf("empty-directory worker checkpoint exceeds size bound")
		}
		if err := json.Unmarshal(raw, &states[i]); err != nil {
			return nil, fmt.Errorf("read empty-directory worker checkpoint: %w", err)
		}
		if err := s.validateEmptyDirectoryState(scope, states[i], i, saved.Workers); err != nil {
			return nil, err
		}
	}
	if saved.Workers != workers {
		// A changed layout starts a complete pass. Reusing exclusive tenant
		// cursors under a different hash modulus could otherwise skip work.
		return fresh(), nil
	}
	return states, nil
}

func (s *FileStore) validateEmptyDirectoryState(scope string, state emptyDirectoryState, worker, workers int) error {
	if state.Version != 1 || state.Scope != scope || state.Platform != runtime.GOOS || len(state.Stack) > emptyDirectoryMaxDepth {
		return fmt.Errorf("incompatible empty-directory checkpoint")
	}
	for i, frame := range state.Stack {
		if frame == nil || frame.Offset < 0 || !s.emptyDirectoryAllowed(scope, frame.Key) ||
			(i == 0 && frame.Key != scope) || (i > 0 && path.Dir(frame.Key) != state.Stack[i-1].Key) || len(frame.Pending) > 256 {
			return fmt.Errorf("invalid empty-directory checkpoint frame")
		}
		if i == 1 && emptyDirectoryTenantWorker(strings.TrimPrefix(frame.Key, scope+"/"), workers) != worker {
			return fmt.Errorf("empty-directory checkpoint belongs to another worker")
		}
		for _, name := range frame.Pending {
			if name == "" || name == "." || name == ".." || strings.ContainsAny(name, "/\\\x00") || len(name) > 255 {
				return fmt.Errorf("invalid empty-directory checkpoint entry")
			}
		}
	}
	return nil
}

func marshalEmptyDirectoryState(state emptyDirectoryState) (json.RawMessage, error) {
	data, err := json.Marshal(state)
	if err != nil {
		return nil, err
	}
	if len(data) > emptyDirectoryStateBytes {
		return nil, fmt.Errorf("empty-directory checkpoint exceeds size bound")
	}
	return data, nil
}

// Caller holds only its worker lock. No scanner ever takes another worker's
// lock, including while a checkpoint is written or another worker is blocked.
func (s *FileStore) snapshotEmptyDirectorySweep(g *emptyDirectorySweep) error {
	if !g.dirty {
		return nil
	}
	data, err := marshalEmptyDirectoryState(g.state)
	if err != nil {
		return err
	}
	p := &s.emptyDirectoryGCPool
	p.mu.Lock()
	p.snapshots[g.worker] = data
	p.revision++
	p.mu.Unlock()
	g.dirty = false
	return nil
}

func (s *FileStore) checkpointEmptyDirectorySweep(g *emptyDirectorySweep, force bool) error {
	if err := s.snapshotEmptyDirectorySweep(g); err != nil {
		return err
	}
	p := &s.emptyDirectoryGCPool
	if !p.saveMu.TryLock() {
		return nil // a later batch/Close saves the latest immutable snapshots
	}
	defer p.saveMu.Unlock()
	return s.saveEmptyDirectoryPool(force)
}

// Caller holds saveMu. Concurrent batches can publish newer snapshots during
// disk IO; savedRevision acknowledges only the version actually persisted.
func (s *FileStore) saveEmptyDirectoryPool(force bool) error {
	p := &s.emptyDirectoryGCPool
	p.mu.Lock()
	if p.revision == p.savedRevision || (!force && time.Since(p.savedAt) < emptyDirectorySaveEvery) {
		p.mu.Unlock()
		return nil
	}
	saved := emptyDirectoryPoolCheckpoint{Version: 2, Platform: runtime.GOOS, Scope: p.scope,
		Workers: len(p.snapshots), States: append([]json.RawMessage(nil), p.snapshots...)}
	revision := p.revision
	p.mu.Unlock()
	data, err := json.Marshal(saved)
	if saved.Workers == 1 {
		data, err = saved.States[0], nil // preserve the existing single-worker format
	}
	if err != nil {
		return err
	}
	if err := writeFileAtomic(filepath.Join(s.root, emptyDirectoryCheckpoint), data); err != nil {
		return fmt.Errorf("save empty-directory checkpoint: %w", err)
	}
	p.mu.Lock()
	p.savedRevision, p.savedAt = revision, time.Now()
	p.mu.Unlock()
	return nil
}

func (s *FileStore) closeEmptyDirectorySweep() error {
	// FileStore.Close has already stopped lifecycle admissions and waited for
	// all batches. Flush all partitions before releasing exclusive disk ownership.
	p := &s.emptyDirectoryGCPool
	p.mu.Lock()
	sweeps := append([]*emptyDirectorySweep(nil), p.sweeps...)
	p.mu.Unlock()
	var result error
	for _, g := range sweeps {
		g.mu.Lock()
		for _, frame := range g.state.Stack {
			if frame.file != nil {
				result = errors.Join(result, frame.file.Close())
				frame.file = nil
			}
		}
		result = errors.Join(result, s.snapshotEmptyDirectorySweep(g))
		g.mu.Unlock()
	}
	p.saveMu.Lock()
	defer p.saveMu.Unlock()
	return errors.Join(result, s.saveEmptyDirectoryPool(true))
}
