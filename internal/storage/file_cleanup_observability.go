package storage

import (
	"sync"
	"time"
)

const startupCleanupLogInterval = 5 * time.Second

// StartupCleanupLogger is available before the HTTP server and tracing start.
type StartupCleanupLogger interface {
	Info(string, map[string]any)
	Error(string, map[string]any)
}

type startupCleanupProgress struct {
	logger  StartupCleanupLogger
	root    string
	started time.Time
	stop    chan struct{}
	done    chan struct{}

	mu                 sync.Mutex
	currentDir         string
	operation          string
	scannedEntries     int64
	scannedDirectories int64
	deletedFiles       int64
	deletedDirectories int64
}

func startStartupCleanupProgress(root string, logger StartupCleanupLogger) *startupCleanupProgress {
	if logger == nil {
		return nil
	}
	p := &startupCleanupProgress{
		logger: logger, root: root, started: time.Now(), currentDir: root,
		operation: "scan", stop: make(chan struct{}), done: make(chan struct{}),
	}
	p.logger.Info("startup_cleanup_started", p.fields())
	// Reporting is independent of filesystem calls so a blocked ReadDir, remove
	// or fsync still has a heartbeat. The walker never holds mu during IO.
	ticker := time.NewTicker(startupCleanupLogInterval)
	go func() {
		defer close(p.done)
		defer ticker.Stop()
		for {
			select {
			case <-p.stop:
				return
			case <-ticker.C:
				p.logger.Info("startup_cleanup_progress", p.fields())
			}
		}
	}()
	return p
}

func (p *startupCleanupProgress) setOperation(dir, operation string) {
	if p == nil {
		return
	}
	p.mu.Lock()
	p.currentDir, p.operation = dir, operation
	p.mu.Unlock()
}

func (p *startupCleanupProgress) count(entries, directories, filesDeleted, directoriesDeleted int64) {
	if p == nil {
		return
	}
	p.mu.Lock()
	p.scannedEntries += entries
	p.scannedDirectories += directories
	p.deletedFiles += filesDeleted
	p.deletedDirectories += directoriesDeleted
	p.mu.Unlock()
}

func (p *startupCleanupProgress) fields() map[string]any {
	p.mu.Lock()
	defer p.mu.Unlock()
	return map[string]any{
		"data_dir": p.root, "current_dir": p.currentDir, "operation": p.operation,
		"duration_ms":         float64(time.Since(p.started).Microseconds()) / 1000,
		"scanned_entries":     p.scannedEntries,
		"scanned_directories": p.scannedDirectories,
		"deleted_files":       p.deletedFiles,
		"deleted_directories": p.deletedDirectories,
	}
}

func (p *startupCleanupProgress) finish(err error) {
	if p == nil {
		return
	}
	close(p.stop)
	// No late progress logs or retained reporting goroutine after the outcome.
	<-p.done
	fields := p.fields()
	if err != nil {
		fields["error"] = err.Error()
		p.logger.Error("startup_cleanup_failed", fields)
		return
	}
	p.logger.Info("startup_cleanup_completed", fields)
}
