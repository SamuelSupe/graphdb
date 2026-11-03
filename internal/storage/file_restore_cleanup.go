package storage

import (
	"os"
	"path/filepath"
)

type restoreCleanupJob struct {
	dir string
	run func(string) error
}

// Private, unjournaled staging trees are garbage. Keep recursive unlink off the
// request path and tenant locks; a full queue leaves work for startup recovery.
// Close drains the single worker before releasing ownership of the data root.
func (s *FileStore) scheduleRestoreCleanup(dir string) {
	s.scheduleRestoreCleanupWith(dir, removeRestoreDirectory)
}

func (s *FileStore) scheduleRestoreCleanupWith(dir string, cleanup func(string) error) {
	if _, err := os.Lstat(filepath.Join(dir, "journal.json")); !os.IsNotExist(err) {
		return
	}
	if s.runtime == nil {
		_ = cleanup(dir)
		return
	}
	r := s.runtime
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return
	}
	if r.restoreCleanup == nil {
		r.restoreCleanup = make(chan restoreCleanupJob, 16)
		r.active.Add(1)
		go func() {
			defer r.active.Done()
			for job := range r.restoreCleanup {
				if _, err := os.Lstat(filepath.Join(job.dir, "journal.json")); os.IsNotExist(err) {
					_ = job.run(job.dir)
				}
			}
		}()
	}
	select {
	case r.restoreCleanup <- (restoreCleanupJob{dir: dir, run: cleanup}):
	default:
	}
}
