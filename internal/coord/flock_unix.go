//go:build unix

package coord

import (
	"fmt"
	"os"
	"syscall"
)

// DirLock holds an exclusive advisory flock on a coordinator data directory
// so two processes never concurrently mutate the same WAL / hard-state files.
type DirLock struct {
	file *os.File
}

func AcquireDirLock(lockPath string) (*DirLock, error) {
	f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("coord: open lock file %q: %w", lockPath, err)
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("coord: data directory lock %q already held by another process: %w", lockPath, err)
	}
	return &DirLock{file: f}, nil
}

func (l *DirLock) Close() error {
	if l == nil || l.file == nil {
		return nil
	}
	_ = syscall.Flock(int(l.file.Fd()), syscall.LOCK_UN)
	err := l.file.Close()
	l.file = nil
	return err
}
