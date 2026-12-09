//go:build unix

package engine

import (
	"fmt"
	"os"
	"syscall"
)

type dirLock struct {
	file *os.File
}

func acquireDirLock(lockPath string) (*dirLock, error) {
	f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("coord: open lock file %q: %w", lockPath, err)
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("coord: data directory lock %q already held by another process: %w", lockPath, err)
	}
	return &dirLock{file: f}, nil
}

func (l *dirLock) Close() error {
	if l == nil || l.file == nil {
		return nil
	}
	_ = syscall.Flock(int(l.file.Fd()), syscall.LOCK_UN)
	err := l.file.Close()
	l.file = nil
	return err
}
