package dirlock

import (
	"errors"
	"fmt"
	"os"
	"syscall"
)

var ErrLocked = errors.New("directory is in use")

// Acquire locks a persistent file inode until the returned file is closed.
// Callers must retain the file rather than replace it during publication.
func Acquire(filename string) (*os.File, error) {
	const maxInodeRetries = 8
	for attempt := 0; attempt < maxInodeRetries; attempt++ {
		fd, err := syscall.Open(filename, syscall.O_CREAT|syscall.O_RDWR|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0600)
		if err != nil {
			return nil, err
		}
		file := os.NewFile(uintptr(fd), filename)
		if err := flockNonBlocking(fd); err != nil {
			file.Close()
			if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
				return nil, fmt.Errorf("%w: %s: %w", ErrLocked, filename, err)
			}
			return nil, fmt.Errorf("lock %s: %w", filename, err)
		}
		fdInfo, err := file.Stat()
		if err != nil {
			file.Close()
			return nil, fmt.Errorf("stat lock %s: %w", filename, err)
		}
		if !fdInfo.Mode().IsRegular() {
			file.Close()
			return nil, fmt.Errorf("lock %s: not a regular file", filename)
		}
		pathInfo, err := os.Lstat(filename)
		if err != nil {
			file.Close()
			if os.IsNotExist(err) {
				continue
			}
			return nil, fmt.Errorf("lstat lock %s: %w", filename, err)
		}
		if os.SameFile(fdInfo, pathInfo) {
			return file, nil
		}
		file.Close()
	}
	return nil, fmt.Errorf("lock %s: lock file replaced concurrently", filename)
}

func flockNonBlocking(fd int) error {
	for {
		err := syscall.Flock(fd, syscall.LOCK_EX|syscall.LOCK_NB)
		if err == nil {
			return nil
		}
		if errors.Is(err, syscall.EINTR) {
			continue
		}
		return err
	}
}
