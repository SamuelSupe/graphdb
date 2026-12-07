//go:build linux

package storage

import (
	"errors"
	"os"
	"syscall"
)

func syncOSFile(file *os.File, mode DiskSyncMode, isDir bool, _ bool) error {
	switch mode {
	case DiskSyncAsync:
		return nil
	case DiskSyncFull:
		return file.Sync()
	case DiskSyncFsync:
		return fsyncRaw(file)
	default: // DiskSyncBarrier: fdatasync for regular files, fsync for directories.
		if isDir {
			return fsyncRaw(file)
		}
		return fdatasyncRaw(file)
	}
}

func fdatasyncRaw(file *os.File) error {
	raw, err := file.SyscallConn()
	if err != nil {
		return file.Sync()
	}
	var callErr error
	ctrlErr := raw.Control(func(fd uintptr) {
		for {
			err := syscall.Fdatasync(int(fd))
			if errors.Is(err, syscall.EINTR) {
				continue
			}
			if errors.Is(err, syscall.EINVAL) || errors.Is(err, syscall.ENOSYS) {
				for {
					err = syscall.Fsync(int(fd))
					if errors.Is(err, syscall.EINTR) {
						continue
					}
					callErr = err
					return
				}
			}
			callErr = err
			return
		}
	})
	if ctrlErr != nil {
		return ctrlErr
	}
	return callErr
}

func fsyncRaw(file *os.File) error {
	raw, err := file.SyscallConn()
	if err != nil {
		return file.Sync()
	}
	var callErr error
	ctrlErr := raw.Control(func(fd uintptr) {
		for {
			err := syscall.Fsync(int(fd))
			if errors.Is(err, syscall.EINTR) {
				continue
			}
			callErr = err
			return
		}
	})
	if ctrlErr != nil {
		return ctrlErr
	}
	return callErr
}
