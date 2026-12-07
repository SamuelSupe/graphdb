//go:build darwin

package storage

import (
	"errors"
	"os"
	"syscall"
)

const darwinFBarrierFsync = 85

func syncOSFile(file *os.File, mode DiskSyncMode, _ bool, batchedData bool) error {
	switch mode {
	case DiskSyncAsync:
		return nil
	case DiskSyncFull:
		return file.Sync()
	case DiskSyncFsync:
		return fsyncRaw(file)
	default: // DiskSyncBarrier
		if batchedData {
			// Batched immutable shard/page files flush dirty pages via fsync
			// without contending on the volume-wide APFS barrier queue; the
			// subsequent atomic catalog/manifest publication issues F_BARRIERFSYNC.
			return fsyncRaw(file)
		}
		return barrierFsyncRaw(file)
	}
}

func barrierFsyncRaw(file *os.File) error {
	raw, err := file.SyscallConn()
	if err != nil {
		return file.Sync()
	}
	var callErr error
	ctrlErr := raw.Control(func(fd uintptr) {
		for {
			_, _, errno := syscall.Syscall(syscall.SYS_FCNTL, fd, darwinFBarrierFsync, 0)
			if errno == 0 {
				callErr = nil
				return
			}
			if errno == syscall.EINTR {
				continue
			}
			if errno == syscall.ENOTSUP || errno == syscall.EINVAL {
				for {
					err := syscall.Fsync(int(fd))
					if errors.Is(err, syscall.EINTR) {
						continue
					}
					callErr = err
					return
				}
			}
			callErr = errno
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
