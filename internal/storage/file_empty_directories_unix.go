//go:build unix

package storage

import (
	"errors"
	"os"
	"syscall"

	"golang.org/x/sys/unix"
)

func emptyDirectoryFileID(info os.FileInfo) (device uint64, inode uint64) {
	if info == nil {
		return 0, 0
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok || stat == nil {
		return 0, 0
	}
	return uint64(stat.Dev), uint64(stat.Ino)
}

func inspectEmptyDirectoryChild(dir *os.File, name string, expectedDevice uint64) (isDir bool, protected bool, err error) {
	var stat unix.Stat_t
	err = unix.Fstatat(int(dir.Fd()), name, &stat, unix.AT_SYMLINK_NOFOLLOW)
	if os.IsNotExist(err) {
		return false, false, nil
	}
	if err != nil {
		return false, false, err
	}
	mode := stat.Mode & unix.S_IFMT
	if mode == unix.S_IFDIR && uint64(stat.Dev) == expectedDevice {
		return true, false, nil
	}
	if mode == unix.S_IFLNK || mode == unix.S_IFDIR {
		return false, true, nil
	}
	return false, false, nil
}

func rmdirEmptyDirectory(filename string) (removed bool, reason string, err error) {
	if err := syscall.Rmdir(filename); err != nil {
		if errors.Is(err, syscall.EBUSY) {
			return false, "filesystem_busy", nil
		}
		if os.IsNotExist(err) || errors.Is(err, syscall.ENOTEMPTY) || errors.Is(err, syscall.EEXIST) {
			return false, "", nil
		}
		return false, "", err
	}
	return true, "", nil
}
