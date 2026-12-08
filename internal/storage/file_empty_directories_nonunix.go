//go:build !unix

package storage

import (
	"os"
	"path/filepath"
)

func emptyDirectoryFileID(_ os.FileInfo) (device uint64, inode uint64) {
	return 0, 0
}

func inspectEmptyDirectoryChild(dir *os.File, name string, _ uint64) (isDir bool, protected bool, err error) {
	info, err := os.Lstat(filepath.Join(dir.Name(), name))
	if os.IsNotExist(err) {
		return false, false, nil
	}
	if err != nil {
		return false, false, err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return false, true, nil
	}
	if info.IsDir() {
		return true, false, nil
	}
	return false, false, nil
}

func rmdirEmptyDirectory(filename string) (removed bool, reason string, err error) {
	entries, err := os.ReadDir(filename)
	if os.IsNotExist(err) {
		return false, "", nil
	}
	if err != nil {
		return false, "", err
	}
	if len(entries) > 0 {
		return false, "", nil
	}
	if err := os.Remove(filename); err != nil {
		if os.IsNotExist(err) {
			return false, "", nil
		}
		return false, "", nil
	}
	return true, "", nil
}
