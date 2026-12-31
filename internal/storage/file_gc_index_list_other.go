//go:build !unix

package storage

import "os"

func fileDeviceInode(os.FileInfo) (uint64, uint64, bool) {
	return 0, 0, false
}
