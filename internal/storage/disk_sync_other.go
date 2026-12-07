//go:build !darwin && !linux

package storage

import "os"

func syncOSFile(file *os.File, mode DiskSyncMode, _ bool, _ bool) error {
	if mode == DiskSyncAsync {
		return nil
	}
	return file.Sync()
}
