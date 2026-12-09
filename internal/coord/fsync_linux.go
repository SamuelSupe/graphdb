//go:build linux

package coord

import (
	"os"
	"syscall"
)

// Fdatasync flushes file data blocks without unnecessary inode metadata barriers on Linux.
func Fdatasync(f *os.File) error { return syscall.Fdatasync(int(f.Fd())) }
