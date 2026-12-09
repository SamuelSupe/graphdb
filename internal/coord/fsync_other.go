//go:build !linux

package coord

import "os"

func Fdatasync(f *os.File) error { return f.Sync() }
