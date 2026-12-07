package storage

import (
	"fmt"
	"strings"
	"sync/atomic"
)

type DiskSyncMode int32

const (
	DiskSyncBarrier DiskSyncMode = iota
	DiskSyncFsync
	DiskSyncFull
	DiskSyncAsync
)

var defaultDiskSyncMode atomic.Int32

func init() {
	defaultDiskSyncMode.Store(int32(DiskSyncBarrier))
}

func ParseDiskSyncMode(raw string) (DiskSyncMode, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "barrier":
		return DiskSyncBarrier, nil
	case "fsync":
		return DiskSyncFsync, nil
	case "full", "strict":
		return DiskSyncFull, nil
	case "async", "none", "off":
		return DiskSyncAsync, nil
	default:
		return DiskSyncBarrier, fmt.Errorf("unsupported disk sync mode %q (want barrier, fsync, full, or async)", raw)
	}
}

func (m DiskSyncMode) String() string {
	switch m {
	case DiskSyncBarrier:
		return "barrier"
	case DiskSyncFsync:
		return "fsync"
	case DiskSyncFull:
		return "full"
	case DiskSyncAsync:
		return "async"
	default:
		return "barrier"
	}
}

func SetDiskSyncMode(raw string) error {
	mode, err := ParseDiskSyncMode(raw)
	if err != nil {
		return err
	}
	defaultDiskSyncMode.Store(int32(mode))
	return nil
}

func GetDiskSyncMode() DiskSyncMode {
	return DiskSyncMode(defaultDiskSyncMode.Load())
}
