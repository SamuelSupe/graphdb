package engine

import "github.com/SamuelSupe/graphdb/v3/internal/coord"

type dirLock = coord.DirLock

func acquireDirLock(lockPath string) (*dirLock, error) {
	return coord.AcquireDirLock(lockPath)
}
