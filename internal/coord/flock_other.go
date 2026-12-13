//go:build !unix

package coord

type DirLock struct{}

func AcquireDirLock(string) (*DirLock, error) { return &DirLock{}, nil }
func (*DirLock) Close() error                 { return nil }
