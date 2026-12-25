package dirlock

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestAcquireContentionReturnsErrLocked(t *testing.T) {
	lockPath := filepath.Join(t.TempDir(), "store.lock")
	first, err := Acquire(lockPath)
	if err != nil {
		t.Fatalf("first Acquire failed: %v", err)
	}
	defer first.Close()

	second, err := Acquire(lockPath)
	if second != nil {
		second.Close()
	}
	if !errors.Is(err, ErrLocked) {
		t.Fatalf("second Acquire error = %v, want ErrLocked", err)
	}
}

func TestAcquireRejectsNonRegularAndVerifiesLiveInode(t *testing.T) {
	dir := t.TempDir()
	subDir := filepath.Join(dir, "lockdir")
	if err := os.Mkdir(subDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if f, err := Acquire(subDir); err == nil {
		f.Close()
		t.Fatal("Acquire accepted a directory as lock file")
	}

	lockPath := filepath.Join(dir, "live.lock")
	first, err := Acquire(lockPath)
	if err != nil {
		t.Fatalf("Acquire failed: %v", err)
	}
	defer first.Close()
	fdInfo, err := first.Stat()
	if err != nil {
		t.Fatal(err)
	}
	pathInfo, err := os.Lstat(lockPath)
	if err != nil {
		t.Fatal(err)
	}
	if !os.SameFile(fdInfo, pathInfo) {
		t.Fatal("Acquire did not lock the live inode at lockPath")
	}
}
