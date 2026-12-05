package dirlock

import (
	"errors"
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
