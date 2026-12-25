package httpapi

import (
	"context"
	"testing"
	"time"
)

func TestAdmissionsRejectAlreadyCanceledContext(t *testing.T) {
	t.Run("query", func(t *testing.T) {
		admission := NewQueryAdmission(1, 1, time.Second)
		for attempt := 0; attempt < 100; attempt++ {
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			release, err := admission.Acquire(ctx, "tenant-a")
			if err == nil {
				release()
				t.Fatalf("attempt %d admitted a canceled query", attempt)
			}
		}
	})

	t.Run("write", func(t *testing.T) {
		admission := NewWriteAdmission(1, 1, time.Second)
		for attempt := 0; attempt < 100; attempt++ {
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			release, _, err := admission.Acquire(ctx, "tenant-a")
			if err == nil {
				release()
				t.Fatalf("attempt %d admitted a canceled write", attempt)
			}
		}
	})
}

func TestWriteAdmissionLeaseOutlivesQueueTimeout(t *testing.T) {
	admission := NewWriteAdmission(1, 1, 15*time.Millisecond)
	release, _, err := admission.Acquire(context.Background(), "tenant-a")
	if err != nil {
		t.Fatalf("first acquire: %v", err)
	}
	defer release()
	// Hold the lease past queueTimeout; a competing caller must time out,
	// and releasing the first lease must cleanly allow a subsequent acquire.
	if _, _, err := admission.Acquire(context.Background(), "tenant-a"); err == nil {
		t.Fatal("expected second acquire to time out while lease held")
	}
	time.Sleep(25 * time.Millisecond)
	release()
	release2, _, err := admission.Acquire(context.Background(), "tenant-a")
	if err != nil {
		t.Fatalf("acquire after release: %v", err)
	}
	release2()
}
