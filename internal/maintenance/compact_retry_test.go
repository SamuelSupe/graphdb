package maintenance

import (
	"testing"
	"time"
)

func TestCompactRetryBackoffIsBoundedAndResets(t *testing.T) {
	server := &Runner{}
	now := time.Date(2026, 9, 11, 2, 0, 0, 0, time.UTC)
	if !server.compactRetryDue("tenant-a", 582, now) {
		t.Fatal("first attempt suppressed")
	}
	for _, delay := range []time.Duration{
		30 * time.Second, time.Minute, 2 * time.Minute, 4 * time.Minute, 5 * time.Minute, 5 * time.Minute,
	} {
		retry := server.markCompactFailure("tenant-a", 582, now)
		if retry.delay != delay || !retry.retryAt.Equal(now.Add(delay)) {
			t.Fatalf("retry = %#v, want delay %v", retry, delay)
		}
		if server.compactRetryDue("tenant-a", 582, retry.retryAt.Add(-time.Nanosecond)) {
			t.Fatal("retry allowed before deadline")
		}
		if !server.compactRetryDue("tenant-a", 582, retry.retryAt) {
			t.Fatal("retry suppressed at deadline")
		}
		if !server.compactRetryDue("tenant-b", 582, now) {
			t.Fatal("another tenant suppressed")
		}
		now = retry.retryAt
	}
	if !server.compactRetryDue("tenant-a", 583, now) {
		t.Fatal("new version suppressed")
	}
	retry := server.markCompactFailure("tenant-a", 583, now)
	if retry.delay != autoCompactRetryInitialDelay {
		t.Fatal("new version retained old delay")
	}
	server.clearCompactRetry("tenant-a")
	if !server.compactRetryDue("tenant-a", 583, now) {
		t.Fatal("success did not clear retry")
	}
	if retry := server.markCompactFailure("tenant-a", 583, now); retry.delay != autoCompactRetryInitialDelay {
		t.Fatal("delay did not reset after success")
	}
}
