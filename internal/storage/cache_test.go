package storage

import (
	"testing"
	"time"
)

func TestNewReaderCacheDefaults(t *testing.T) {
	cache := NewReaderCache(nil, 0)
	if cache.TTL != 15*time.Second {
		t.Fatalf("reader cache TTL = %s, want 15s", cache.TTL)
	}
	if cache.IdleTTL != 15*time.Minute {
		t.Fatalf("reader cache idle TTL = %s, want 15m", cache.IdleTTL)
	}
}
