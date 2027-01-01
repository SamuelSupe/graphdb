package graph

import "sync/atomic"

var readOrderCacheMaxBytes atomic.Int64

func init() {
	readOrderCacheMaxBytes.Store(maxReadOrderCacheBytes)
}

// ReadOrderCacheMaxBytes returns the per-cache byte budget for in-memory read
// order caches on each Graph snapshot.
func ReadOrderCacheMaxBytes() int64 {
	if v := readOrderCacheMaxBytes.Load(); v > 0 {
		return v
	}
	return maxReadOrderCacheBytes
}

// ConfigureReadOrderCacheMaxBytes sets the per-cache byte budget for Graph read
// order caches. Non-positive values restore the default (32 MiB).
func ConfigureReadOrderCacheMaxBytes(maxBytes int64) {
	if maxBytes <= 0 {
		readOrderCacheMaxBytes.Store(maxReadOrderCacheBytes)
		return
	}
	readOrderCacheMaxBytes.Store(maxBytes)
}
