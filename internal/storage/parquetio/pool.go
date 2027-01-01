package parquetio

import (
	"math/bits"
	"sync"
	"unsafe"

	"github.com/apache/arrow-go/v18/arrow/memory"
)

const (
	poolMinShift = 6  // 64 bytes
	poolMaxShift = 20 // 1 MiB
	poolNumSizes = poolMaxShift - poolMinShift + 1
	poolMinCap   = 1 << poolMinShift
	poolMaxCap   = 1 << poolMaxShift
)

type pooledAllocator struct {
	pools [poolNumSizes]sync.Pool
}

var sharedPooledAllocator = newPooledAllocator()

func newPooledAllocator() *pooledAllocator {
	a := &pooledAllocator{}
	for i := range a.pools {
		capacity := 1 << (poolMinShift + i)
		a.pools[i].New = func() any {
			return allocateAlignedBase(capacity)
		}
	}
	return a
}

// PooledAllocator returns a 64-byte aligned Arrow memory.Allocator backed by
// size-classed sync.Pools for short-lived Parquet write buffers.
func PooledAllocator() memory.Allocator {
	return sharedPooledAllocator
}

func allocateAlignedBase(capacity int) *byte {
	raw := make([]byte, capacity+64)
	addr := uintptr(unsafe.Pointer(&raw[0]))
	shift := int((64 - (addr & 63)) & 63)
	return &raw[shift]
}

func poolBucketIndex(size int) (int, bool) {
	if size <= 0 || size > poolMaxCap {
		return 0, false
	}
	if size <= poolMinCap {
		return 0, true
	}
	return bits.Len(uint(size-1)) - poolMinShift, true
}

func (a *pooledAllocator) Allocate(size int) []byte {
	if size <= 0 {
		return memory.DefaultAllocator.Allocate(size)
	}
	idx, ok := poolBucketIndex(size)
	if !ok {
		return memory.DefaultAllocator.Allocate(size)
	}
	capacity := 1 << (poolMinShift + idx)
	base := a.pools[idx].Get().(*byte)
	buf := unsafe.Slice(base, capacity)
	// Buffers from New are zero-initialized and Free scrubs full[:capacity],
	// so both [:size] and slack capacity [size:capacity] are already zeroed.
	return buf[:size:capacity]
}

func (a *pooledAllocator) Reallocate(size int, b []byte) []byte {
	if size <= 0 {
		a.Free(b)
		return memory.DefaultAllocator.Allocate(size)
	}
	if size <= cap(b) {
		if size > len(b) {
			clear(b[len(b):size])
		} else if size < len(b) {
			clear(b[size:len(b)])
		}
		return b[:size]
	}
	next := a.Allocate(size)
	copy(next, b)
	a.Free(b)
	return next
}

func (a *pooledAllocator) Free(b []byte) {
	c := cap(b)
	if c < poolMinCap || c > poolMaxCap || (c&(c-1)) != 0 {
		return
	}
	full := b[:c]
	base := &full[0]
	if uintptr(unsafe.Pointer(base))&63 != 0 {
		return
	}
	idx := bits.TrailingZeros(uint(c)) - poolMinShift
	if idx < 0 || idx >= poolNumSizes {
		return
	}
	// Scrub the entire pooled buffer before recycling so neither idle pool
	// memory nor slack capacity [size:cap] can expose prior tenant data.
	clear(full)
	a.pools[idx].Put(base)
}
