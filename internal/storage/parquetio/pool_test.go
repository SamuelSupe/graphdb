package parquetio

import (
	"sync"
	"testing"
	"unsafe"
)

func TestPooledAllocatorAlignmentZeroingAndRace(t *testing.T) {
	alloc := PooledAllocator()
	sizes := []int{1, 33, 64, 65, 512, 4096, 65536, 262144, 300000}
	for _, size := range sizes {
		buf := alloc.Allocate(size)
		if len(buf) != size {
			t.Fatalf("Allocate(%d) len = %d", size, len(buf))
		}
		if uintptr(unsafe.Pointer(&buf[0]))&63 != 0 {
			t.Fatalf("Allocate(%d) not 64-byte aligned", size)
		}
		for i, b := range buf {
			if b != 0 {
				t.Fatalf("Allocate(%d) byte %d = %d, want 0", size, i, b)
			}
			buf[i] = 0xAA
		}
		grown := alloc.Reallocate(size+128, buf)
		if len(grown) != size+128 {
			t.Fatalf("Reallocate(%d) len = %d", size+128, len(grown))
		}
		for i := 0; i < size; i++ {
			if grown[i] != 0xAA {
				t.Fatalf("Reallocate preserved byte %d = %x, want 0xAA", i, grown[i])
			}
		}
		for i := size; i < len(grown); i++ {
			if grown[i] != 0 {
				t.Fatalf("Reallocate extended byte %d = %x, want 0", i, grown[i])
			}
		}
		alloc.Free(grown)

		recycled := alloc.Allocate(size)
		for i, b := range recycled {
			if b != 0 {
				t.Fatalf("recycled Allocate(%d) byte %d = %x, want 0", size, i, b)
			}
		}
		alloc.Free(recycled)
	}

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				b := alloc.Allocate(1024 + (i%8)*512)
				b[0] = byte(i)
				b = alloc.Reallocate(len(b)*2, b)
				alloc.Free(b)
			}
		}()
	}
	wg.Wait()
}

func TestPooledAllocatorScrubsSlackCapacityOnFreeAndShrink(t *testing.T) {
	alloc := newPooledAllocator()
	first := alloc.Allocate(1024)
	for i := range first {
		first[i] = 0xAB
	}
	shrunk := alloc.Reallocate(64, first)
	if len(shrunk) != 64 || cap(shrunk) < 1024 {
		t.Fatalf("shrunk len=%d cap=%d", len(shrunk), cap(shrunk))
	}
	for i := 64; i < 1024; i++ {
		if shrunk[:cap(shrunk)][i] != 0 {
			t.Fatalf("Reallocate shrink left non-zero byte at %d: %#x", i, shrunk[:cap(shrunk)][i])
		}
	}
	for i := range shrunk {
		shrunk[i] = 0xCD
	}
	alloc.Free(shrunk)

	// Reallocate a smaller slice from the same 1024-byte bucket and inspect
	// slack capacity [len:cap] to verify no prior tenant data remains.
	second := alloc.Allocate(700)
	full := second[:cap(second)]
	for i, b := range full {
		if b != 0 {
			t.Fatalf("recycled buffer byte %d (len=%d, cap=%d) = %#x, want 0", i, len(second), cap(second), b)
		}
	}
	alloc.Free(second)
}
