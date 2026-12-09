package engine

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/coord"
)

func BenchmarkEngineCASLocalSequential(b *testing.B) {
	ctx := context.Background()
	eng, err := Open(Config{
		Storage:       StorageLocal,
		DataDir:       b.TempDir(),
		FsyncInterval: 2 * time.Millisecond,
	})
	if err != nil {
		b.Fatal(err)
	}
	defer eng.Close()

	val := make([]byte, 256)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := eng.CompareAndSwap(ctx, fmt.Sprintf("/k/%d", i&1023), val, 0, coord.CASCondition{}); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkEngineCASLocalParallel32(b *testing.B) {
	ctx := context.Background()
	eng, err := Open(Config{
		Storage:       StorageLocal,
		DataDir:       b.TempDir(),
		FsyncInterval: 2 * time.Millisecond,
	})
	if err != nil {
		b.Fatal(err)
	}
	defer eng.Close()

	val := make([]byte, 256)
	var seq atomic.Uint64
	b.SetParallelism(8)
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			n := seq.Add(1)
			if _, err := eng.CompareAndSwap(ctx, fmt.Sprintf("/k/%d", n&1023), val, 0, coord.CASCondition{}); err != nil {
				b.Error(err)
				return
			}
		}
	})
}

func BenchmarkEngineCASMemoryAfterWatchRingFull(b *testing.B) {
	ctx := context.Background()
	eng, err := Open(Config{Storage: StorageMemory})
	if err != nil {
		b.Fatal(err)
	}
	defer eng.Close()

	val := make([]byte, 256)
	// Pre-fill watch history ring past 4096 entries.
	for i := 0; i < 4500; i++ {
		if _, err := eng.CompareAndSwap(ctx, fmt.Sprintf("/warm/%d", i&255), val, 0, coord.CASCondition{}); err != nil {
			b.Fatal(err)
		}
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := eng.CompareAndSwap(ctx, fmt.Sprintf("/hot/%d", i&255), val, 0, coord.CASCondition{}); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkEngineGet(b *testing.B) {
	ctx := context.Background()
	eng, err := Open(Config{Storage: StorageMemory})
	if err != nil {
		b.Fatal(err)
	}
	defer eng.Close()

	val := make([]byte, 256)
	for i := 0; i < 1024; i++ {
		_, _ = eng.CompareAndSwap(ctx, fmt.Sprintf("/k/%04d", i), val, 0, coord.CASCondition{})
	}
	keys := make([]string, 1024)
	for i := range keys {
		keys[i] = fmt.Sprintf("/k/%04d", i)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := eng.Get(ctx, keys[i&1023]); err != nil {
			b.Fatal(err)
		}
	}
}
