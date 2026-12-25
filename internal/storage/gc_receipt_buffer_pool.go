package storage

import (
	"math/bits"
	"runtime"
	"sync"
)

const (
	gcReceiptBufferPoolMaxBytes = 256 << 20
	gcReceiptBufferPoolMaxBlock = 1 << 20
	gcReceiptBufferMinShift     = 12 // 4 KiB minimum size class.
	gcReceiptBufferClasses      = 9  // 4 KiB through 1 MiB.
	gcReceiptBufferPoolMaxItems = gcReceiptBufferPoolMaxBytes >> gcReceiptBufferMinShift
)

var sharedGCReceiptBuffers = &gcReceiptBufferPool{
	maxBytes: gcReceiptBufferPoolMaxBytes,
	maxBlock: gcReceiptBufferPoolMaxBlock,
}

// The budget covers backing arrays owned by sync.Pool, both borrowed and idle.
// GC may discard an idle block without a Get; its cleanup releases the separate
// charge. Until cleanup runs, accounting is conservative and new reads can fall
// back to unpooled allocation. A miss never resets the accounting.
type gcReceiptBufferPool struct {
	maxBytes, maxBlock int
	classes            [gcReceiptBufferClasses]sync.Pool
	once               sync.Once
	budget             *scratchPoolBudget
}

func (p *gcReceiptBufferPool) poolBudget() *scratchPoolBudget {
	p.once.Do(func() { p.budget = new(scratchPoolBudget) })
	return p.budget
}

type gcReceiptBuffer struct {
	data    []byte
	charge  *scratchPoolCharge
	cleanup runtime.Cleanup
}

// Discard is called only for an exclusively owned block, including an idle
// block just removed with Get. KeepAlive makes Stop exclude a racing cleanup.
func (b *gcReceiptBuffer) discard() {
	b.cleanup.Stop()
	b.charge.release()
	b.data = nil
	runtime.KeepAlive(b)
}

// Leases are private to one synchronous read. release must follow the last
// reader/decoder using data. The lease itself does not escape into a result.
type gcReceiptBufferLease struct {
	data  []byte
	pool  *gcReceiptBufferPool
	block *gcReceiptBuffer
	class int
}

func (p *gcReceiptBufferPool) acquire(size int) gcReceiptBufferLease {
	if size <= 0 {
		return gcReceiptBufferLease{}
	}
	if p == nil || size > p.maxBlock || size > gcReceiptBufferPoolMaxBlock {
		return gcReceiptBufferLease{data: make([]byte, size)}
	}
	shift := max(gcReceiptBufferMinShift, bits.Len(uint(size-1)))
	capacity := 1 << shift
	class := shift - gcReceiptBufferMinShift
	if capacity > p.maxBlock || capacity > p.maxBytes {
		return gcReceiptBufferLease{data: make([]byte, size)}
	}
	if item := p.classes[class].Get(); item != nil {
		block := item.(*gcReceiptBuffer)
		return gcReceiptBufferLease{data: block.data[:size], pool: p, block: block, class: class}
	}
	charge := &scratchPoolCharge{budget: p.poolBudget()}
	reserved := charge.reserve(capacity, p.maxBytes, gcReceiptBufferPoolMaxItems)
	// Reclaim accessible idle classes after the workload changes size. Get may
	// miss objects on other Ps; borrowed or GC-pending blocks remain charged.
	for i := len(p.classes) - 1; !reserved && i >= 0; i-- {
		for !reserved {
			item := p.classes[i].Get()
			if item == nil {
				break
			}
			item.(*gcReceiptBuffer).discard()
			reserved = charge.reserve(capacity, p.maxBytes, gcReceiptBufferPoolMaxItems)
		}
	}
	if !reserved {
		return gcReceiptBufferLease{data: make([]byte, size)}
	}
	block := &gcReceiptBuffer{data: make([]byte, capacity), charge: charge}
	// The cleanup argument owns only accounting, never the block or its bytes.
	block.cleanup = runtime.AddCleanup(block, releaseScratchPoolCharge, charge)
	return gcReceiptBufferLease{data: block.data[:size], pool: p, block: block, class: class}
}

func (l *gcReceiptBufferLease) release() {
	if l.pool != nil {
		l.pool.classes[l.class].Put(l.block)
		runtime.KeepAlive(l.block)
	}
	*l = gcReceiptBufferLease{}
}
