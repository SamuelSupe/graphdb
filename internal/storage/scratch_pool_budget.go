package storage

import "sync"

// sync.Pool can discard an entry without a Get. Keep its admission charge in a
// separate allocation so runtime.AddCleanup can release the charge without
// retaining the pooled object. A delayed cleanup only makes admission more
// conservative; a pool miss must never reset the accounting.
type scratchPoolBudget struct {
	mu           sync.Mutex
	bytes, items int
}

type scratchPoolCharge struct {
	budget    *scratchPoolBudget
	heldBytes int // Protected by budget.mu; zero means not currently charged.
}

// The same ticket is reused for an object's lifetime. Entity workspaces are
// charged only while idle; receipt buffers remain charged while borrowed too.
func (c *scratchPoolCharge) reserve(size, maxBytes, maxItems int) bool {
	if c == nil || c.budget == nil || size <= 0 || size > maxBytes || maxItems <= 0 {
		return false
	}
	b := c.budget
	b.mu.Lock()
	defer b.mu.Unlock()
	if c.heldBytes != 0 || b.items >= maxItems || size > maxBytes-b.bytes {
		return false
	}
	c.heldBytes = size
	b.bytes += size
	b.items++
	return true
}

func (c *scratchPoolCharge) release() {
	if c == nil || c.budget == nil {
		return
	}
	b := c.budget
	b.mu.Lock()
	if c.heldBytes != 0 {
		b.bytes -= c.heldBytes
		b.items--
		c.heldBytes = 0
	}
	b.mu.Unlock()
}

func releaseScratchPoolCharge(c *scratchPoolCharge) { c.release() }

func (b *scratchPoolBudget) snapshot() (bytes, items int) {
	if b == nil {
		return 0, 0
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.bytes, b.items
}
