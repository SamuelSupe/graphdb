package storage

import (
	"sync"
	"testing"
)

func TestScratchPoolBudgetConcurrentReservations(t *testing.T) {
	budget := &scratchPoolBudget{}
	const maxBytes, maxItems = 8192, 8
	var wg sync.WaitGroup
	for worker := range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			charge := &scratchPoolCharge{budget: budget}
			for i := range 100 {
				if !charge.reserve(512+(i+worker)%4*512, maxBytes, maxItems) {
					continue
				}
				bytes, items := budget.snapshot()
				if bytes > maxBytes || items > maxItems || bytes < 0 || items < 0 {
					t.Errorf("invalid concurrent accounting: bytes=%d items=%d", bytes, items)
				}
				charge.release()
			}
		}()
	}
	wg.Wait()
	if bytes, items := budget.snapshot(); bytes != 0 || items != 0 {
		t.Fatalf("reservations leaked: bytes=%d items=%d", bytes, items)
	}
}

func TestScratchPoolChargeReleaseIdempotent(t *testing.T) {
	budget := &scratchPoolBudget{}
	charge := &scratchPoolCharge{budget: budget}
	if !charge.reserve(4096, 4096, 1) || charge.reserve(4096, 4096, 1) {
		t.Fatal("charge did not reserve exactly once")
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() { defer wg.Done(); releaseScratchPoolCharge(charge) }()
	}
	wg.Wait()
	if bytes, items := budget.snapshot(); bytes != 0 || items != 0 {
		t.Fatalf("release accounting: bytes=%d items=%d", bytes, items)
	}
	if !charge.reserve(2048, 4096, 1) {
		t.Fatal("idle admission ticket cannot be reused")
	}
	charge.release()
}
