package storage

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

type maintenancePhaseRecorder struct {
	mu     sync.Mutex
	phases map[string]int
}

func (*maintenancePhaseRecorder) RecordManifestCASConflict(string)      {}
func (*maintenancePhaseRecorder) RecordCommitTail(string, int)          {}
func (*maintenancePhaseRecorder) RecordMaintenanceMemory(string, int64) {}
func (r *maintenancePhaseRecorder) RecordMaintenancePhase(phase string, _ time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.phases == nil {
		r.phases = make(map[string]int)
	}
	r.phases[phase]++
}

func TestMaintenanceBuildCapacityAndCancellation(t *testing.T) {
	for _, tc := range []struct {
		name             string
		configured, want int
	}{{"default", 0, 4}, {"configured", 2, 2}} {
		t.Run(tc.name, func(t *testing.T) {
			files, err := OpenFileStore(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			defer files.Close()
			store := NewTenantStoreWithOptions(files, "test", TenantStoreOptions{MaxMaintenanceBytes: 100, MaxMaintenanceBuildConcurrent: tc.configured})
			observer := &maintenancePhaseRecorder{}
			store.SetObservers(observer, nil)
			ctx := context.Background()
			var releases []func()
			for range tc.want {
				admitCtx, cancel := context.WithTimeout(ctx, time.Second)
				_, release, err := store.admitMaintenance(admitCtx, 1)
				cancel()
				if err != nil {
					t.Fatalf("configured capacity was not usable: %v", err)
				}
				defer release()
				releases = append(releases, release)
			}
			waitCtx, cancel := context.WithTimeout(ctx, 30*time.Millisecond)
			_, _, err = store.admitMaintenance(waitCtx, 1)
			cancel()
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("build exceeded configured concurrency: %v", err)
			}
			queued := store.reserveIndexMemory(1)
			if queued == nil {
				t.Fatal("memory should remain available while build slots are full")
			}
			defer queued.release()
			waitCtx, cancel = context.WithTimeout(ctx, 30*time.Millisecond)
			_, err = queued.activate(waitCtx)
			cancel()
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("queued indexes exceeded shared build capacity: %v", err)
			}
			queued.release()
			for _, release := range releases {
				release()
			}
			// Both cancellation paths must return their memory; a full-budget
			// queued build can now activate and drain without deadlock.
			all := store.reserveIndexMemory(100)
			if all == nil {
				t.Fatal("canceled build leaked memory reservation")
			}
			defer all.release()
			waitCtx, cancel = context.WithTimeout(ctx, time.Second)
			_, err = all.activate(waitCtx)
			cancel()
			if err != nil {
				t.Fatalf("released build slot was not reusable: %v", err)
			}
			all.release()
			observer.mu.Lock()
			defer observer.mu.Unlock()
			for _, phase := range []string{"memory_wait", "memory_budget_wait", "build_slot_wait"} {
				if observer.phases[phase] == 0 {
					t.Errorf("missing maintenance phase %q", phase)
				}
			}
		})
	}
}
