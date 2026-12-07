package admission

import (
	"testing"
	"time"
)

func TestWritePressurePerTenantObjectErrorThresholdAboveDefaultCap(t *testing.T) {
	p := NewWritePressure(BackpressureConfig{
		ObjectErrorThreshold: 0,
		ObjectErrorWindow:    time.Minute,
	})
	override := BackpressureConfig{
		ObjectErrorThreshold: 200,
		ObjectErrorWindow:    time.Minute,
	}
	// First evaluate with override so errorBuf grows to accommodate 200 entries.
	if reasons := p.ReasonsWithConfig("tenant-a", override); len(reasons) != 0 {
		t.Fatalf("expected no reasons initially, got %+v", reasons)
	}
	for i := 0; i < 200; i++ {
		p.RecordObjectOperation(time.Millisecond, ErrObjectStoreUnavailable)
	}
	reasons := p.ReasonsWithConfig("tenant-a", override)
	found := false
	for _, r := range reasons {
		if r.Code == "object_store_errors_high" {
			found = true
			if r.Current < 200 {
				t.Fatalf("current error count = %v, want >= 200", r.Current)
			}
		}
	}
	if !found {
		t.Fatalf("expected object_store_errors_high for threshold 200, got %+v", reasons)
	}
}
