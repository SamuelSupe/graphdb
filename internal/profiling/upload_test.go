package profiling

import "testing"

func TestUploadObserverCountsBatchesNotAttempts(t *testing.T) {
	for _, tt := range []struct {
		name          string
		first, second []string
	}{
		{"success", []string{"upload_success"}, []string{"upload_success"}},
		{"retry then success", []string{"upload_retry", "upload_success"}, []string{"upload_retry", "upload_retry"}},
		{"exhaust retries", []string{"upload_retry", "upload_retry"}, []string{"upload_retry", "upload_retry"}},
		{"terminal errors", []string{"upload_error"}, []string{"upload_retry", "upload_error"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			o := newUploadObserver(&testLogger{})
			for batch, events := range [][]string{tt.first, tt.second} {
				for i, event := range events {
					_ = o.Count("datadog.profiling.go."+event, 1, nil, 1)
					wantDone := batch == 1 && i == len(events)-1
					select {
					case <-o.done:
						if !wantDone {
							t.Fatalf("finished early at batch %d event %s", batch, event)
						}
					default:
						if wantDone {
							t.Fatal("did not finish after two batches")
						}
					}
				}
			}
			// Extra callbacks during shutdown must not close the channel twice.
			_ = o.Count("datadog.profiling.go.upload_success", 1, nil, 1)
			if o.completed != 2 {
				t.Fatalf("completed = %d", o.completed)
			}
		})
	}
}
