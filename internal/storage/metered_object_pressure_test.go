package storage

import (
	"context"
	"testing"
	"time"

	"go.opentelemetry.io/otel/codes"
)

func TestLocalScanLatencyDoesNotCreateWriteBackpressure(t *testing.T) {
	files, err := OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	for _, backend := range []struct {
		name    string
		objects ObjectStore
		local   bool
	}{
		{"local", files, true},
		{"wrapped_local", &blockedGCListingStore{ObjectStore: files}, true},
		{"other", NewMemoryStore(), false},
	} {
		for _, operation := range []string{"list", "list_page", "read_file", "get", "put_conditional"} {
			t.Run(backend.name+"/"+operation, func(t *testing.T) {
				recorder := installStorageSpanRecorder(t)
				observer := &tracingOperationObserver{}
				pressure := NewWritePressure(BackpressureConfig{ObjectLatencyThreshold: time.Nanosecond, ObjectErrorThreshold: 1})
				metered := NewMeteredObjectStore(backend.objects, pressure, observer)
				_, done := metered.start(context.Background(), operation, "test/tenants/a/indexes/", -1)
				done(nil)
				skipLatency := backend.local && (operation == "list" || operation == "list_page" || operation == "read_file")
				reasons := pressure.ReasonsWithConfig("a", pressure.Config())
				if skipLatency && len(reasons) != 0 {
					t.Fatalf("scan/reader lifetime rejected writes: %+v", reasons)
				}
				if !skipLatency && (len(reasons) == 0 || reasons[0].Code != "object_store_latency_high") {
					t.Fatalf("ordinary I/O latency no longer applies backpressure: %+v", reasons)
				}
				span := requireStorageSpan(t, recorder.Ended(), "graphdb.object_store."+operation)
				assertStorageSpanAttribute(t, span, "graphdb.object.write_pressure_latency_sampled", !skipLatency)
				_, done = metered.start(context.Background(), operation, "test/tenants/a/indexes/", -1)
				done(ErrObjectStoreUnavailable)
				found := false
				for _, reason := range pressure.ReasonsWithConfig("a", pressure.Config()) {
					found = found || reason.Code == "object_store_errors_high"
				}
				if !found {
					t.Fatal("scan failure no longer applies error backpressure")
				}
				spans := recorder.Ended()
				if len(spans) != 2 || spans[1].Status().Code != codes.Error {
					t.Fatal("storage error disappeared from tracing")
				}
				if len(observer.statuses) != 2 || observer.statuses[0] != "ok" || observer.statuses[1] != "error" {
					t.Fatalf("object-operation metrics lost: %+v", observer.statuses)
				}
			})
		}
	}
}
