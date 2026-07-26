package storage

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"go.opentelemetry.io/otel/codes"
)

func TestObjectOperationStatusClassifiesUnsupportedConditionalDelete(t *testing.T) {
	err := fmt.Errorf("%w: %w", ErrConflict, ErrConditionalDeleteUnsupported)
	if got := objectOperationStatus(err); got != "unsupported" {
		t.Fatalf("status = %q, want unsupported", got)
	}
}

type recordedObjectWrite struct {
	tenantID   string
	objectKind string
	status     string
}

type recordingObjectObserver struct {
	writes []recordedObjectWrite
}

func (o *recordingObjectObserver) RecordObjectStoreOperation(string, string, time.Duration) {}

func (o *recordingObjectObserver) RecordObjectStoreWrite(tenantID string, objectKind string, status string) {
	o.writes = append(o.writes, recordedObjectWrite{tenantID: tenantID, objectKind: objectKind, status: status})
}

func TestMeteredObjectStoreRecordsTenantObjectWrites(t *testing.T) {
	observer := &recordingObjectObserver{}
	store := NewMeteredObjectStore(NewMemoryStore(), nil, observer)
	ctx := context.Background()
	key := "test/tenants/tenant-a/commits/0001.parquet"

	if _, err := store.PutConditional(ctx, key, []byte("first"), PutCondition{IfNoneMatch: true}); err != nil {
		t.Fatalf("first put: %v", err)
	}
	if _, err := store.PutConditional(ctx, key, []byte("second"), PutCondition{IfNoneMatch: true}); err == nil {
		t.Fatal("second put unexpectedly succeeded")
	}
	if _, err := store.Get(ctx, key); err != nil {
		t.Fatalf("get: %v", err)
	}

	if len(observer.writes) != 2 {
		t.Fatalf("writes = %#v, want two put attempts", observer.writes)
	}
	if got := observer.writes[0]; got != (recordedObjectWrite{tenantID: "tenant-a", objectKind: "commit", status: "ok"}) {
		t.Fatalf("first write = %#v", got)
	}
	if got := observer.writes[1]; got != (recordedObjectWrite{tenantID: "tenant-a", objectKind: "commit", status: "conflict"}) {
		t.Fatalf("second write = %#v", got)
	}
}

func TestMeteredObjectStoreDoesNotMarkExpectedNotFoundAsError(t *testing.T) {
	recorder := installStorageSpanRecorder(t)
	store := NewMeteredObjectStore(NewMemoryStore(), nil, nil)

	_, _, err := store.GetWithMeta(
		withExpectedObjectNotFound(context.Background()),
		"test/tenants/tenant-a/control/tasks/_active/gc.parquet",
	)
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("get error = %v, want ErrNotFound", err)
	}
	span := requireStorageSpan(t, recorder.Ended(), "graphdb.object_store.get_with_meta")
	if span.Status().Code == codes.Error {
		t.Fatalf("expected not-found span status = %v, want non-error", span.Status().Code)
	}
	if len(span.Events()) != 0 {
		t.Fatalf("expected not-found span events = %#v, want none", span.Events())
	}
	assertStorageSpanAttribute(t, span, "graphdb.object.status", "not_found")
	assertStorageSpanAttribute(t, span, "graphdb.object.not_found_expected", true)
}

func TestMeteredObjectStoreKeepsUnexpectedNotFoundAsError(t *testing.T) {
	recorder := installStorageSpanRecorder(t)
	store := NewMeteredObjectStore(NewMemoryStore(), nil, nil)

	_, err := store.Get(context.Background(), "test/tenants/tenant-a/commits/0001.parquet")
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("get error = %v, want ErrNotFound", err)
	}
	span := requireStorageSpan(t, recorder.Ended(), "graphdb.object_store.get")
	if span.Status().Code != codes.Error {
		t.Fatalf("unexpected not-found span status = %v, want error", span.Status().Code)
	}
	if len(span.Events()) == 0 {
		t.Fatal("unexpected not-found span did not record an error event")
	}
	assertStorageSpanAttribute(t, span, "graphdb.object.status", "not_found")
}

func TestWriteBackpressureMissingOptionalObjectsDoNotCreateErrorSpans(t *testing.T) {
	recorder := installStorageSpanRecorder(t)
	objects := NewMeteredObjectStore(NewMemoryStore(), nil, nil)
	store := NewTenantStore(objects, "test")
	store.Backpressure = NewWritePressure(BackpressureConfig{})

	if err := store.CheckWriteBackpressure(context.Background(), "tenant-a"); err != nil {
		t.Fatalf("check write backpressure: %v", err)
	}
	notFoundSpans := 0
	for _, span := range recorder.Ended() {
		if span.Status().Code == codes.Error {
			t.Fatalf("span %q unexpectedly marked as error: %s", span.Name(), span.Status().Description)
		}
		if span.Name() != "graphdb.object_store.get" && span.Name() != "graphdb.object_store.get_with_meta" {
			continue
		}
		for _, item := range span.Attributes() {
			if string(item.Key) == "graphdb.object.status" && item.Value.AsString() == "not_found" {
				notFoundSpans++
				assertStorageSpanAttribute(t, span, "graphdb.object.not_found_expected", true)
				break
			}
		}
	}
	if notFoundSpans < 3 {
		t.Fatalf("expected not-found object spans = %d, want at least 3", notFoundSpans)
	}
}

func TestObjectKeyTenantAndKind(t *testing.T) {
	tests := []struct {
		key        string
		tenantID   string
		objectKind string
	}{
		{"test/tenants/tenant-a/manifest.parquet", "tenant-a", "manifest"},
		{"test/tenants/tenant-a/idempotency/commits/key.parquet", "tenant-a", "idempotency"},
		{"test/tenants/tenant-a/ingest/aws/batches/collector/batch.parquet", "tenant-a", "ingest_batch"},
		{"test/tenants/tenant-a/ingest/aws/collectors/collector.parquet", "tenant-a", "collector_status"},
		{"test/tenants/tenant-a/indexes/catalog.parquet", "tenant-a", "index"},
		{"test/control/tenant-purges/tenant-a.parquet", "tenant-a", "tenant_purge"},
		{"test/tenants/_registry.parquet", "", "tenant_registry"},
	}
	for _, test := range tests {
		if got := objectKeyTenant(test.key); got != test.tenantID {
			t.Errorf("objectKeyTenant(%q) = %q, want %q", test.key, got, test.tenantID)
		}
		if got := objectKeyKind(test.key); got != test.objectKind {
			t.Errorf("objectKeyKind(%q) = %q, want %q", test.key, got, test.objectKind)
		}
	}
}
