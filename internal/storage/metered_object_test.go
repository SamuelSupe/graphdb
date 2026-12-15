package storage

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"go.opentelemetry.io/otel/codes"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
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

type tracingFaultObjectStore struct {
	ObjectStore
	err error
}

func (s tracingFaultObjectStore) Get(context.Context, string) ([]byte, error) {
	return nil, s.err
}

func (s tracingFaultObjectStore) GetWithMeta(context.Context, string) ([]byte, ObjectMeta, error) {
	return nil, ObjectMeta{}, s.err
}

func (s tracingFaultObjectStore) Head(context.Context, string) (ObjectMeta, error) {
	return ObjectMeta{}, s.err
}

func (s tracingFaultObjectStore) DeleteConditional(context.Context, string, PutCondition) error {
	return s.err
}

type tracingOperationObserver struct {
	operations []string
	statuses   []string
}

func (o *tracingOperationObserver) RecordObjectStoreOperation(operation, status string, _ time.Duration) {
	o.operations = append(o.operations, operation)
	o.statuses = append(o.statuses, status)
}

func (*tracingOperationObserver) RecordObjectStoreWrite(string, string, string) {}

func TestMeteredExpectedNotFoundPreservesErrorsAndMetrics(t *testing.T) {
	for _, test := range []struct {
		name   string
		err    error
		status string
	}{
		{"wrapped_not_found", fmt.Errorf("lookup: %w", ErrNotFound), "not_found"},
		{"deadline", context.DeadlineExceeded, "error"},
		{"canceled", context.Canceled, "error"},
		{"permission", errors.New("permission denied"), "error"},
		{"conflict", ErrConflict, "conflict"},
	} {
		for _, operation := range []string{"head", "get", "get_with_meta", "delete_conditional"} {
			t.Run(test.name+"/"+operation, func(t *testing.T) {
				recorder := installStorageSpanRecorder(t)
				observer := &tracingOperationObserver{}
				objects := NewMeteredObjectStore(tracingFaultObjectStore{ObjectStore: NewMemoryStore(), err: test.err}, nil, observer)
				ctx := withExpectedObjectNotFound(context.Background())
				const key = "test/tenants/a/indexes/probe.parquet"
				var err error
				switch operation {
				case "head":
					_, err = objects.Head(ctx, key)
				case "get":
					_, err = objects.Get(ctx, key)
				case "get_with_meta":
					_, _, err = objects.GetWithMeta(ctx, key)
				case "delete_conditional":
					err = objects.DeleteConditional(ctx, key, PutCondition{IfMatch: "etag"})
				}
				if err != test.err {
					t.Fatalf("object error changed: got %v want %v", err, test.err)
				}
				span := requireStorageSpan(t, recorder.Ended(), "graphdb.object_store."+operation)
				wantError := test.status != "not_found"
				if (span.Status().Code == codes.Error) != wantError || (len(span.Events()) > 0) != wantError {
					t.Fatalf("status=%v events=%#v wantError=%v", span.Status(), span.Events(), wantError)
				}
				assertStorageSpanAttribute(t, span, "graphdb.object.status", test.status)
				assertStorageSpanAttribute(t, span, "graphdb.object.not_found_expected", true)
				if len(observer.operations) != 1 || observer.operations[0] != operation || observer.statuses[0] != test.status {
					t.Fatalf("metrics changed: operations=%v statuses=%v", observer.operations, observer.statuses)
				}
			})
		}
	}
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
			t.Fatalf("span %q unexpectedly marked as error: %s attributes=%v", span.Name(), span.Status().Description, span.Attributes())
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
	// Config and manifest remain optional probes; active tasks now live in the
	// task runtime and no longer require legacy object probes.
	if notFoundSpans < 2 {
		t.Fatalf("expected not-found object spans = %d, want at least 2", notFoundSpans)
	}
}

func TestRequiredMissingManifestStillCreatesErrorSpan(t *testing.T) {
	ctx := context.Background()
	objects := NewMemoryStore()
	store := NewTenantStore(NewMeteredObjectStore(objects, nil, nil), "test")
	// A version-zero tenant has no snapshot requiring a manifest.
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}},
	}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Compact(ctx, "tenant-a"); err != nil {
		t.Fatal(err)
	}
	if err := objects.Delete(ctx, store.manifestKey("tenant-a")); err != nil {
		t.Fatal(err)
	}
	recorder := installStorageSpanRecorder(t)
	_, _, err := store.getManifest(ctx, "tenant-a")
	if !errors.Is(err, errMissingGraphManifest) {
		t.Fatalf("missing manifest: %v", err)
	}
	span := requireStorageSpan(t, recorder.Ended(), "graphdb.storage.read_manifest")
	if span.Status().Code != codes.Error {
		t.Fatal("required manifest failure was hidden")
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
