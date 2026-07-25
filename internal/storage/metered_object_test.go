package storage

import (
	"context"
	"fmt"
	"testing"
	"time"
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
