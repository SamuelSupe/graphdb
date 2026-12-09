package storage

import (
	"context"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/storage/parquetio"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
)

func TestRound4TaskOwnerStoppedRespectsSharedObjectStoreRemoteOwner(t *testing.T) {
	mem := NewMemoryStore()
	nodeB := NewTenantStoreWithOptions(mem, "test", TenantStoreOptions{InstanceID: "node-b"})
	defer nodeB.ShutdownTasks(context.Background())

	remoteTask := Task{
		TenantID:  "tenant-a",
		ID:        "task-remote",
		Type:      TaskTypeTenantBackup,
		Status:    TaskStatusRunning,
		OwnerID:   "node-a",
		UpdatedAt: time.Now().UTC(),
	}
	if nodeB.taskOwnerStopped(remoteTask) {
		t.Fatal("shared object store node-b erroneously marked node-a's active task as stopped")
	}
	staleRemoteTask := remoteTask
	staleRemoteTask.UpdatedAt = time.Now().UTC().Add(-time.Hour)
	if !nodeB.taskOwnerStopped(staleRemoteTask) {
		t.Fatal("node-b failed to recover truly stale crashed remote task")
	}

	ownDeadTask := remoteTask
	ownDeadTask.OwnerID = "node-b"
	if !nodeB.taskOwnerStopped(ownDeadTask) {
		t.Fatal("node-b failed to detect its own dead task")
	}
}

func TestRound4ParquetColumnBoundsCheck(t *testing.T) {
	schema := arrow.NewSchema([]arrow.Field{{Name: "a", Type: arrow.BinaryTypes.String}}, nil)
	builder := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	defer builder.Release()
	builder.Field(0).(*array.StringBuilder).Append("hello")
	rec := builder.NewRecordBatch()
	defer rec.Release()

	if _, err := parquetio.StringColumn(rec, 1, "missing"); err == nil {
		t.Fatal("expected out-of-range error from StringColumn")
	}
	if _, err := parquetio.Int64Column(rec, -1, "neg"); err == nil {
		t.Fatal("expected out-of-range error from Int64Column")
	}
	if _, err := parquetio.BoolColumn(rec, 5, "missing"); err == nil {
		t.Fatal("expected out-of-range error from BoolColumn")
	}
	if _, err := parquetio.Float64Column(rec, 2, "missing"); err == nil {
		t.Fatal("expected out-of-range error from Float64Column")
	}
}
