package storage

import (
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
)

func TestIndexCandidateGCLowerVersionRestoreRetiresOldSchedulingState(t *testing.T) {
	ctx, store, _, _ := indexCandidateFixture(t)
	backupKey := seedLocalRestoreBackup(t, store) // Source backup is version 1.
	for _, timestamp := range []float64{2, 3, 4} {
		indexCandidateHeartbeat(t, ctx, store, timestamp)
	}
	q := &store.indexGCCandidates
	var old indexGCCandidate
	for _, candidate := range q.batchAt("tenant-a", 128, time.Now()) {
		if version, ok := store.parquetVersionFromKey("tenant-a", candidate.key); ok && version > 1 {
			old = candidate
			break
		}
	}
	if old.key == "" {
		t.Fatal("fixture did not produce a candidate newer than the backup")
	}
	if _, err := store.Commit(ctx, "tenant-b", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:other", Kind: "host"}}}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	q.add("tenant-b", "unrelated-tenant-hint")
	otherPending, _ := q.stats("tenant-b")
	restore, err := store.StartTask(ctx, "tenant-a", TaskTypeTenantRestore, map[string]any{
		"backup_key": backupKey, "overwrite": true, "required_source_tenant": "source",
	})
	if err != nil {
		t.Fatal(err)
	}
	restore = waitForLocalRestoreTask(t, store, "tenant-a", restore.ID)
	if restore.Status != TaskStatusSucceeded {
		t.Fatalf("restore failed: %+v", restore)
	}
	if state := q.workState("tenant-a", time.Now()); state.Pending != 0 || state.Ready || !state.NextRetryAt.IsZero() {
		t.Fatalf("restore retained scheduling state for replaced files: %+v", state)
	}
	if pending, _ := q.stats("tenant-b"); pending != otherPending {
		t.Fatalf("restore changed another tenant's candidates: got %d, want %d", pending, otherPending)
	}
	loaded, manifest, err := store.Load(ctx, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := loaded.GetEntity("host:original"); !ok || manifest.Version != 1 {
		t.Fatalf("restored data/version changed: version=%d original=%t", manifest.Version, ok)
	}
	other, _, err := store.Load(ctx, "tenant-b")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := other.GetEntity("host:other"); !ok {
		t.Fatal("restore changed another tenant's data")
	}
	// An old worker completion cannot acknowledge a newly-created hint with
	// the same physical key. Its former v4 high-water mark must not make the
	// future-version key immediately eligible against the restored v1 root.
	q.add("tenant-a", old.key)
	q.finish("tenant-a", old, true)
	if pending, _ := q.stats("tenant-a"); pending != 1 {
		t.Fatalf("stale completion removed a recreated hint: pending=%d", pending)
	}
	report, err := store.RunIndexCandidateGC(ctx, "tenant-a", GCOptions{MaxDeletes: 128})
	if err != nil || report.Pending != 1 || report.Ready || report.NextRetryAt.IsZero() || report.Checkpoint.Deleted != 0 {
		t.Fatalf("pre-restore version watermark caused immediate retries: report=%+v err=%v", report, err)
	}
	loaded, _, err = store.Load(ctx, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := loaded.GetEntity("host:original"); !ok {
		t.Fatal("candidate revalidation damaged restored data")
	}
}
