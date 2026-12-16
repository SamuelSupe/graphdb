package storage

import (
	"errors"
	"strings"
	"testing"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

func TestUpgrade282ResumesOnlyOriginalArchive(t *testing.T) {
	ctx := t.Context()
	const id = "new-tenant"
	src := NewTenantStore(NewMemoryStore(), "legacy")
	if _, err := src.CreateTenant(ctx, id, TenantCreateOptions{Name: "example", Labels: map[string]string{"region": "west"}}); err != nil {
		t.Fatal(err)
	}
	change := graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:old", Kind: "host"}}}
	opts := CommitOptions{IdempotencyKey: "retained"}
	if _, err := src.Commit(ctx, id, change, opts); err != nil {
		t.Fatal(err)
	}
	if _, err := src.Commit(ctx, id, graph.Mutations{DeleteEntities: []string{"host:old"}, UpsertEntities: []graph.Entity{{ID: "host:new", Kind: "host"}}}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	plan, err := PrepareUpgrade282(ctx, src.Objects, src.Prefix, id, strings.Repeat("a", 64))
	if err != nil {
		t.Fatal(err)
	}
	for _, step := range []string{"snapshot", "manifest", "receipt", "indexes", "registry"} {
		t.Run(step, func(t *testing.T) {
			base := &round5FailPutStore{ObjectStore: NewMemoryStore()}
			dst := NewTenantStore(base, "destination")
			dry, err := plan.Run(ctx, dst, false)
			if err != nil || !dry.DryRun || dry.CommitReceipts != 1 {
				t.Fatalf("dry run: %+v %v", dry, err)
			}
			if keys, err := base.List(ctx, ""); err != nil || len(keys) != 0 {
				t.Fatalf("dry run wrote objects: %v %v", keys, err)
			}
			base.setFailKey(map[string]string{
				"snapshot": dst.snapshotKey(id, 2), "manifest": dst.manifestKey(id),
				"receipt": dst.commitIdempotencyKey(id, opts.IdempotencyKey),
				"indexes": dst.indexCatalogKey(id), "registry": dst.tenantRegistryKey(),
			}[step])
			if _, err := plan.Run(ctx, dst, true); err == nil {
				t.Fatal("interrupted migration succeeded")
			}
			base.setFailKey("")
			dst.ReleaseHeldWriterLeases(ctx)
			cold := NewTenantStore(base, dst.Prefix)
			if err := cold.EnsureTenantWritable(ctx, id); !errors.Is(err, ErrTenantInitializing) {
				t.Fatalf("interrupted tenant became writable: %v", err)
			}
			other := *plan
			other.report.ArchiveSHA256 = strings.Repeat("b", 64)
			if _, err := other.Run(ctx, cold, true); !errors.Is(err, ErrConflict) {
				t.Fatalf("other archive: %v", err)
			}
			report, err := plan.Run(ctx, cold, true)
			if err != nil || !report.Resumed || report.Status != "migrated" {
				t.Fatalf("resume: %+v %v", report, err)
			}
			if replay, err := cold.CommitWithReport(ctx, id, change, opts); err != nil || !replay.IdempotentReplay || replay.Version != 1 {
				t.Fatalf("replay %+v: %v", replay, err)
			}
			if m, err := cold.CurrentManifest(ctx, id); err != nil || m.Version != 2 {
				t.Fatalf("head version %d: %v", m.Version, err)
			}
			if _, err := plan.Run(ctx, cold, true); err != nil {
				t.Fatalf("verify completed migration: %v", err)
			}
			if err := base.Delete(ctx, cold.commitIdempotencyKey(id, opts.IdempotencyKey)); err != nil {
				t.Fatal(err)
			}
			if _, err := plan.Run(ctx, cold, true); !errors.Is(err, ErrNotFound) {
				t.Fatalf("missing receipt in published tenant: %v", err)
			}
		})
	}
}

func TestUpgrade282RejectsInvalidReceiptAndPreservesDisabled(t *testing.T) {
	ctx := t.Context()
	const id = "disabled"
	src := NewTenantStore(NewMemoryStore(), "legacy")
	if _, err := src.CreateTenant(ctx, id, TenantCreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := src.SetTenantStatus(ctx, id, TenantStatusDisabled); err != nil {
		t.Fatal(err)
	}
	prepare := func() (*Upgrade282Plan, error) {
		return PrepareUpgrade282(ctx, src.Objects, src.Prefix, id, strings.Repeat("1", 64))
	}
	plan, err := prepare()
	if err != nil {
		t.Fatal(err)
	}
	dst := NewTenantStore(NewMemoryStore(), "target")
	if _, err := plan.Run(ctx, dst, true); err != nil {
		t.Fatal(err)
	}
	if err := dst.EnsureTenantWritable(ctx, id); !errors.Is(err, ErrTenantDisabled) {
		t.Fatalf("disabled tenant: %v", err)
	}
	key := src.commitIdempotencyKey(id, "pending")
	for _, status := range []string{directCommitStatusPending, directCommitStatusPrepared, directCommitStatusCommitted} {
		record := DirectCommitRecord{TenantID: id, Status: status, Request: DirectCommitRequest{IdempotencyKey: "pending"}, Result: CommitResult{Manifest: Manifest{TenantID: id}}}
		if status == directCommitStatusCommitted {
			record.Result.Version = 2
		}
		data, err := marshalParquetDirectCommitRecord(ctx, record)
		if err != nil {
			t.Fatal(err)
		}
		if err := src.Objects.Put(ctx, key, data); err != nil {
			t.Fatal(err)
		}
		if _, err := prepare(); err == nil {
			t.Fatalf("accepted %s receipt without a matching head", status)
		}
	}
}

func TestUpgrade282KeepsOwnerScopedAttemptFailures(t *testing.T) {
	ctx := t.Context()
	const id = "example"
	src := NewTenantStore(NewMemoryStore(), "source")
	if _, err := src.CreateTenant(ctx, id, TenantCreateOptions{}); err != nil {
		t.Fatal(err)
	}
	req := ingestEntityRequest("conflict", "host:one")
	result := IngestResult{BatchID: req.BatchID, Failed: 1, ErrorCode: IngestErrorIdempotencyConflict}
	now := mutationTime(ctx)
	if err := src.PersistIngestAttemptFailure(ctx, "writer/1", id, req, result, now, now); err != nil {
		t.Fatal(err)
	}
	plan, err := PrepareUpgrade282(ctx, src.Objects, src.Prefix, id, strings.Repeat("a", 64))
	if err != nil {
		t.Fatal(err)
	}
	dst := NewTenantStore(NewMemoryStore(), "target")
	if _, err := plan.Run(ctx, dst, true); err != nil {
		t.Fatal(err)
	}
	failed, err := dst.GetIngestAttemptFailure(ctx, "writer/1", id, req.Source, req.CollectorID, req.BatchID)
	if err != nil || failed.Result.ErrorCode != result.ErrorCode {
		t.Fatalf("failure status: %+v %v", failed.Result, err)
	}
}

func TestUpgrade282SkipsOnlyCompletedPurgesWithoutData(t *testing.T) {
	ctx := t.Context()
	const id = "purged"
	src := NewTenantStore(NewMemoryStore(), "source")
	if _, err := src.CreateTenant(ctx, id, TenantCreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := src.PurgeTenant(ctx, id, true); err != nil {
		t.Fatal(err)
	}
	prepare := func() (*Upgrade282Plan, error) {
		return PrepareUpgrade282(ctx, src.Objects, src.Prefix, id, strings.Repeat("a", 64))
	}
	plan, err := prepare()
	if err != nil {
		t.Fatal(err)
	}
	dst := NewTenantStore(NewMemoryStore(), "target")
	if report, err := plan.Run(ctx, dst, true); err != nil || report.Status != "skipped_purged" {
		t.Fatalf("purge: %+v %v", report, err)
	}
	if keys, err := dst.Objects.List(ctx, ""); err != nil || len(keys) != 0 {
		t.Fatalf("purge recreated data: %v %v", keys, err)
	}
	if err := src.Objects.Put(ctx, src.manifestKey(id), []byte("residual")); err != nil {
		t.Fatal(err)
	}
	if _, err := prepare(); !errors.Is(err, ErrTenantDeleted) {
		t.Fatalf("residual data: %v", err)
	}
}
