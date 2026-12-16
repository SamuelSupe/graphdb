package storage

import (
	"context"
	"encoding/hex"
	"fmt"
	"net/url"
	"strings"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

// Upgrade282Plan holds the frozen logical head, not the old writer's manifest.
// The caller must keep the verified, read-only archive open through Run.
type Upgrade282Plan struct {
	source   *TenantStore
	snapshot graph.Snapshot
	metadata TenantMetadata
	controls []string
	report   Upgrade282Report
}

type Upgrade282Report struct {
	TenantID           string `json:"tenant_id"`
	ArchiveSHA256      string `json:"archive_sha256"`
	Version            int64  `json:"version"`
	DataHash           string `json:"data_hash"`
	Entities           int    `json:"entities"`
	Edges              int    `json:"edges"`
	CommitReceipts     int    `json:"commit_receipts"`
	BatchReceipts      int    `json:"batch_receipts"`
	IdempotencyAliases int    `json:"idempotency_aliases"`
	Collectors         int    `json:"collectors"`
	AttemptFailures    int    `json:"attempt_failures"`
	DeadLetters        int    `json:"dead_letters"`
	Queries            int    `json:"queries"`
	IndexDefinitions   int    `json:"index_definitions"`
	DryRun             bool   `json:"dry_run"`
	Resumed            bool   `json:"resumed"`
	Status             string `json:"status"`
}

// PrepareUpgrade282 decodes the v2.8.2 graph and every retained receipt before
// any target writes. Old tasks, lease state, WAL and derived indexes never cross.
func PrepareUpgrade282(ctx context.Context, objects ObjectStore, prefix, tenant, digest string) (*Upgrade282Plan, error) {
	if err := ValidateTenantID(tenant); err != nil {
		return nil, err
	}
	if b, err := hex.DecodeString(digest); err != nil || len(b) != 32 {
		return nil, fmt.Errorf("invalid archive SHA-256")
	}
	s := NewTenantStore(objects, prefix)
	s.tenantMetadataStaging = true
	tombstone, found, _, err := s.getTenantPurgeTombstone(ctx, tenant)
	if err != nil {
		return nil, err
	}
	if phase, _ := tenantPurgeState(tombstone, found); phase != tenantPurgePhaseCleared {
		// A completed purge permanently leaves a marker outside the tenant.
		// Never resurrect its data, even when a backup contains stale files.
		if phase == tenantPurgePhaseComplete {
			items, err := objects.List(ctx, s.tenantObjectPrefix(tenant))
			if err != nil {
				return nil, err
			}
			if len(items) == 0 {
				return &Upgrade282Plan{report: Upgrade282Report{TenantID: tenant, ArchiveSHA256: digest, Status: "skipped_purged"}}, nil
			}
		}
		return nil, ErrTenantDeleted
	}
	if err := s.validateTenantMigrationMetadata(ctx, tenant); err != nil {
		return nil, err
	}
	m, meta, err := s.getManifest(ctx, tenant)
	if err != nil {
		return nil, err
	}
	if !meta.Exists {
		return nil, fmt.Errorf("missing source manifest for %q", tenant)
	}
	loaded, err := s.loadManifestGraph(ctx, tenant, m, meta)
	if err != nil {
		return nil, fmt.Errorf("load v2.8.2 graph: %w", err)
	}
	record, _, err := s.tenantBackupRecordFromLocalState(ctx, tenant, loaded)
	if err != nil {
		return nil, err
	}
	if record.Metadata.Status != TenantStatusActive && record.Metadata.Status != TenantStatusDisabled {
		return nil, fmt.Errorf("cannot upgrade tenant in state %q", record.Metadata.Status)
	}
	hash, err := loaded.Graph.ContentHash()
	if err != nil {
		return nil, err
	}
	definitions, err := s.ListIndexDefinitions(ctx, tenant)
	if err != nil {
		return nil, err
	}
	p := &Upgrade282Plan{
		source: s, snapshot: record.Snapshot, metadata: record.Metadata,
		report: Upgrade282Report{
			TenantID: tenant, ArchiveSHA256: digest, Version: m.Version, DataHash: hash,
			Entities: len(record.Snapshot.Entities), Edges: len(record.Snapshot.Edges),
			IndexDefinitions: len(definitions),
		},
	}
	root := s.tenantObjectPrefix(tenant)
	err = scanObjectPrefix(ctx, objects, root, func(page []ObjectInfo) error {
		for _, item := range page {
			rel, ok := strings.CutPrefix(item.Key, root)
			if !ok {
				return fmt.Errorf("unexpected archive key %q", item.Key)
			}
			keep, err := p.checkControl(ctx, item.Key, rel)
			if err != nil {
				return fmt.Errorf("v2.8.2 object %q: %w", rel, err)
			}
			if keep {
				p.controls = append(p.controls, rel)
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return p, nil
}

func (p *Upgrade282Plan) checkControl(ctx context.Context, key, rel string) (bool, error) {
	s, r := p.source, &p.report
	id := r.TenantID
	switch key {
	case s.tenantMetadataPendingKey(id):
		return false, fmt.Errorf("finish tenant metadata recovery on v2.8.2 first")
	case s.indexDefinitionsKey(id), s.tenantConfigKey(id), s.sourcePolicyKey(id), s.relationSchemaCatalogKey(id):
		// Validated by the same typed readers used during normal operation.
		return true, nil
	}
	parts := strings.Split(rel, "/")
	switch parts[0] {
	case "tasks":
		if len(parts) != 2 || !strings.HasSuffix(rel, ".parquet") {
			return false, nil
		}
	case "queries", "idempotency":
	case "ingest":
		if len(parts) < 3 {
			return false, fmt.Errorf("invalid ingest object")
		}
		switch parts[2] {
		case "collectors", "batches", "idempotency", "deadletters", "attempt-failures":
		default:
			return false, nil
		}
	default:
		return false, nil
	}
	data, err := s.Objects.Get(ctx, key)
	if err != nil {
		return false, err
	}
	switch parts[0] {
	case "tasks":
		task, err := decodeParquetTask(ctx, data)
		if err != nil {
			return false, err
		}
		if task.Status == TaskStatusQueued || task.Status == TaskStatusRunning {
			return false, fmt.Errorf("drain %s task %q before backup", task.Status, task.ID)
		}
		return false, nil
	case "queries":
		q, err := decodeParquetSavedQuery(ctx, data)
		if err != nil {
			return false, err
		}
		if q.TenantID != id || q.Name == "" || s.savedQueryKey(id, q.Name) != key {
			return false, fmt.Errorf("saved query identity mismatch")
		}
		r.Queries++
	case "idempotency":
		c, err := decodeParquetDirectCommitRecord(ctx, data)
		if err != nil {
			return false, err
		}
		if c.TenantID != id || c.Request.IdempotencyKey == "" || key != s.commitIdempotencyKey(id, c.Request.IdempotencyKey) || c.Result.Version < 0 || c.Result.Version > r.Version {
			return false, fmt.Errorf("commit receipt identity or version mismatch")
		}
		if directCommitRecordStatus(c) != directCommitStatusCommitted {
			return false, fmt.Errorf("resolve %s commit on v2.8.2 before backup", c.Status)
		}
		r.CommitReceipts++
	case "ingest":
		return true, p.checkIngest(ctx, key, parts, data)
	}
	return true, nil
}

func (p *Upgrade282Plan) checkIngest(ctx context.Context, key string, parts []string, data []byte) error {
	s, r := p.source, &p.report
	id := r.TenantID
	kind := parts[2]
	switch kind {
	case "attempt-failures":
		if len(parts) != 6 {
			return fmt.Errorf("invalid attempt failure key")
		}
		owner, err := url.PathUnescape(parts[3])
		if err != nil {
			return err
		}
		b, err := decodeParquetIngestRecord(ctx, data)
		if err != nil {
			return err
		}
		req := b.Request
		if key != s.ingestAttemptFailureKey(id, owner, req.Source, req.CollectorID, req.BatchID) || b.FinishedAt.IsZero() {
			return fmt.Errorf("attempt failure identity mismatch")
		}
		if err := validateIngestAttempt(b, id, req.Source, req.CollectorID, req.BatchID, false); err != nil {
			return err
		}
		r.AttemptFailures++
	case "collectors":
		c, err := decodeParquetCollectorStatus(ctx, data)
		if err != nil {
			return err
		}
		if c.TenantID != id || s.collectorStatusKey(id, c.Source, c.CollectorID) != key || c.LastVersion < 0 || c.LastVersion > r.Version {
			return fmt.Errorf("collector identity or version mismatch")
		}
		r.Collectors++
	case "deadletters":
		d, err := decodeParquetDeadLetter(ctx, data)
		if err != nil {
			return err
		}
		if d.TenantID != id || s.deadLetterKey(id, d.Source, d.ID) != key {
			return fmt.Errorf("dead letter identity mismatch")
		}
		r.DeadLetters++
	default:
		b, err := decodeParquetIngestRecord(ctx, data)
		if err != nil {
			return err
		}
		req := b.Request
		if b.TenantID != id || b.Result.Version < 0 || b.Result.Version > r.Version || b.FinishedAt.IsZero() || b.Result.BatchID == "" || b.ReplicatedReceipt != nil {
			return fmt.Errorf("invalid or nonterminal batch receipt")
		}
		if err := ValidateIngestStorageIdentifiers(req); err != nil {
			return err
		}
		if kind == "batches" {
			if key != s.ingestBatchKey(id, req.Source, req.CollectorID, b.Result.BatchID) && key != s.legacyIngestBatchKey(id, req.Source, b.Result.BatchID) {
				return fmt.Errorf("batch identity mismatch")
			}
			r.BatchReceipts++
		} else {
			if req.IdempotencyKey == "" || (key != s.ingestIdempotencyKey(id, req.Source, req.CollectorID, req.IdempotencyKey) && key != s.legacyIngestIdempotencyKey(id, req.Source, req.IdempotencyKey)) {
				return fmt.Errorf("idempotency alias mismatch")
			}
			r.IdempotencyAliases++
		}
	}
	return nil
}
