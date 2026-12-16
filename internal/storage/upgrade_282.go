package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"reflect"

	"golang.org/x/sync/errgroup"
)

const upgrade282Operation = "upgrade-2.8"

// Run targets an offline 3.x tenant. The archive digest binds an incomplete
// initialization to its original input, even if another backup has the same
// graph version. Completed tenants are only reverified, never rewritten.
func (p *Upgrade282Plan) Run(ctx context.Context, dst *TenantStore, apply bool) (Upgrade282Report, error) {
	r := p.report
	r.DryRun = !apply
	id := r.TenantID
	state, err := p.destination(ctx, dst)
	if err != nil {
		return r, err
	}
	if r.Status == "skipped_purged" {
		return r, nil
	}
	if state == "complete" {
		if err := p.verify(ctx, dst); err != nil {
			return r, err
		}
		r.Status = "already_migrated"
		return r, nil
	}
	r.Resumed = state == "resume"
	if !apply {
		r.Status = "ready"
		return r, nil
	}

	defer dst.pinWriterLease(id)()
	defer dst.deleteWriteCache(id)
	ctx, err = dst.acquireAndBindWriterFence(ctx, id)
	if err != nil {
		return r, err
	}
	ctx = dst.initializingTenant(ctx, id)
	// Recheck after fencing so even a concurrent first create cannot be replaced.
	if current, err := p.destination(ctx, dst); err != nil {
		return r, err
	} else if current != state {
		return r, fmt.Errorf("%w: destination changed during admission", ErrConflict)
	}
	pending := initializingMetadata(p.metadata, upgrade282Operation)
	pending.InitializationHash = r.ArchiveSHA256
	if !r.Resumed {
		if _, err := dst.putTenantMetadataWithMeta(ctx, id, pending, ObjectMeta{}); err != nil {
			return r, err
		}
	}
	if err := p.stage(ctx, dst); err != nil {
		return r, err
	}
	if err := p.verify(ctx, dst); err != nil {
		return r, err
	}
	if err := dst.ensureUpgradeObject(ctx, id, p.markerKey(dst), []byte(r.ArchiveSHA256)); err != nil {
		return r, err
	}
	if err := dst.addTenantToRegistry(ctx, id); err != nil {
		return r, err
	}
	current, ok, meta, err := dst.getTenantMetadataWithMetaFresh(ctx, id)
	if err != nil {
		return r, err
	}
	if !ok || !reflect.DeepEqual(current, pending) || meta.ETag == "" {
		return r, fmt.Errorf("%w: destination initialization changed", ErrConflict)
	}
	// Activation is the last write. Keep disabled tenants disabled.
	if _, err := dst.putTenantMetadataWithMeta(ctx, id, p.metadata, meta); err != nil {
		return r, err
	}
	r.Status = "migrated"
	return r, nil
}

func (p *Upgrade282Plan) markerKey(dst *TenantStore) string {
	return dst.tenantObjectPrefix(p.report.TenantID) + "control/upgrade-2.8.sha256"
}

func (p *Upgrade282Plan) destination(ctx context.Context, dst *TenantStore) (string, error) {
	id := p.report.TenantID
	if purged, err := dst.tenantPurgeTombstoneExists(ctx, id); err != nil {
		return "", err
	} else if purged {
		return "", ErrTenantDeleted
	}
	meta, exists, _, err := dst.getTenantMetadataWithMetaFresh(ctx, id)
	if err != nil {
		return "", err
	}
	if !exists {
		found, err := dst.tenantResidualObjectsExist(ctx, id)
		if err != nil {
			return "", err
		}
		if !found {
			return "new", nil
		}
	} else if meta.Status == TenantStatusInitializing {
		if meta.InitializationOperation == upgrade282Operation && meta.InitializationHash == p.report.ArchiveSHA256 {
			return "resume", nil
		}
	} else if reflect.DeepEqual(meta, p.metadata) {
		marker, err := dst.Objects.Get(ctx, p.markerKey(dst))
		if err == nil && string(marker) == p.report.ArchiveSHA256 {
			return "complete", nil
		}
		if err != nil && !errors.Is(err, ErrNotFound) {
			return "", err
		}
	}
	return "", fmt.Errorf("%w: tenant %q already exists or belongs to another archive", ErrConflict, id)
}

func (p *Upgrade282Plan) stage(ctx context.Context, dst *TenantStore) error {
	id := p.report.TenantID
	m, meta, err := dst.readManifest(ctx, id, true)
	if err != nil {
		return err
	}
	if !meta.Exists {
		m, err = dst.stageRestoreSnapshot(ctx, id, p.snapshot, p.report.DataHash)
		if err != nil {
			return err
		}
		if err := dst.putManifest(ctx, id, m, meta); err != nil {
			return err
		}
	} else if m.Version != p.report.Version || m.DataHash != p.report.DataHash {
		return fmt.Errorf("%w: destination head changed during upgrade", ErrConflict)
	}
	if err := p.transferControls(ctx, dst, true); err != nil {
		return err
	}
	_, err = dst.rebuildIndexesWithView(ctx, id)
	return err
}

func (s *TenantStore) ensureUpgradeObject(ctx context.Context, id, key string, want []byte) error {
	data, err := s.Objects.Get(ctx, key)
	if errors.Is(err, ErrNotFound) {
		_, err = s.putTenantConditional(ctx, id, key, want, PutCondition{IfNoneMatch: true})
		return err
	}
	if err != nil {
		return err
	}
	if !bytes.Equal(data, want) {
		return fmt.Errorf("%w: unexpected contents at %q", ErrConflict, key)
	}
	return nil
}

func (p *Upgrade282Plan) verify(ctx context.Context, dst *TenantStore) error {
	id := p.report.TenantID
	// Avoid validating against the in-process writer's graph or object cache.
	cold := NewTenantStore(unwrapWriterObjectCache(dst.Objects), dst.Prefix)
	cold.tenantMetadataStaging = true
	m, meta, err := cold.getManifest(ctx, id)
	if err != nil {
		return err
	}
	if !meta.Exists || m.Version != p.report.Version || m.DataHash != p.report.DataHash {
		return fmt.Errorf("%w: destination head differs from archive", ErrConflict)
	}
	loaded, err := cold.loadManifestGraph(ctx, id, m, meta)
	if err != nil {
		return err
	}
	hash, err := loaded.Graph.ContentHash()
	if err != nil {
		return err
	}
	if hash != p.report.DataHash {
		return fmt.Errorf("restored graph hash mismatch")
	}
	if err := p.transferControls(ctx, cold, false); err != nil {
		return err
	}
	return restoreIntegrityError(cold.restoreIntegrityReport(ctx, id))
}

// Control records carry tenant IDs but no paths that the destination needs
// to follow. Write them once and read them back independently before activation.
func (p *Upgrade282Plan) transferControls(ctx context.Context, dst *TenantStore, install bool) error {
	id := p.report.TenantID
	from, to := p.source.tenantObjectPrefix(id), dst.tenantObjectPrefix(id)
	g, transferCtx := errgroup.WithContext(ctx)
	g.SetLimit(tenantMigrationCopyConcurrency)
	for _, rel := range p.controls {
		if transferCtx.Err() != nil {
			break
		}
		g.Go(func() error {
			want, err := p.source.Objects.Get(transferCtx, from+rel)
			if err != nil {
				return err
			}
			if install {
				if err := dst.ensureUpgradeObject(transferCtx, id, to+rel, want); err != nil {
					return fmt.Errorf("migrate %q: %w", rel, err)
				}
				return nil
			}
			got, err := dst.Objects.Get(transferCtx, to+rel)
			if err != nil {
				return fmt.Errorf("verify %q: %w", rel, err)
			}
			if !bytes.Equal(got, want) {
				return fmt.Errorf("%w: restored object %q differs from archive", ErrConflict, rel)
			}
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return err
	}
	return ctx.Err()
}
