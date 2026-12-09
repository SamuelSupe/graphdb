package storage

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
)

// ValidateTenantMigrationSource cold-loads the published graph and relation
// schemas, including required objects and the current graph digest. It also
// requires valid management metadata and validates the remaining tenant controls
// and encodings that copy will rewrite. The caller must pin or freeze the input
// until it is copied.
func ValidateTenantMigrationSource(ctx context.Context, source *TenantStore, tenantID string, declared map[string]bool) error {
	if source == nil {
		return fmt.Errorf("source store is required")
	}
	if err := ValidateTenantID(tenantID); err != nil {
		return err
	}
	objects := &tenantMigrationValidationStore{
		ObjectStore: unwrapWriterObjectCache(source.Objects),
		declared:    declared,
	}
	cold := NewTenantStore(objects, source.Prefix)
	cold.TaskLogger = source.TaskLogger
	cold.InstanceID = source.InstanceID
	cold.tenantMetadataStaging = true
	manifest, meta, err := cold.readManifest(ctx, tenantID, true)
	if err != nil {
		return err
	}
	if !meta.Exists {
		return ErrNotFound
	}
	// Reject incomplete management state before decoding the graph, which can
	// be large even though its manifest and tenant metadata are small.
	if err := cold.validateTenantMigrationMetadata(ctx, tenantID); err != nil {
		return err
	}
	if _, _, err := cold.GetTenantConfig(ctx, tenantID); err != nil {
		return err
	}
	if _, _, err := cold.GetSourcePolicy(ctx, tenantID); err != nil {
		return err
	}
	loaded, err := cold.loadManifestGraph(ctx, tenantID, manifest, meta)
	if err != nil {
		return err
	}
	schemas, err := cold.GetRelationSchemas(ctx, tenantID)
	if err != nil {
		return err
	}
	if err := validateRelationSchemaGraph(loaded.Graph, schemas); err != nil {
		return err
	}
	catalog, err := cold.GetIndexCatalog(ctx, tenantID)
	if err != nil && !errors.Is(err, ErrNotFound) {
		return err
	}
	if err == nil && catalog.Version > manifest.Version {
		return fmt.Errorf("migration index catalog version %d exceeds manifest version %d", catalog.Version, manifest.Version)
	}
	if revCatalog, err := cold.GetReverseIndexCatalog(ctx, tenantID, catalog.Version); err != nil && !errors.Is(err, ErrNotFound) {
		return err
	} else if err == nil && revCatalog.Version > manifest.Version {
		return fmt.Errorf("migration reverse index catalog version %d exceeds manifest version %d", revCatalog.Version, manifest.Version)
	}
	return objects.validateEncodings(ctx, cold, tenantID)
}

type tenantMigrationValidationStore struct {
	ObjectStore
	declared map[string]bool
}

func (s *tenantMigrationValidationStore) Get(ctx context.Context, key string) ([]byte, error) {
	return s.ObjectStore.Get(ctx, key)
}

func (s *tenantMigrationValidationStore) GetWithMeta(ctx context.Context, key string) ([]byte, ObjectMeta, error) {
	return s.ObjectStore.GetWithMeta(ctx, key)
}

func (s *tenantMigrationValidationStore) validateEncodings(ctx context.Context, cold *TenantStore, tenantID string) error {
	prefix := cold.tenantObjectPrefix(tenantID)
	var keys []string
	appendKey := func(key string) {
		if strings.HasPrefix(key, prefix) && key != cold.manifestKey(tenantID) && tenantMigrationObjectNeedsRewrite(strings.TrimPrefix(key, prefix)) {
			keys = append(keys, key)
		}
	}
	if s.declared != nil {
		for key, present := range s.declared {
			if present {
				appendKey(key)
			}
		}
	} else {
		if err := scanObjectPrefix(ctx, s.ObjectStore, prefix, func(objects []ObjectInfo) error {
			for _, object := range objects {
				appendKey(object.Key)
			}
			return nil
		}); err != nil {
			return err
		}
	}
	sort.Strings(keys)
	for _, key := range keys {
		data, err := s.Get(ctx, key)
		if err != nil {
			return err
		}
		// The same decoder/encoder used by copy must succeed before an install
		// changes live incarnation controls. Orphan and optional catalogs can
		// otherwise turn a deterministic bad payload into a group-wide apply failure.
		if _, _, _, err := cold.rewriteTenantMigrationObject(ctx, data, key, tenantID, tenantID, prefix, prefix, nil, writerFenceRef{}); err != nil {
			return fmt.Errorf("migration object %q: %w", key, err)
		}
	}
	return nil
}

// A missing management object is valid for legacy graph reads, but cannot be a
// migration completion state: replacement would erase the destination's status
// and lose the source's intended lifecycle state.
func (s *TenantStore) validateTenantMigrationMetadata(ctx context.Context, tenantID string) error {
	ctx = withTenantMetadataOperation(ctx, "migration")
	metadata, configured, _, err := s.getTenantMetadataWithMetaFresh(ctx, tenantID)
	if err != nil {
		return err
	}
	if metadata.Status == TenantStatusInitializing {
		err := fmt.Errorf("%w: migration source initialization is incomplete", ErrInvalidArgument)
		s.logTenantMetadata(ctx, "tenant_migration_rejected", tenantID, map[string]any{"reason": "metadata_initializing"}, err)
		return err
	}
	if !configured {
		err := fmt.Errorf("%w: %w: migration source tenant %q is missing management metadata; restore or initialize the source metadata before migrating", ErrInvalidArgument, ErrTenantMetadataMissing, tenantID)
		s.logTenantMetadata(ctx, "tenant_migration_rejected", tenantID, map[string]any{"reason": "metadata_missing"}, err)
		return err
	}
	return nil
}
