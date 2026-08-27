package storage

import (
	"context"
	"errors"
	"fmt"
	"path"
	"sort"
	"strings"
	"time"
)

type tenantRegistry struct {
	TenantIDs []string `json:"tenant_ids"`
	UpdatedAt string   `json:"updated_at,omitempty"`
}

const tenantRegistryUpdateRetries = 10

func (s *TenantStore) ListTenants(ctx context.Context) ([]string, error) {
	if tenants, ok, err := s.getTenantRegistry(ctx); err != nil {
		return nil, err
	} else if ok {
		return tenants, nil
	}
	return s.listTenantsByPrefix(ctx)
}

func (s *TenantStore) ListManagedTenants(ctx context.Context) ([]string, error) {
	tenants, ok, err := s.getTenantRegistry(ctx)
	if err != nil {
		return nil, err
	}
	if !ok {
		return []string{}, nil
	}
	return tenants, nil
}

func (s *TenantStore) ListTenantsIncludingLegacy(ctx context.Context) ([]string, error) {
	managed, _, err := s.getTenantRegistry(ctx)
	if err != nil {
		return nil, err
	}
	legacy, err := s.listTenantsByPrefix(ctx)
	if err != nil {
		return nil, err
	}
	seen := map[string]struct{}{}
	for _, tenantID := range managed {
		seen[tenantID] = struct{}{}
	}
	for _, tenantID := range legacy {
		seen[tenantID] = struct{}{}
	}
	tenants := make([]string, 0, len(seen))
	for tenantID := range seen {
		tenants = append(tenants, tenantID)
	}
	sort.Strings(tenants)
	return tenants, nil
}

func (s *TenantStore) RebuildTenantRegistry(ctx context.Context) ([]string, error) {
	s.tenantRegistryMu.Lock()
	defer s.tenantRegistryMu.Unlock()
	tenants, err := s.listTenantsByPrefix(ctx)
	if err != nil {
		return nil, err
	}
	key := s.tenantRegistryKey()
	s.clearCoordinatedWriterObjectKey(key)
	_, meta, err := s.Objects.GetWithMeta(ctx, key)
	if errors.Is(err, ErrNotFound) {
		meta = ObjectMeta{Key: key}
	} else if err != nil {
		return nil, err
	}
	if err := s.putTenantRegistryWithMeta(ctx, tenantRegistry{TenantIDs: tenants}, meta); err != nil {
		return nil, err
	}
	s.replaceRegisteredTenantCache(tenants)
	return tenants, nil
}

func (s *TenantStore) listTenantsByPrefix(ctx context.Context) ([]string, error) {
	prefix := path.Join(s.Prefix, "tenants") + "/"
	seen := map[string]struct{}{}
	err := scanObjectPrefix(
		ctx, s.Objects, prefix,
		func(objects []ObjectInfo) error {
			for _, object := range objects {
				rest := strings.TrimPrefix(object.Key, prefix)
				tenantID, tenantKey, ok := strings.Cut(rest, "/")
				if !ok || tenantID == "" {
					continue
				}
				if err := ValidateTenantID(tenantID); err != nil {
					continue
				}
				if tenantDataObject(tenantKey) {
					seen[tenantID] = struct{}{}
				}
			}
			return nil
		},
	)
	if err != nil {
		return nil, err
	}
	tenants := make([]string, 0, len(seen))
	for tenantID := range seen {
		tenants = append(tenants, tenantID)
	}
	sort.Strings(tenants)
	return tenants, nil
}

func (s *TenantStore) addTenantToRegistry(ctx context.Context, tenantID string) error {
	var expectedGeneration int64
	var expectedStatus string
	if s.coordinated() {
		head, exists, err := s.Coordinator.Head(ctx, tenantID)
		if err != nil {
			return err
		}
		if exists {
			expectedGeneration = head.Generation
			expectedStatus = head.Status
			if s.isRegisteredTenantGenerationCached(
				tenantID,
				expectedGeneration,
				expectedStatus,
			) {
				return nil
			}
		}
	} else if s.isRegisteredTenantCached(tenantID) {
		return nil
	}
	if err := s.updateTenantRegistry(ctx, func(seen map[string]struct{}) bool {
		if _, ok := seen[tenantID]; ok {
			return false
		}
		seen[tenantID] = struct{}{}
		return true
	}); err != nil {
		return err
	}
	if expectedGeneration > 0 {
		head, exists, err := s.Coordinator.Head(ctx, tenantID)
		if err != nil {
			return err
		}
		if !exists ||
			head.Status != expectedStatus ||
			head.Generation != expectedGeneration {
			return fmt.Errorf(
				"%w: tenant %q generation changed while updating registry",
				ErrConflict, tenantID,
			)
		}
		s.setRegisteredTenantGenerationCached(
			tenantID,
			expectedGeneration,
			expectedStatus,
		)
		return nil
	}
	s.setRegisteredTenantCached(tenantID)
	return nil
}

func (s *TenantStore) removeTenantFromRegistry(ctx context.Context, tenantID string) error {
	if err := s.updateTenantRegistry(ctx, func(seen map[string]struct{}) bool {
		if _, ok := seen[tenantID]; !ok {
			return false
		}
		delete(seen, tenantID)
		return true
	}); err != nil {
		return err
	}
	s.deleteRegisteredTenantCached(tenantID)
	return nil
}

func (s *TenantStore) updateTenantRegistry(ctx context.Context, update func(map[string]struct{}) bool) error {
	s.tenantRegistryMu.Lock()
	defer s.tenantRegistryMu.Unlock()
	attempts := s.MaxRetries
	if attempts < tenantRegistryUpdateRetries {
		attempts = tenantRegistryUpdateRetries
	}
	var last error
	for attempt := 0; attempt < attempts; attempt++ {
		err := s.updateTenantRegistryOnce(ctx, update)
		if err == nil {
			return nil
		}
		last = err
		if !errors.Is(err, ErrConflict) {
			return err
		}
		if attempt+1 >= attempts {
			break
		}
		if err := retryDelay(ctx, attempt); err != nil {
			return err
		}
	}
	return last
}

func (s *TenantStore) updateTenantRegistryOnce(ctx context.Context, update func(map[string]struct{}) bool) error {
	key := s.tenantRegistryKey()
	s.clearCoordinatedWriterObjectKey(key)
	data, meta, err := s.Objects.GetWithMeta(withExpectedObjectNotFound(ctx), key)
	registry := tenantRegistry{}
	if errors.Is(err, ErrNotFound) {
		meta = ObjectMeta{Key: key}
	} else if err != nil {
		return err
	} else {
		if !isParquetBytes(data) {
			return fmt.Errorf("unsupported tenant registry: only parquet registry is readable")
		}
		registry, err = decodeParquetTenantRegistry(ctx, data)
		if err != nil {
			return err
		}
	}
	seen := map[string]struct{}{}
	for _, tenantID := range registry.TenantIDs {
		if ValidateTenantID(tenantID) == nil {
			seen[tenantID] = struct{}{}
		}
	}
	changed := update(seen)
	if !changed {
		return nil
	}
	tenants := make([]string, 0, len(seen))
	for tenantID := range seen {
		tenants = append(tenants, tenantID)
	}
	sort.Strings(tenants)
	return s.putTenantRegistryWithMeta(ctx, tenantRegistry{TenantIDs: tenants}, meta)
}

func (s *TenantStore) getTenantRegistry(ctx context.Context) ([]string, bool, error) {
	key := s.tenantRegistryKey()
	s.clearCoordinatedWriterObjectKey(key)
	data, _, err := s.Objects.GetWithMeta(withExpectedObjectNotFound(ctx), key)
	if errors.Is(err, ErrNotFound) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	if !isParquetBytes(data) {
		return nil, false, fmt.Errorf("unsupported tenant registry: only parquet registry is readable")
	}
	registry, err := decodeParquetTenantRegistry(ctx, data)
	if err != nil {
		return nil, false, err
	}
	seen := map[string]struct{}{}
	for _, tenantID := range registry.TenantIDs {
		if ValidateTenantID(tenantID) == nil {
			seen[tenantID] = struct{}{}
		}
	}
	tenants := make([]string, 0, len(seen))
	for tenantID := range seen {
		tenants = append(tenants, tenantID)
	}
	sort.Strings(tenants)
	return tenants, true, nil
}

func (s *TenantStore) putTenantRegistryWithMeta(ctx context.Context, registry tenantRegistry, meta ObjectMeta) error {
	if registry.UpdatedAt == "" {
		registry.UpdatedAt = time.Now().UTC().Format(time.RFC3339Nano)
	}
	data, err := marshalParquetTenantRegistry(ctx, registry)
	if err != nil {
		return err
	}
	return s.putBytesWithMeta(ctx, s.tenantRegistryKey(), data, meta)
}
