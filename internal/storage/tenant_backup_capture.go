package storage

import (
	"context"
	"fmt"
	"time"
)

func (s *TenantStore) captureTenantBackup(
	ctx context.Context,
	tenantID string,
) (loadedGraph, TenantBackupRecord, string, error) {
	unlock, err := s.lockTenantMaintenance(ctx, tenantID)
	if err != nil {
		return loadedGraph{}, TenantBackupRecord{}, "", err
	}
	defer unlock()
	loaded, err := s.loadForWriteLocked(ctx, tenantID)
	if err != nil {
		return loadedGraph{}, TenantBackupRecord{}, "", err
	}
	record, dataHash, err := s.tenantBackupRecordFromLocalState(
		ctx, tenantID, loaded,
	)
	return loaded, record, dataHash, err
}

func (s *TenantStore) tenantBackupRecordFromLocalState(
	ctx context.Context,
	tenantID string,
	loaded loadedGraph,
) (TenantBackupRecord, string, error) {
	metadata, err := s.tenantBackupMetadata(ctx, tenantID)
	if err != nil {
		return TenantBackupRecord{}, "", err
	}
	record := newTenantBackupRecord(tenantID, loaded, metadata, mutationTime(ctx))
	if config, ok, err := s.GetTenantConfig(ctx, tenantID); err != nil {
		return TenantBackupRecord{}, "", err
	} else if ok {
		record.Config = &config
	}
	if policy, ok, err := s.GetSourcePolicy(ctx, tenantID); err != nil {
		return TenantBackupRecord{}, "", err
	} else if ok {
		record.SourcePolicy = &policy
	}
	schemas, err := s.GetRelationSchemas(ctx, tenantID)
	if err != nil {
		return TenantBackupRecord{}, "", err
	}
	record.RelationSchemas = append(
		[]RelationSchema(nil), schemas.RelationSchemas...,
	)
	dataHash, err := validateCapturedTenantBackup(
		record, tenantID, loaded,
	)
	if err != nil {
		return TenantBackupRecord{}, "", fmt.Errorf(
			"captured backup is not restorable: %w", err,
		)
	}
	return record, dataHash, nil
}

func validateCapturedTenantBackup(
	record TenantBackupRecord,
	tenantID string,
	loaded loadedGraph,
) (string, error) {
	writeContext, err := tenantWriteContextFromBackupRecord(
		record, tenantID,
	)
	if err != nil {
		return "", err
	}
	if err := validateRelationSchemaGraph(
		loaded.Graph, writeContext.RelationSchemas,
	); err != nil {
		return "", err
	}
	if loaded.DataHash != "" {
		return loaded.DataHash, nil
	}
	return loaded.Graph.ContentHash()
}

func (s *TenantStore) tenantBackupMetadata(
	ctx context.Context,
	tenantID string,
) (TenantMetadata, error) {
	metadata, configured, _, err := s.getTenantMetadataWithMeta(
		ctx, tenantID,
	)
	if err != nil {
		return TenantMetadata{}, err
	}
	if !configured {
		metadata = legacyTenantMetadata(tenantID)
	}
	if metadata.Status == TenantStatusInitializing {
		return TenantMetadata{}, ErrTenantInitializing
	}
	return metadata, nil
}

func newTenantBackupRecord(
	tenantID string,
	loaded loadedGraph,
	metadata TenantMetadata,
	at ...time.Time,
) TenantBackupRecord {
	return TenantBackupRecord{
		TenantID:  tenantID,
		Version:   loaded.Manifest.Version,
		CreatedAt: artifactTime(at),
		Metadata:  metadata,
		Snapshot:  loaded.Graph.Snapshot(),
	}
}
