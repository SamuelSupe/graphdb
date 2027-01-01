package storage

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"github.com/SamuelSupe/graphdb/v3/internal/storage/parquetio"
)

type customCapStore struct {
	ObjectStore
	caps  StoreCapabilities
	cache *ImmutableBlockCache
}

func (s *customCapStore) UnwrapObjectStore() ObjectStore       { return s.ObjectStore }
func (s *customCapStore) StoreCapabilities() StoreCapabilities { return s.caps }
func (s *customCapStore) BlockCache() *ImmutableBlockCache     { return s.cache }

func TestStoreCapabilitiesDecoupling(t *testing.T) {
	mem := NewMemoryStore()
	memCaps := ResolveStoreCapabilities(mem)
	if !memCaps.ConditionalWrites || !memCaps.BatchDelete || memCaps.RemoteObjectStore || memCaps.OptimizeIngest {
		t.Fatalf("unexpected MemoryStore default capabilities: %+v", memCaps)
	}

	bc, err := NewImmutableBlockCache(ImmutableBlockCacheConfig{MaxMemBytes: 4 << 20})
	if err != nil {
		t.Fatalf("NewImmutableBlockCache: %v", err)
	}
	custom := &customCapStore{
		ObjectStore: mem,
		cache:       bc,
		caps: StoreCapabilities{
			RemoteObjectStore:   true,
			ConditionalWrites:   true,
			ConditionalGet:      true,
			BatchDelete:         false,
			DelimiterListing:    true,
			RangeRead:           true,
			OptimizeIngest:      true,
			OptimizeIndex:       true,
			ReceiptDirectories:  true,
			PipelinedIndexBuild: true,
		},
	}
	wrapped := NewMeteredObjectStore(custom, nil, nil)
	got := ResolveStoreCapabilities(wrapped)
	if !got.RemoteObjectStore || got.BatchDelete || !got.OptimizeIngest || !got.OptimizeIndex || !got.ReceiptDirectories {
		t.Fatalf("ResolveStoreCapabilities through wrapper = %+v", got)
	}
	if FindImmutableBlockCache(wrapped) != bc {
		t.Fatalf("FindImmutableBlockCache did not locate BlockCacheProvider")
	}
	if !isS3BackedStore(wrapped) {
		t.Fatalf("isS3BackedStore should recognize RemoteObjectStore capability")
	}

	store := NewTenantStoreWithOptions(wrapped, "captest", TenantStoreOptions{ReadOnly: true})
	defer store.StopBackground()
	if !store.PipelinedIndexRebuild || !store.s3IngestOptimizations || !store.s3IndexOptimizations || !store.s3ReceiptDirectories {
		t.Fatalf("TenantStore did not honor CapabilityProvider flags: pipelined=%v ingest=%v index=%v receipts=%v",
			store.PipelinedIndexRebuild, store.s3IngestOptimizations, store.s3IndexOptimizations, store.s3ReceiptDirectories)
	}
	if store.manifestVersions == nil {
		t.Fatalf("ReadOnly TenantStore should initialize manifestVersions when ConditionalWrites && ConditionalGet are supported")
	}

	// Verify conditionalWritesDisabledForKey uses StoreCapabilities rather than *S3Store.
	custom.caps.ConditionalWrites = false
	if !conditionalWritesDisabledForKey(wrapped, "any/key") {
		t.Fatalf("conditionalWritesDisabledForKey should return true when ConditionalWrites=false")
	}
}

func TestS3ConfigCapabilityFlagsAndValidation(t *testing.T) {
	bad := S3Config{Bucket: "b", MaxConns: -1}
	if err := bad.Validate(); err == nil {
		t.Fatalf("expected error for negative MaxConns")
	}
	store, err := NewS3Store(context.Background(), S3Config{
		Bucket:                     "unit-bucket",
		Endpoint:                   "http://127.0.0.1:9000",
		AccessKeyID:                "k",
		SecretAccessKey:            "s",
		PathStyle:                  true,
		MaxConns:                   64,
		MaxAttempts:                4,
		ResponseHeaderTimeout:      15 * time.Second,
		DeleteBatchLimit:           250,
		RangeReaderMaxCachedBlocks: 8,
		MaxPreallocReadBytes:       32 << 20,
		ThrottleRetryBudget:        2 * time.Second,
		DisableBatchDelete:         true,
		DisableDelimiter:           true,
		DisableConditionalGet:      true,
		DisableBucketHead:          true,
	})
	if err != nil {
		t.Fatalf("NewS3Store: %v", err)
	}
	caps := store.StoreCapabilities()
	if caps.BatchDelete || caps.DelimiterListing || caps.ConditionalGet {
		t.Fatalf("expected static disable flags in StoreCapabilities: %+v", caps)
	}
	if !caps.ConditionalWrites || !caps.RemoteObjectStore || !caps.RangeRead {
		t.Fatalf("expected core S3 capabilities active: %+v", caps)
	}
	if store.effectiveDeleteBatchLimit() != 250 || store.effectiveRangeReaderMaxCachedBlocks() != 8 || store.effectiveMaxPreallocReadBytes() != 32<<20 {
		t.Fatalf("unexpected effective S3 limits: batch=%d blocks=%d prealloc=%d",
			store.effectiveDeleteBatchLimit(), store.effectiveRangeReaderMaxCachedBlocks(), store.effectiveMaxPreallocReadBytes())
	}
}

func TestIngestWALMaxPayloadAndCoalesceConfig(t *testing.T) {
	cfg := DefaultIngestWALConfig("stream-gen")
	cfg.Objects = NewMemoryStore()
	cfg.Prefix = "walgen"
	cfg.CoalesceWindow = 2 * time.Millisecond
	cfg.MaxPayloadBytes = 512
	wal, err := openIngestWAL(cfg, nil, nil)
	if err != nil {
		t.Fatalf("openIngestWAL: %v", err)
	}
	defer wal.Close()

	if _, err := wal.Append(context.Background(), IngestWALAccepted, make([]byte, 513)); !errors.Is(err, ErrIngestWALRecordTooLarge) {
		t.Fatalf("expected ErrIngestWALRecordTooLarge for 513B payload with 512B limit, got %v", err)
	}
	if _, err := wal.Append(context.Background(), IngestWALAccepted, make([]byte, 256)); err != nil {
		t.Fatalf("expected 256B payload to succeed, got %v", err)
	}
}

func TestTenantSchemaPresetAndGovernanceMinimal(t *testing.T) {
	ctx := context.Background()
	mem := NewMemoryStore()
	store := NewTenantStoreWithOptions(mem, "govgen", TenantStoreOptions{
		GovernanceMode:    GovernanceModeMinimal,
		StrictContentHash: true,
	})
	defer store.StopBackground()

	if _, err := store.CreateTenant(ctx, "t-none", TenantCreateOptions{SchemaPreset: string(graph.SchemaPresetNone)}); err != nil {
		t.Fatalf("CreateTenant(none): %v", err)
	}
	loaded, _, err := store.Load(ctx, "t-none")
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if len(loaded.RelationTypes) != 0 {
		t.Fatalf("expected empty relation types for schema_preset=none, got %d", len(loaded.RelationTypes))
	}
	// Verify a cold reader with empty metadata cache also loads schema_preset=none cleanly.
	reader := NewTenantStoreWithOptions(mem, "govgen", TenantStoreOptions{ReadOnly: true})
	defer reader.StopBackground()
	coldLoaded, _, err := reader.Load(ctx, "t-none")
	if err != nil {
		t.Fatalf("cold reader Load: %v", err)
	}
	if len(coldLoaded.RelationTypes) != 0 {
		t.Fatalf("expected cold reader empty relation types for schema_preset=none, got %d", len(coldLoaded.RelationTypes))
	}
	if store.MaterializeCollectorStatus {
		t.Fatalf("expected GovernanceModeMinimal to disable MaterializeCollectorStatus")
	}
}

func TestParquetConfigureWriterAndCompactWriter(t *testing.T) {
	t.Cleanup(func() {
		_ = parquetio.ConfigureWriter("snappy", false)
		_ = parquetio.ConfigureCompactWriter("zstd", 1)
	})
	if err := parquetio.ConfigureWriter("zstd", true); err != nil {
		t.Fatalf("ConfigureWriter(zstd, true): %v", err)
	}
	if err := parquetio.ConfigureCompactWriter("snappy", 1); err != nil {
		t.Fatalf("ConfigureCompactWriter(snappy, 1): %v", err)
	}
	if err := parquetio.ConfigureWriter("bogus", false); err == nil {
		t.Fatalf("expected error for unknown compression codec")
	}
	if parquetio.DefaultMetadataWriterProperties() == nil || parquetio.CompactManifestProperties() == nil || parquetio.CompactPageProperties(1000) == nil {
		t.Fatalf("expected non-nil parquet writer properties")
	}
}
