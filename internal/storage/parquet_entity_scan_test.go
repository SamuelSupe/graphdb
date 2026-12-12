package storage

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v2/internal/graph"
	pqfile "github.com/apache/arrow-go/v18/parquet/file"
)

func TestPackedEntityRowsPruneShardsWithoutChangingLogicalHashes(t *testing.T) {
	for _, fieldCount := range []int{0, 32} {
		t.Run(fmt.Sprintf("extra-fields-%d", fieldCount), func(t *testing.T) {
			ctx := context.Background()
			entities := make([]graph.Entity, 2200)
			for i := range entities {
				fields := graph.Fields{"name": fmt.Sprint(i)}
				for field := range fieldCount {
					fields[fmt.Sprintf("field-%d", field)] = "value"
				}
				entities[i] = graph.Entity{ID: fmt.Sprintf("host:%05d", i), Kind: "host", Fields: fields}
			}
			pages := buildEntityPagesFromEntities(entities, 7)
			pack := mergeEntityPagePack(entityPageDataPackGroup{ID: indexPackPrefix + "test", Pages: pages})
			pack.TenantID = "tenant-a"
			wantHash := entityPageContentHash(pack)
			data, err := marshalParquetEntityPage(ctx, pack)
			if err != nil {
				t.Fatal(err)
			}
			if entityPageContentHash(pack) != wantHash {
				t.Fatal("physical encoding mutated logical page order")
			}
			reader, err := pqfile.NewParquetReader(bytes.NewReader(data))
			if err != nil {
				t.Fatal(err)
			}
			defer reader.Close()
			if fieldCount == 0 && reader.NumRowGroups() >= len(pages)/2 {
				t.Fatalf("sparse pack has %d row groups for %d shards; tiny shards should share groups", reader.NumRowGroups(), len(pages))
			}
			for group := 0; group < reader.NumRowGroups(); group++ {
				metadata := reader.MetaData().RowGroup(group)
				column, err := metadata.ColumnChunk(parquetEntityColumnShard)
				if err != nil {
					t.Fatal(err)
				}
				stats, err := column.Statistics()
				if err != nil {
					t.Fatal(err)
				}
				if fieldCount > 0 && !bytes.Equal(stats.EncodeMin(), stats.EncodeMax()) {
					t.Fatalf("row group %d spans logical shards", group)
				}
			}
			for _, page := range pages {
				groups := parquetEntityShardRowGroups(reader, page.Shard)
				if len(groups) >= reader.NumRowGroups() {
					t.Fatalf("shard %s cannot prune any row groups", page.Shard)
				}
				decoded, err := decodeParquetEntityPage(ctx, data, pack.TenantID, page.Shard, pack.Version)
				if err != nil {
					t.Fatal(err)
				}
				if entityPageContentHash(decoded) != entityPageContentHash(page) {
					t.Fatalf("shard %s logical hash changed after packing", page.Shard)
				}
			}
			decoded, err := decodeParquetEntityPage(ctx, data, pack.TenantID, "", pack.Version)
			if err != nil {
				t.Fatal(err)
			}
			decoded.Shard = pack.Shard
			if entityPageContentHash(decoded) != wantHash {
				t.Fatal("full pack read changed its logical hash")
			}
		})
	}
}

func TestParquetEntityCandidateScanPrunesAbsentKind(t *testing.T) {
	ctx := context.Background()
	page := EntityPageData{
		TenantID:  "tenant-a",
		Shard:     "aa",
		Version:   1,
		UpdatedAt: time.Now().UTC(),
	}
	for i := 0; i < int(parquetEntityPageRowGroupSize)+10; i++ {
		page.Entities = append(page.Entities, graph.Entity{
			ID:     fmt.Sprintf("host:%03d", i),
			Kind:   "host",
			Source: "agent",
		})
	}
	data, err := marshalParquetEntityPage(ctx, page)
	if err != nil {
		t.Fatalf("marshal page: %v", err)
	}
	scan, err := scanParquetEntityPageCandidates(ctx, data, page.Shard, EntityScanOptions{Kind: "service"}, scanCursor{})
	if err != nil {
		t.Fatalf("candidate scan: %v", err)
	}
	if len(scan.IDs) != 0 {
		t.Fatalf("candidate IDs = %#v, want none", scan.IDs)
	}
	if scan.RowGroupsSkipped == 0 {
		t.Fatalf("row groups skipped = %d, want stats pruning", scan.RowGroupsSkipped)
	}
}

func TestParquetEntityCandidateScanFiltersSourceAndCursor(t *testing.T) {
	ctx := context.Background()
	page := EntityPageData{
		TenantID:  "tenant-a",
		Shard:     "aa",
		Version:   1,
		UpdatedAt: time.Now().UTC(),
		Entities: []graph.Entity{
			{ID: "host:a", Kind: "host", Source: "manual"},
			{
				ID:     "host:b",
				Kind:   "host",
				Source: "agent",
				Sources: []graph.EntitySource{{
					Source:     "manual",
					ExternalID: "manual-host-b",
					ObservedAt: time.Now().UTC(),
				}},
			},
			{ID: "svc:a", Kind: "service", Source: "manual"},
		},
	}
	data, err := marshalParquetEntityPage(ctx, page)
	if err != nil {
		t.Fatalf("marshal page: %v", err)
	}
	scan, err := scanParquetEntityPageCandidates(ctx, data, page.Shard, EntityScanOptions{
		Kind:   "host",
		Source: "manual",
	}, scanCursor{After: scanKey(page.Shard, "host:a")})
	if err != nil {
		t.Fatalf("candidate scan: %v", err)
	}
	if _, ok := scan.IDs["host:a"]; ok {
		t.Fatalf("host:a should be excluded by cursor: %#v", scan.IDs)
	}
	if _, ok := scan.IDs["svc:a"]; ok {
		t.Fatalf("svc:a should be excluded by kind: %#v", scan.IDs)
	}
	if _, ok := scan.IDs["host:b"]; !ok || len(scan.IDs) != 1 {
		t.Fatalf("candidate IDs = %#v, want only host:b", scan.IDs)
	}
}

func TestParquetEntityCandidateScanFiltersPackedPageByLogicalShard(t *testing.T) {
	ctx := context.Background()
	firstID, secondID := entityIDsInDifferentShards(t)
	firstShard := entityShardID(firstID)
	page := EntityPageData{
		TenantID:  "tenant-a",
		Shard:     "pack_test",
		Version:   1,
		UpdatedAt: time.Now().UTC(),
		Entities: []graph.Entity{
			{ID: firstID, Kind: "system", Source: "agent"},
			{ID: secondID, Kind: "system", Source: "agent"},
		},
	}
	data, err := marshalParquetEntityPage(ctx, page)
	if err != nil {
		t.Fatalf("marshal packed page: %v", err)
	}
	scan, err := scanParquetEntityPageCandidates(ctx, data, firstShard, EntityScanOptions{Kind: "system"}, scanCursor{})
	if err != nil {
		t.Fatalf("candidate scan: %v", err)
	}
	if _, ok := scan.IDs[firstID]; !ok {
		t.Fatalf("candidate IDs = %#v, want %q", scan.IDs, firstID)
	}
	if _, ok := scan.IDs[secondID]; ok {
		t.Fatalf("candidate IDs = %#v, packed entity from another shard %q must be excluded", scan.IDs, secondID)
	}
}

func TestDecodeParquetEntityPageReadsPackedShardAcrossRowGroups(t *testing.T) {
	ctx := context.Background()
	targetIDs, targetShard := parquetEntityIDsInShard(t, "system:rowgroup-target", 128, "")
	// The pre-locality writer interleaved logical shards. Keep exercising
	// noncontiguous row groups even though the current writer groups shards.
	data, err := os.ReadFile("testdata/entity-pack-interleaved.parquet")
	if err != nil {
		t.Fatal(err)
	}
	reader, err := pqfile.NewParquetReader(bytes.NewReader(data))
	if err != nil {
		t.Fatalf("open packed page: %v", err)
	}
	rowGroups := parquetEntityShardRowGroups(reader, targetShard)
	reader.Close()
	if len(rowGroups) != 2 || rowGroups[0] != 0 || rowGroups[1] != 2 {
		t.Fatalf("target row groups = %#v, want [0 2] across packed shards", rowGroups)
	}

	decoded, err := decodeParquetEntityPage(ctx, data, "tenant-a", targetShard, 1)
	if err != nil {
		t.Fatalf("decode packed target shard: %v", err)
	}
	if len(decoded.Entities) != len(targetIDs) {
		t.Fatalf("decoded target entities = %d, want %d", len(decoded.Entities), len(targetIDs))
	}
	for _, entity := range decoded.Entities {
		if entityShardID(entity.ID) != targetShard {
			t.Fatalf("decoded entity %q from shard %q, want %q", entity.ID, entityShardID(entity.ID), targetShard)
		}
		if got := entity.Fields["field-3"]; got != entity.ID+":value-3" {
			t.Fatalf("decoded entity %q field-3 = %#v, want complete field value", entity.ID, got)
		}
	}
}

func TestDecodeParquetEntityPageKeepsLegacyEmptyShardRows(t *testing.T) {
	ctx := context.Background()
	ids, shard := parquetEntityIDsInShard(t, "system:legacy-empty-shard", 2, "")
	// The catalog count is only a sizing hint. Legacy rows can also be out
	// of order, but page lookups always require complete entities in ID order.
	entities := []graph.Entity{parquetShardTestEntity(ids[1]), parquetShardTestEntity(ids[0])}
	data, err := marshalParquetEntityPage(ctx, EntityPageData{
		TenantID: "tenant-a",
		Shard:    "",
		Version:  1,
		Entities: entities,
	})
	if err != nil {
		t.Fatalf("marshal legacy page: %v", err)
	}
	for _, hint := range []int{0, 1, 2, 3} {
		decoded, err := decodeParquetEntityPageWithCount(ctx, bytes.NewReader(data), "tenant-a", shard, 1, hint)
		if err != nil {
			t.Fatalf("hint %d: decode legacy page: %v", hint, err)
		}
		if len(decoded.Entities) != len(ids) {
			t.Fatalf("hint %d: decoded %d legacy entities, want %d", hint, len(decoded.Entities), len(ids))
		}
		for i, entity := range decoded.Entities {
			if entity.ID != ids[i] || entity.Fields["field-3"] != ids[i]+":value-3" {
				t.Fatalf("hint %d: got %+v at position %d, want complete entity %q", hint, entity, i, ids[i])
			}
		}
	}
}

func parquetEntityIDsInShard(t *testing.T, prefix string, count int, avoid string) ([]string, string) {
	t.Helper()
	ids := make([]string, 0, count)
	shard := ""
	for i := 0; i < 1000000 && len(ids) < count; i++ {
		id := fmt.Sprintf("%s-%06d", prefix, i)
		candidate := entityShardID(id)
		if shard == "" {
			if candidate == avoid {
				continue
			}
			shard = candidate
		}
		if candidate == shard {
			ids = append(ids, id)
		}
	}
	if len(ids) != count {
		t.Fatalf("found %d/%d IDs for shard %q with prefix %q", len(ids), count, shard, prefix)
	}
	return ids, shard
}

func parquetShardTestEntity(id string) graph.Entity {
	fields := make(graph.Fields, 8)
	for i := 0; i < 8; i++ {
		fields[fmt.Sprintf("field-%d", i)] = fmt.Sprintf("%s:value-%d", id, i)
	}
	return graph.Entity{ID: id, Kind: "system", Fields: fields}
}

func entityIDsInDifferentShards(t *testing.T) (string, string) {
	t.Helper()
	firstID := "system:packed-0"
	firstShard := entityShardID(firstID)
	for i := 1; i < 1000; i++ {
		candidate := fmt.Sprintf("system:packed-%d", i)
		if entityShardID(candidate) != firstShard {
			return firstID, candidate
		}
	}
	t.Fatal("failed to find entity IDs in different shards")
	return "", ""
}
