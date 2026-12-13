package storage

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"path"
	"sort"
	"strings"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

func buildEntityPages(g *graph.Graph, version int64, at ...time.Time) []EntityPageData {
	now := artifactTime(at)
	pages := make(map[string]*EntityPageData, min(256, max(1, g.Entities.Len())))
	for _, entity := range g.Entities.All() {
		appendEntityPage(pages, entity, version, now)
	}
	return finishEntityPages(pages)
}

func buildEntityPagesFromEntities(entities []graph.Entity, version int64, at ...time.Time) []EntityPageData {
	now := artifactTime(at)
	pages := make(map[string]*EntityPageData, min(256, max(1, len(entities))))
	for _, entity := range entities {
		appendEntityPage(pages, entity, version, now)
	}
	return finishEntityPages(pages)
}

func appendEntityPage(pages map[string]*EntityPageData, entity graph.Entity, version int64, now time.Time) {
	shardID := entityShardID(entity.ID)
	page := pages[shardID]
	if page == nil {
		page = &EntityPageData{
			LayoutVersion: CurrentObjectLayoutVersion,
			Shard:         shardID,
			Version:       version,
			UpdatedAt:     now,
			hashCanonical: true,
		}
		pages[shardID] = page
	}
	page.Entities = append(page.Entities, entity)
	page.hashCanonical = page.hashCanonical && graphEntityHashCanonical(entity)
}

func finishEntityPages(pages map[string]*EntityPageData) []EntityPageData {
	items := make([]EntityPageData, 0, len(pages))
	for _, page := range pages {
		sort.Slice(page.Entities, func(i, j int) bool { return page.Entities[i].ID < page.Entities[j].ID })
		items = append(items, *page)
	}
	sort.Slice(items, func(i, j int) bool { return items[i].Shard < items[j].Shard })
	return items
}

func entityPagePackIDs(pages []EntityPageSpec, packPages bool, maxBytes int64) map[string]string {
	if !packPages {
		return nil
	}
	items := make([]indexPackItem, 0, len(pages))
	for _, page := range pages {
		if hasIndexRanges(page.Objects) {
			continue
		}
		items = append(items, indexPackItem{ID: page.Shard, Group: "entities", Rows: page.EntityCount, Bytes: page.estimatedBytes})
	}
	return indexPackMap(planIndexPacksWithMaxBytes(items, maxBytes))
}

func entityPageDataPackGroups(pages []EntityPageData, packPages bool, maxBytes int64) []entityPageDataPackGroup {
	var bounded []entityPageDataPackGroup
	var legacy []EntityPageData
	for _, page := range pages {
		if page.pageRole != "" {
			bounded = append(bounded, entityPageDataPackGroup{ID: boundedPageObjectID(page.Shard, entityPageContentHash(page)), Pages: []EntityPageData{page}})
		} else {
			legacy = append(legacy, page)
		}
	}
	pages = legacy
	if !packPages {
		out := bounded
		for _, page := range pages {
			out = append(out, entityPageDataPackGroup{ID: page.Shard, Pages: []EntityPageData{page}})
		}
		return out
	}
	items := make([]indexPackItem, 0, len(pages))
	byShard := map[string]EntityPageData{}
	for _, page := range pages {
		items = append(items, indexPackItem{ID: page.Shard, Group: "entities", Rows: len(page.Entities), Bytes: entityPagePackBytes(page)})
		byShard[page.Shard] = page
	}
	groups := planIndexPacksWithMaxBytes(items, maxBytes)
	out := bounded
	for _, group := range groups {
		packed := entityPageDataPackGroup{ID: group.ID, Pages: make([]EntityPageData, 0, len(group.Items))}
		for _, item := range group.Items {
			packed.Pages = append(packed.Pages, byShard[item.ID])
		}
		out = append(out, packed)
	}
	return out
}

type entityPageDataPackGroup struct {
	ID    string
	Pages []EntityPageData
}

func mergeEntityPagePack(group entityPageDataPackGroup) EntityPageData {
	if len(group.Pages) == 1 {
		return group.Pages[0]
	}
	rows := 0
	for _, page := range group.Pages {
		rows += len(page.Entities)
	}
	first := group.Pages[0]
	merged := EntityPageData{
		LayoutVersion: CurrentObjectLayoutVersion,
		TenantID:      first.TenantID,
		Shard:         group.ID,
		Version:       first.Version,
		UpdatedAt:     first.UpdatedAt,
		hashCanonical: true,
	}
	if rows > 0 {
		merged.Entities = make([]graph.Entity, 0, rows)
	}
	for _, page := range group.Pages {
		merged.Entities = append(merged.Entities, page.Entities...)
		merged.hashCanonical = merged.hashCanonical && page.hashCanonical
	}
	sort.Slice(merged.Entities, func(i, j int) bool { return merged.Entities[i].ID < merged.Entities[j].ID })
	return merged
}

func entityShardID(id string) string {
	return graph.EntityStorageShard(id)
}

func (s *TenantStore) tombstoneStaleEntityRecords(ctx context.Context, tenantID string, currentIDs map[string]struct{}, version int64) error {
	return scanObjectPrefixFresh(
		ctx,
		s.Objects,
		s.entityRecordPrefix(tenantID),
		func(objects []ObjectInfo) error {
			for _, object := range objects {
				entityID, ok, err := s.entityIDFromRecordKey(
					tenantID, object.Key,
				)
				if err != nil {
					return err
				}
				if !ok {
					continue
				}
				if _, current := currentIDs[entityID]; current {
					continue
				}
				data, meta, err := s.Objects.GetWithMeta(ctx, object.Key)
				if errors.Is(err, ErrNotFound) {
					continue
				}
				if err != nil {
					return err
				}
				current, decodeErr := decodeEntityRecordObject(
					ctx, data, object.Key, tenantID, entityID,
				)
				if decodeErr == nil && current.Version > version {
					return fmt.Errorf(
						"%w: entity record %q is newer than rebuild target",
						ErrConflict, object.Key,
					)
				}
				if meta.ETag == "" {
					return fmt.Errorf(
						"entity record %q missing etag for safe stale cleanup",
						object.Key,
					)
				}
				record := EntityRecord{
					LayoutVersion: CurrentObjectLayoutVersion,
					TenantID:      tenantID,
					ID:            entityID,
					Page:          entityShardID(entityID),
					Deleted:       true,
					Version:       version,
					UpdatedAt:     mutationTime(ctx),
				}
				stampEntityRecordHash(&record)
				if err := s.putEntityRecordWithMeta(
					ctx, object.Key, record, meta,
				); err != nil {
					return err
				}
			}
			return nil
		},
	)
}

func (s *TenantStore) entityIDFromRecordKey(tenantID string, key string) (string, bool, error) {
	prefix := s.entityRecordPrefix(tenantID)
	if !strings.HasPrefix(key, prefix) {
		return "", false, fmt.Errorf("entity record key %q is outside prefix %q", key, prefix)
	}
	rawName := strings.TrimPrefix(key, prefix)
	suffix := ""
	switch {
	case strings.HasSuffix(rawName, ".parquet"):
		suffix = ".parquet"
	default:
		return "", false, nil
	}
	name := strings.TrimSuffix(rawName, suffix)
	if path.Base(name) != name || name == "" {
		return "", false, nil
	}
	id, err := url.PathUnescape(name)
	if err != nil {
		return "", false, nil
	}
	if strings.TrimSpace(id) == "" {
		return "", false, nil
	}
	return id, true, nil
}
