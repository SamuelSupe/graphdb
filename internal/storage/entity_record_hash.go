package storage

import (
	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
	"gitlab.jiagouyun.com/guance/graphdb/internal/storage/codec"
)

func entityRecordContentHash(record EntityRecord) string {
	return indexContentHash(struct {
		ID       string       `json:"id"`
		Page     string       `json:"page"`
		PageHash string       `json:"page_hash,omitempty"`
		PageETag string       `json:"page_etag,omitempty"`
		Entity   graph.Entity `json:"entity"`
		Deleted  bool         `json:"deleted,omitempty"`
	}{
		ID:       record.ID,
		Page:     record.Page,
		PageHash: record.PageHash,
		PageETag: record.PageETag,
		Entity:   codec.EntityTimesUTC(record.Entity),
		Deleted:  record.Deleted,
	})
}
