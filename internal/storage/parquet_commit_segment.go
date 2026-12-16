package storage

import (
	"context"
	"fmt"

	"github.com/SamuelSupe/graphdb/v3/internal/storage/codec"
)

func marshalParquetCommitSegment(ctx context.Context, tenantID string, items []commitSegmentItem) ([]byte, error) {
	return encodeParquetCommitSegment(ctx, tenantID, items, true, false)
}

func encodeParquetCommitSegment(ctx context.Context, tenantID string, items []commitSegmentItem, normalize, compact bool) ([]byte, error) {
	parquetItems := make([]parquetCommitTableItem, len(items))
	for i, item := range items {
		parquetItems[i] = parquetCommitTableItem{Key: item.Key, Commit: item.Commit}
		if !normalize {
			hash, err := codec.CommitPayloadHash(item.Commit)
			if err != nil {
				return nil, err
			}
			parquetItems[i].ContentHash = hash
		}
	}
	if normalize {
		return codec.MarshalCommitItems(ctx, tenantID, parquetItems, compact)
	}
	return codec.MarshalNormalizedCommitItems(ctx, tenantID, parquetItems, compact)
}

func decodeParquetCommitSegmentObject(ctx context.Context, data []byte, tenantID string, ref CommitSegmentRef) (storedCommitSegment, []commitSegmentItem, error) {
	parquetItems, err := codec.DecodeCommitItems(ctx, data)
	if err != nil {
		return storedCommitSegment{}, nil, err
	}
	object := storedCommitSegment{
		LayoutVersion: CurrentObjectLayoutVersion,
		Kind:          "commit-segment",
		Codec:         commitSegmentCodecParquet,
		TenantID:      tenantID,
		PayloadBytes:  len(data),
	}
	items := make([]commitSegmentItem, 0, len(parquetItems))
	for _, item := range parquetItems {
		items = append(items, commitSegmentItem{Key: item.Key, Commit: item.Commit})
	}
	if len(items) == 0 {
		return storedCommitSegment{}, nil, fmt.Errorf("empty commit segment")
	}
	hash, err := commitSegmentPayloadHash(items)
	if err != nil {
		return storedCommitSegment{}, nil, err
	}
	object.FirstVersion = items[0].Commit.Version
	object.LastVersion = items[len(items)-1].Commit.Version
	object.Count = len(items)
	object.ContentHash = hash
	object.CreatedAt = items[len(items)-1].Commit.CreatedAt
	if ref.ContentHash != "" && ref.ContentHash != object.ContentHash {
		return storedCommitSegment{}, nil, fmt.Errorf("commit segment content hash mismatch")
	}
	return object, items, nil
}
