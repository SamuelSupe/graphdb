package storage

import (
	"context"
	"fmt"
	"net/http"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

type s3Level struct {
	files []ObjectInfo
	dirs  []string
	next  string
}

// Collapse child directories into CommonPrefixes. Providers may reject
// Delimiter, or silently ignore it. In either case callers must fall back
// to their complete recursive scan and must not use a partial inventory.
func (store *S3Store) listLevel(ctx context.Context, prefix, token string) (s3Level, bool, error) {
	if store.delimiterUnsupported.Load() {
		return s3Level{}, false, nil
	}
	in := &s3.ListObjectsV2Input{Bucket: aws.String(store.bucket), Prefix: aws.String(prefix), Delimiter: aws.String("/"), MaxKeys: aws.Int32(1000)}
	if token != "" {
		in.ContinuationToken = aws.String(token)
	}
	out, err := store.client.ListObjectsV2(ctx, in)
	if err != nil {
		if isS3APIError(err, "NotImplemented", "InvalidArgument", "InvalidRequest") || s3HTTPStatusCode(err) == http.StatusNotImplemented {
			store.delimiterUnsupported.Store(true)
			return s3Level{}, false, nil
		}
		return s3Level{}, false, store.translateError(err)
	}
	n := len(out.Contents) + len(out.CommonPrefixes)
	if out.IsTruncated == nil || n > 1000 || out.KeyCount != nil && int(*out.KeyCount) != n {
		return s3Level{}, false, nil
	}
	var page s3Level
	for _, item := range out.Contents {
		key := aws.ToString(item.Key)
		if !strings.HasPrefix(key, prefix) || len(page.files) > 0 && page.files[len(page.files)-1].Key >= key {
			return s3Level{}, false, nil
		}
		if strings.Contains(strings.TrimPrefix(key, prefix), "/") {
			store.delimiterUnsupported.Store(true)
			return s3Level{}, false, nil
		}
		info := ObjectInfo{Key: key, Size: aws.ToInt64(item.Size), ETag: cleanS3ETag(aws.ToString(item.ETag))}
		if item.LastModified != nil {
			info.LastModified = item.LastModified.UTC()
		}
		page.files = append(page.files, info)
	}
	for _, common := range out.CommonPrefixes {
		dir := aws.ToString(common.Prefix)
		id := strings.TrimSuffix(strings.TrimPrefix(dir, prefix), "/")
		if dir != prefix+id+"/" || id == "" || id == "." || id == ".." || strings.Contains(id, "/") {
			return s3Level{}, false, nil
		}
		page.dirs = append(page.dirs, dir)
	}
	if aws.ToBool(out.IsTruncated) {
		page.next = aws.ToString(out.NextContinuationToken)
		if page.next == "" || page.next == token || n == 0 {
			return s3Level{}, false, fmt.Errorf("%w: invalid S3 directory continuation", ErrObjectStoreUnavailable)
		}
	}
	return page, true, nil
}

func (store *S3Store) ListLevel(ctx context.Context, prefix, token string) (ObjectLevel, bool, error) {
	level, ok, err := store.listLevel(ctx, prefix, token)
	return ObjectLevel{Files: level.files, Dirs: level.dirs, Next: level.next}, ok, err
}

// The flat anchors precede snapshots/sharded/. A single shallow page
// suffices for ordinary histories even when millions of shards exist.
// Unknown layouts and long histories retain the original paged traversal.
func snapshotAnchorPage(ctx context.Context, objects ObjectStore, prefix string) ([]ObjectInfo, bool, error) {
	var anchors []ObjectInfo
	var complete bool
	err := withListPage(ctx, objects, prefix, func(ctx context.Context, inner ObjectStore) error {
		lister, ok := inner.(LevelLister)
		if !ok {
			return nil
		}
		level, supported, err := lister.ListLevel(ctx, prefix, "")
		if err != nil || !supported || level.Next != "" {
			return err
		}
		for _, dir := range level.Dirs {
			if dir != prefix+"sharded/" {
				return nil
			}
		}
		anchors, complete = level.Files, true
		return nil
	})
	return anchors, complete, err
}
