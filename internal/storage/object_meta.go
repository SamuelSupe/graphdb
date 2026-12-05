package storage

import (
	"context"
	"errors"
)

type objectHeadStore interface {
	Head(ctx context.Context, key string) (ObjectMeta, error)
}

type objectExistsStore interface {
	Exists(ctx context.Context, key string) (bool, error)
}

func objectMeta(ctx context.Context, objects ObjectStore, key string) (ObjectMeta, error) {
	if head, ok := objects.(objectHeadStore); ok {
		return head.Head(ctx, key)
	}
	_, meta, err := objects.GetWithMeta(ctx, key)
	return meta, err
}

func objectExists(ctx context.Context, objects ObjectStore, key string) (bool, error) {
	if checker, ok := objects.(objectExistsStore); ok {
		return checker.Exists(ctx, key)
	}
	meta, err := objectMeta(ctx, objects, key)
	if errors.Is(err, ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return meta.Exists, nil
}
