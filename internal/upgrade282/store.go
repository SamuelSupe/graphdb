package upgrade282

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"runtime/debug"
	"sort"
	"strings"

	"github.com/SamuelSupe/graphdb/v3/internal/storage"
	"github.com/SamuelSupe/graphdb/v3/internal/storage/backend"
	bolt "go.etcd.io/bbolt"
)

// The archive controls keys but never local file names. A single spool also
// avoids creating one file per historical receipt during a large migration.
type archiveStore struct {
	file    *os.File
	objects []entry
	end     int64
}

type entry struct {
	storage.ObjectInfo
	offset int64
}

func (s *archiveStore) add(key string, r io.Reader) error {
	hash := sha256.New()
	n, err := io.Copy(io.MultiWriter(s.file, hash), r)
	if err != nil {
		return err
	}
	s.objects = append(s.objects, entry{storage.ObjectInfo{Key: key, Size: n, ETag: hex.EncodeToString(hash.Sum(nil))}, s.end})
	s.end += n
	return nil
}

func (x *extraction) unpackReceipts(ctx context.Context, prefix, filename string) (err error) {
	info, err := os.Stat(filename)
	if err != nil {
		return err
	}
	if info.Size() == 0 {
		return errors.New("empty v2.8.2 receipt database")
	}
	// A damaged bbolt mmap may raise a fault while traversing a page. Keep
	// the traversal synchronous so it is converted to an archive error here.
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("invalid receipt database: %v", r)
		}
	}()
	defer debug.SetPanicOnFault(debug.SetPanicOnFault(true))
	db, err := bolt.Open(filename, 0600, &bolt.Options{ReadOnly: true, PreLoadFreelist: true})
	if err != nil {
		return fmt.Errorf("open receipt database: %w", err)
	}
	defer db.Close()
	return db.View(func(tx *bolt.Tx) error {
		return tx.ForEach(func(name []byte, b *bolt.Bucket) error {
			if string(name) != "receipts" {
				return fmt.Errorf("unknown receipt bucket %q", name)
			}
			return b.ForEach(func(k, v []byte) error {
				if err := ctx.Err(); err != nil {
					return err
				}
				key := string(k)
				if !receiptKey(key) || backend.ValidateStrictKey(key) != nil || len(v) == 0 {
					return fmt.Errorf("invalid packed receipt %q", key)
				}
				// v2.8.2 FileStore.Get resolves loose files before consulting bbolt.
				if x.seen["data/"+prefix+key] {
					return nil
				}
				return x.add(prefix+key, bytes.NewReader(v))
			})
		})
	})
}

func receiptKey(key string) bool {
	if !strings.HasSuffix(key, ".parquet") {
		return false
	}
	p := strings.Split(key, "/")
	return len(p) == 3 && p[0] == "idempotency" && p[1] == "commits" ||
		(len(p) == 4 || len(p) == 5) && p[0] == "ingest" && (p[2] == "batches" || p[2] == "idempotency")
}

func (s *archiveStore) Get(ctx context.Context, key string) ([]byte, error) {
	data, _, err := s.GetWithMeta(ctx, key)
	return data, err
}

func (s *archiveStore) GetWithMeta(ctx context.Context, key string) ([]byte, storage.ObjectMeta, error) {
	meta := storage.ObjectMeta{Key: key}
	if err := ctx.Err(); err != nil {
		return nil, meta, err
	}
	i := sort.Search(len(s.objects), func(i int) bool { return s.objects[i].Key >= key })
	if i == len(s.objects) || s.objects[i].Key != key {
		return nil, meta, storage.ErrNotFound
	}
	object := s.objects[i]
	data := make([]byte, object.Size)
	if _, err := s.file.ReadAt(data, object.offset); err != nil {
		return nil, meta, err
	}
	meta.ETag = object.ETag
	meta.Exists = true
	return data, meta, nil
}

func (s *archiveStore) List(ctx context.Context, prefix string) ([]storage.ObjectInfo, error) {
	items, _, err := s.ListPage(ctx, prefix, "", 0)
	return items, err
}

func (s *archiveStore) ListPage(ctx context.Context, prefix, after string, limit int) ([]storage.ObjectInfo, string, error) {
	if err := ctx.Err(); err != nil {
		return nil, "", err
	}
	i := sort.Search(len(s.objects), func(i int) bool { return s.objects[i].Key >= prefix && s.objects[i].Key > after })
	var items []storage.ObjectInfo
	for _, e := range s.objects[i:] {
		if !strings.HasPrefix(e.Key, prefix) {
			break
		}
		if limit > 0 && len(items) == limit {
			return items, items[limit-1].Key, nil
		}
		items = append(items, e.ObjectInfo)
	}
	return items, "", nil
}

var errReadOnly = errors.New("upgrade archive is read-only")

func (*archiveStore) Put(context.Context, string, []byte) error { return errReadOnly }
func (*archiveStore) PutConditional(context.Context, string, []byte, storage.PutCondition) (storage.ObjectMeta, error) {
	return storage.ObjectMeta{}, errReadOnly
}
func (*archiveStore) Delete(context.Context, string) error { return errReadOnly }
func (*archiveStore) DeleteConditional(context.Context, string, storage.PutCondition) error {
	return errReadOnly
}
