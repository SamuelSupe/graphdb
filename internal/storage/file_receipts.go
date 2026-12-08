package storage

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path"
	"sort"
	"strings"

	bolt "go.etcd.io/bbolt"
)

const receiptDatabase = "receipts.v1.db"

var receiptBucket = []byte("receipts")

type receiptLocation struct {
	database string
	key      string
	ingest   bool
}

func (s *FileStore) receipt(key string) (receiptLocation, bool) {
	if s.receiptPrefix == "" || s.replicatedWrites.Load() {
		return receiptLocation{}, false
	}
	relative, ok := strings.CutPrefix(key, s.receiptPrefix)
	tenant, name, found := strings.Cut(relative, "/")
	if !ok || !found || !strings.HasSuffix(name, ".parquet") {
		return receiptLocation{}, false
	}
	location := receiptLocation{database: s.receiptPrefix + tenant + "/" + receiptDatabase, key: name}
	if strings.HasPrefix(name, "idempotency/commits/") {
		return location, true
	}
	parts := strings.Split(name, "/")
	location.ingest = len(parts) >= 4 && parts[0] == "ingest" && (parts[2] == "batches" || parts[2] == "idempotency")
	return location, location.ingest
}

func (s *FileStore) packedReceipt(ctx context.Context, key string) ([]byte, error) {
	location, ok := s.receipt(key)
	if !ok {
		return nil, ErrNotFound
	}
	var data []byte
	err := s.withReceiptDB(ctx, location.database, false, func(db *bolt.DB) error {
		return db.View(func(tx *bolt.Tx) error {
			if bucket := tx.Bucket(receiptBucket); bucket != nil {
				if stored := bucket.Get([]byte(location.key)); stored != nil {
					data = bytes.Clone(stored)
					return nil
				}
			}
			return ErrNotFound
		})
	})
	return data, err
}

// existsLocalIngestReceiptKeys checks multiple candidate ingest receipt keys
// against loose files and the tenant's packed receipt DB in a single bbolt
// read transaction without spawning goroutines.
func (s *FileStore) existsLocalIngestReceiptKeys(ctx context.Context, keys []string) ([]bool, error) {
	found := make([]bool, len(keys))
	if len(keys) == 0 {
		return found, nil
	}
	type packedProbe struct {
		index int
		key   string
	}
	var database string
	var packed []packedProbe
	checkedParents := make(map[string]error, 4)
	for i, key := range keys {
		if err := objectContextErr(ctx); err != nil {
			return nil, err
		}
		if err := validateObjectKey(key); err != nil {
			return nil, err
		}
		filename, err := s.path(key)
		if err != nil {
			return nil, err
		}
		parent := path.Dir(filename)
		parentErr, seen := checkedParents[parent]
		if !seen {
			parentErr = s.verifySafeMutationParent(ctx, filename)
			checkedParents[parent] = parentErr
		}
		if parentErr == nil {
			_, ok, statErr := readFileStoreObjectState(filename, false)
			if statErr != nil {
				return nil, statErr
			}
			if ok {
				found[i] = true
				continue
			}
		} else if !errors.Is(parentErr, ErrNotFound) {
			return nil, parentErr
		}
		if loc, ok := s.receipt(key); ok {
			if database == "" {
				database = loc.database
			}
			if loc.database == database {
				packed = append(packed, packedProbe{index: i, key: loc.key})
			} else {
				_, pErr := s.packedReceipt(ctx, key)
				if pErr == nil {
					found[i] = true
				} else if !errors.Is(pErr, ErrNotFound) {
					return nil, pErr
				}
			}
		}
	}
	if len(packed) == 0 || database == "" {
		return found, nil
	}
	release, err := s.beginOperation(ctx, database)
	if err != nil {
		return nil, err
	}
	defer release()
	err = s.withReceiptDB(ctx, database, false, func(db *bolt.DB) error {
		return db.View(func(tx *bolt.Tx) error {
			bucket := tx.Bucket(receiptBucket)
			if bucket == nil {
				return nil
			}
			for _, probe := range packed {
				if bucket.Get([]byte(probe.key)) != nil {
					found[probe.index] = true
				}
			}
			return nil
		})
	})
	if errors.Is(err, ErrNotFound) {
		return found, nil
	}
	return found, err
}

// New ingest receipts go straight into the pack. Existing loose keys keep
// their original CAS path until the maintenance copy is durable.
func (s *FileStore) putReceiptIfPacked(ctx context.Context, key, filename string, data []byte, condition PutCondition) (ObjectMeta, bool, error) {
	location, ok := s.receipt(key)
	if !ok {
		return ObjectMeta{}, false, nil
	}
	if err := s.verifySafeParent(filename); err != nil && !errors.Is(err, ErrNotFound) {
		return ObjectMeta{}, true, err
	}
	if _, err := os.Lstat(filename); err == nil {
		return ObjectMeta{}, false, nil
	} else if !os.IsNotExist(err) {
		return ObjectMeta{}, true, err
	}
	if !location.ingest {
		// Only terminal direct-commit receipts are packed. A replay must find
		// one before it can reserve another pending receipt at the same key.
		stored, err := s.packedReceipt(ctx, key)
		if errors.Is(err, ErrNotFound) {
			return ObjectMeta{}, false, nil
		}
		if err != nil {
			return ObjectMeta{}, true, err
		}
		return ObjectMeta{Key: key, ETag: sha256Hex(stored), Exists: true}, true, ErrConflict
	}
	meta := ObjectMeta{Key: key}
	err := s.withReceiptDB(ctx, location.database, true, func(db *bolt.DB) error {
		return db.Update(func(tx *bolt.Tx) error {
			bucket, err := tx.CreateBucketIfNotExists(receiptBucket)
			if err != nil {
				return err
			}
			name := []byte(location.key)
			if previous := bucket.Get(name); previous != nil {
				meta.Exists, meta.ETag = true, sha256Hex(previous)
			}
			if err := checkCondition(condition, meta.ETag, meta.Exists); err != nil {
				return err
			}
			return bucket.Put(name, data)
		})
	})
	if err == nil {
		meta.Exists, meta.ETag = true, sha256Hex(data)
		s.changed(location.database, "", false)
		s.changed(key, meta.ETag, false)
	}
	return meta, true, err
}

// A new ingest outcome and its idempotency alias share one transaction and
// durability barrier. Existing loose or packed keys use the usual CAS path.
func (s *FileStore) putNewIngestReceiptPair(ctx context.Context, batchKey, aliasKey string, data []byte) (ObjectMeta, bool, error) {
	batch, batchOK := s.receipt(batchKey)
	alias, aliasOK := s.receipt(aliasKey)
	if !batchOK || !aliasOK || !batch.ingest || !alias.ingest || batch.database != alias.database {
		return ObjectMeta{}, false, nil
	}
	release, err := s.beginOperation(ctx, batch.database)
	if err != nil {
		return ObjectMeta{}, false, err
	}
	defer release()
	// Batch paths sort before idempotency paths, as in loose compaction.
	for _, key := range []string{batchKey, aliasKey} {
		unlock, err := s.lockObjectContext(ctx, key)
		if err != nil {
			return ObjectMeta{}, false, err
		}
		defer unlock()
		filename, err := s.path(key)
		if err != nil {
			return ObjectMeta{}, false, err
		}
		if err := s.verifySafeParent(filename); err != nil && !errors.Is(err, ErrNotFound) {
			return ObjectMeta{}, false, err
		}
		if _, err := os.Lstat(filename); !os.IsNotExist(err) {
			return ObjectMeta{}, false, err
		}
	}
	err = s.withReceiptDB(ctx, batch.database, true, func(db *bolt.DB) error {
		return db.Update(func(tx *bolt.Tx) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			bucket, err := tx.CreateBucketIfNotExists(receiptBucket)
			if err != nil {
				return err
			}
			batchName, aliasName := []byte(batch.key), []byte(alias.key)
			if bucket.Get(batchName) != nil || bucket.Get(aliasName) != nil {
				return ErrConflict
			}
			if err := bucket.Put(batchName, data); err != nil {
				return err
			}
			return bucket.Put(aliasName, data)
		})
	})
	if errors.Is(err, ErrConflict) {
		return ObjectMeta{}, false, nil
	}
	if err != nil {
		return ObjectMeta{}, false, err
	}
	meta := ObjectMeta{Key: batchKey, ETag: sha256Hex(data), Exists: true}
	s.changed(batch.database, "", false)
	s.changed(batchKey, meta.ETag, false)
	s.changed(aliasKey, meta.ETag, false)
	return meta, true, nil
}

type packedIngestReceiptItem struct {
	batchKey string
	aliasKey string
	data     []byte
}

// putNewIngestReceiptBatch commits multiple new ingest receipt pairs for the
// same tenant in a single bbolt transaction and single durability barrier.
func (s *FileStore) putNewIngestReceiptBatch(ctx context.Context, items []packedIngestReceiptItem) ([]ObjectMeta, bool, error) {
	if len(items) == 0 {
		return nil, true, nil
	}
	if len(items) == 1 && items[0].aliasKey != "" {
		meta, ok, err := s.putNewIngestReceiptPair(ctx, items[0].batchKey, items[0].aliasKey, items[0].data)
		if !ok || err != nil {
			return nil, ok, err
		}
		return []ObjectMeta{meta}, true, nil
	}
	type resolved struct {
		batchKey string
		aliasKey string
		batch    receiptLocation
		alias    receiptLocation
		hasAlias bool
		data     []byte
	}
	resolvedItems := make([]resolved, len(items))
	var database string
	lockKeys := make([]string, 0, len(items)*2)
	seenKeys := make(map[string]struct{}, len(items)*2)
	for i, item := range items {
		batch, batchOK := s.receipt(item.batchKey)
		if !batchOK || !batch.ingest {
			return nil, false, nil
		}
		if database == "" {
			database = batch.database
		} else if batch.database != database {
			return nil, false, nil
		}
		res := resolved{batchKey: item.batchKey, aliasKey: item.aliasKey, batch: batch, data: item.data}
		if _, dup := seenKeys[item.batchKey]; dup {
			return nil, false, nil
		}
		seenKeys[item.batchKey] = struct{}{}
		lockKeys = append(lockKeys, item.batchKey)
		if item.aliasKey != "" && item.aliasKey != item.batchKey {
			alias, aliasOK := s.receipt(item.aliasKey)
			if !aliasOK || !alias.ingest || alias.database != database {
				return nil, false, nil
			}
			if _, dup := seenKeys[item.aliasKey]; dup {
				return nil, false, nil
			}
			seenKeys[item.aliasKey] = struct{}{}
			res.alias = alias
			res.hasAlias = true
			lockKeys = append(lockKeys, item.aliasKey)
		}
		resolvedItems[i] = res
	}
	release, err := s.beginOperation(ctx, database)
	if err != nil {
		return nil, false, err
	}
	defer release()
	sort.Strings(lockKeys)
	unlocks := make([]func(), 0, len(lockKeys))
	defer func() {
		for i := len(unlocks) - 1; i >= 0; i-- {
			unlocks[i]()
		}
	}()
	checkedParents := make(map[string]struct{}, 4)
	for _, key := range lockKeys {
		unlock, err := s.lockObjectContext(ctx, key)
		if err != nil {
			return nil, false, err
		}
		unlocks = append(unlocks, unlock)
		filename, err := s.path(key)
		if err != nil {
			return nil, false, err
		}
		parent := path.Dir(filename)
		if _, ok := checkedParents[parent]; !ok {
			if err := s.verifySafeParent(filename); err != nil && !errors.Is(err, ErrNotFound) {
				return nil, false, err
			}
			checkedParents[parent] = struct{}{}
		}
		if _, err := os.Lstat(filename); !os.IsNotExist(err) {
			return nil, false, nil
		}
	}
	err = s.withReceiptDB(ctx, database, true, func(db *bolt.DB) error {
		return db.Update(func(tx *bolt.Tx) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			bucket, err := tx.CreateBucketIfNotExists(receiptBucket)
			if err != nil {
				return err
			}
			for _, res := range resolvedItems {
				batchName := []byte(res.batch.key)
				if bucket.Get(batchName) != nil {
					return ErrConflict
				}
				if res.hasAlias && bucket.Get([]byte(res.alias.key)) != nil {
					return ErrConflict
				}
			}
			for _, res := range resolvedItems {
				if err := bucket.Put([]byte(res.batch.key), res.data); err != nil {
					return err
				}
				if res.hasAlias {
					if err := bucket.Put([]byte(res.alias.key), res.data); err != nil {
						return err
					}
				}
			}
			return nil
		})
	})
	if errors.Is(err, ErrConflict) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	metas := make([]ObjectMeta, len(resolvedItems))
	s.changed(database, "", false)
	for i, res := range resolvedItems {
		etag := sha256Hex(res.data)
		metas[i] = ObjectMeta{Key: res.batchKey, ETag: etag, Exists: true}
		s.changed(res.batchKey, etag, false)
		if res.hasAlias {
			s.changed(res.aliasKey, etag, false)
		}
	}
	return metas, true, nil
}

func (s *FileStore) deletePackedReceipt(ctx context.Context, key string, condition PutCondition) error {
	location, ok := s.receipt(key)
	if !ok {
		return checkCondition(condition, "", false)
	}
	dbPath, err := s.path(location.database)
	if err != nil {
		return err
	}
	if err := s.verifySafeParent(dbPath); err != nil {
		if errors.Is(err, ErrNotFound) {
			return checkCondition(condition, "", false)
		}
		return err
	}
	if info, statErr := os.Lstat(dbPath); os.IsNotExist(statErr) {
		return checkCondition(condition, "", false)
	} else if statErr != nil {
		return statErr
	} else if !info.Mode().IsRegular() {
		return ErrReceiptStoreUnavailable
	}
	deleted := false
	err = s.withReceiptDB(ctx, location.database, true, func(db *bolt.DB) error {
		return db.Update(func(tx *bolt.Tx) error {
			bucket := tx.Bucket(receiptBucket)
			if bucket == nil {
				return checkCondition(condition, "", false)
			}
			name := []byte(location.key)
			stored := bucket.Get(name)
			etag := ""
			if stored != nil && condition.IfMatch != "" {
				etag = sha256Hex(stored)
			}
			if err := checkCondition(condition, etag, stored != nil); err != nil {
				return err
			}
			if stored == nil {
				return nil
			}
			deleted = true
			return bucket.Delete(name)
		})
	})
	if err == nil && deleted {
		s.changed(location.database, "", false)
		s.changed(key, "", true)
	}
	return err
}

type packedReceiptDeleteItem struct {
	key  string
	etag string
}

func (s *FileStore) isPackedOnlyReceipt(key string) (string, bool) {
	location, ok := s.receipt(key)
	if !ok || !location.ingest {
		return "", false
	}
	diskPath, err := s.path(key)
	if err != nil {
		return "", false
	}
	if _, statErr := os.Lstat(diskPath); !os.IsNotExist(statErr) {
		return "", false
	}
	return location.database, true
}

func (s *FileStore) deletePackedReceiptsBatch(ctx context.Context, database string, items []packedReceiptDeleteItem) (deleted []string, conflicts []string, err error) {
	if len(items) == 0 || s.receiptPrefix == "" || s.replicatedWrites.Load() {
		return nil, nil, nil
	}
	unlock, err := s.beginOperation(ctx, database)
	if err != nil {
		return nil, nil, err
	}
	defer unlock()
	dbPath, err := s.path(database)
	if err != nil {
		return nil, nil, err
	}
	if err := s.verifySafeParent(dbPath); err != nil {
		if errors.Is(err, ErrNotFound) {
			return nil, nil, nil
		}
		return nil, nil, err
	}
	if info, statErr := os.Lstat(dbPath); os.IsNotExist(statErr) {
		return nil, nil, nil
	} else if statErr != nil {
		return nil, nil, statErr
	} else if !info.Mode().IsRegular() {
		return nil, nil, ErrReceiptStoreUnavailable
	}
	err = s.withReceiptDB(ctx, database, true, func(db *bolt.DB) error {
		return db.Update(func(tx *bolt.Tx) error {
			bucket := tx.Bucket(receiptBucket)
			if bucket == nil {
				return nil
			}
			for _, item := range items {
				if err := ctx.Err(); err != nil {
					return err
				}
				loc, ok := s.receipt(item.key)
				if !ok || loc.database != database {
					continue
				}
				name := []byte(loc.key)
				stored := bucket.Get(name)
				if stored == nil {
					continue
				}
				if item.etag != "" && sha256Hex(stored) != item.etag {
					conflicts = append(conflicts, item.key)
					continue
				}
				if err := bucket.Delete(name); err != nil {
					return err
				}
				deleted = append(deleted, item.key)
			}
			return nil
		})
	})
	if err == nil && len(deleted) > 0 {
		s.changed(database, "", false)
		for _, key := range deleted {
			s.changed(key, "", true)
		}
	}
	return deleted, conflicts, err
}

func (s *FileStore) packedIngestListTarget(prefix string) (database string, start string, ok bool) {
	if s.receiptPrefix == "" || s.replicatedWrites.Load() {
		return "", "", false
	}
	relative, matched := strings.CutPrefix(prefix, s.receiptPrefix)
	if !matched {
		return "", "", false
	}
	tenant, sub, found := strings.Cut(relative, "/")
	if !found || tenant == "" || (sub != "ingest" && !strings.HasPrefix(sub, "ingest/")) {
		return "", "", false
	}
	return s.receiptPrefix + tenant + "/" + receiptDatabase, sub, true
}

// Logical ingest listings (collector history and ingest receipt GC) merge packed
// records under tenants/<id>/ingest/. Tenant-root listings for usage, purge,
// migration and offline archives continue to enumerate physical objects only.
func (s *FileStore) mergePackedIngestPage(ctx context.Context, prefix, after string, limit int, loose []ObjectInfo, next string) ([]ObjectInfo, string, error) {
	database, subPrefix, ok := s.packedIngestListTarget(prefix)
	if !ok {
		return loose, next, nil
	}
	unlock, err := s.beginOperation(ctx, database)
	if err != nil {
		return nil, "", err
	}
	defer unlock()
	base := strings.TrimSuffix(path.Dir(database), "/") + "/"
	start := []byte(subPrefix)
	lower := start
	if value, ok := strings.CutPrefix(after, base); ok && value > string(lower) {
		lower = []byte(value)
	}
	var packed []ObjectInfo
	err = s.withReceiptDB(ctx, database, false, func(db *bolt.DB) error {
		return db.View(func(tx *bolt.Tx) error {
			bucket := tx.Bucket(receiptBucket)
			if bucket == nil {
				return nil
			}
			cursor := bucket.Cursor()
			for k, v := cursor.Seek(lower); k != nil && bytes.HasPrefix(k, start); k, v = cursor.Next() {
				if err := ctx.Err(); err != nil {
					return err
				}
				key := base + string(k)
				if key > after {
					packed = append(packed, ObjectInfo{Key: key, Size: int64(len(v))})
					if limit > 0 && len(packed) > limit {
						break
					}
				}
			}
			return nil
		})
	})
	if err != nil && !errors.Is(err, ErrNotFound) {
		return nil, "", err
	}
	if len(packed) == 0 {
		return loose, next, nil
	}
	merged := append(loose, packed...)
	sort.SliceStable(merged, func(i, j int) bool { return merged[i].Key < merged[j].Key })
	items := merged[:0]
	for _, item := range merged {
		if len(items) == 0 || item.Key != items[len(items)-1].Key {
			items = append(items, item)
		}
	}
	if limit > 0 && (len(items) > limit || next != "") {
		items = items[:min(limit, len(items))]
		next = items[len(items)-1].Key
	}
	return items, next, nil
}
