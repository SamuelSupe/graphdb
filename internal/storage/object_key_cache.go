package storage

import (
	"context"
	"strings"
)

const maxObjectKeyCacheEntries = 100_000

func (s *TenantStore) objectKeyMayExist(ctx context.Context, key string) (bool, error) {
	s.objectKeyMu.Lock()
	_, ok := s.objectKeyCache[key]
	s.objectKeyMu.Unlock()
	if ok {
		return true, nil
	}

	exists, err := objectExists(withExpectedObjectNotFound(ctx), s.Objects, key)
	if err != nil {
		// The caller will perform the authoritative Get and return its richer
		// error. Failing open here avoids turning a transient HEAD limitation
		// into a false cache miss.
		return true, nil
	}
	if !exists {
		return false, nil
	}
	s.markObjectKeyCached(key)
	return true, nil
}

func (s *TenantStore) markObjectKeyCached(key string) {
	s.recordObjectKeySize(key, 0)
}

func (s *TenantStore) recordObjectKeySize(key string, size int64) {
	s.objectKeyMu.Lock()
	defer s.objectKeyMu.Unlock()
	if s.objectKeyCache == nil {
		s.objectKeyCache = map[string]struct{}{}
	}
	if _, exists := s.objectKeyCache[key]; !exists && len(s.objectKeyCache) >= maxObjectKeyCacheEntries {
		s.resetObjectKeyCacheLocked()
	}
	if _, exists := s.objectKeyCache[key]; !exists {
		s.objectKeyCache[key] = struct{}{}
		s.indexObjectKeyLocked(key)
	}
	if size > 0 {
		if s.objectKeySizes == nil {
			s.objectKeySizes = map[string]int64{}
		}
		s.objectKeySizes[key] = size
	}
}

func (s *TenantStore) populateIndexCatalogSizes(catalog *IndexCatalog) {
	if catalog == nil {
		return
	}
	s.objectKeyMu.Lock()
	defer s.objectKeyMu.Unlock()
	if len(s.objectKeySizes) == 0 {
		return
	}
	fill := func(objects []IndexObject) {
		for i := range objects {
			if objects[i].Size <= 0 && objects[i].Key != "" {
				if sz := s.objectKeySizes[objects[i].Key]; sz > 0 {
					objects[i].Size = sz
				}
			}
		}
	}
	for i := range catalog.Indexes {
		fill(catalog.Indexes[i].Objects)
	}
	for i := range catalog.EdgeShards {
		fill(catalog.EdgeShards[i].Objects)
	}
	for i := range catalog.EntityPages {
		fill(catalog.EntityPages[i].Objects)
	}
}

func (s *TenantStore) populateReverseIndexCatalogSizes(catalog *ReverseIndexCatalog) {
	if catalog == nil {
		return
	}
	s.objectKeyMu.Lock()
	defer s.objectKeyMu.Unlock()
	if len(s.objectKeySizes) == 0 {
		return
	}
	for i := range catalog.EdgeShards {
		for j := range catalog.EdgeShards[i].Objects {
			obj := &catalog.EdgeShards[i].Objects[j]
			if obj.Size <= 0 && obj.Key != "" {
				if sz := s.objectKeySizes[obj.Key]; sz > 0 {
					obj.Size = sz
				}
			}
		}
	}
}

func (s *TenantStore) resetObjectKeyCache() {
	s.objectKeyMu.Lock()
	defer s.objectKeyMu.Unlock()
	s.resetObjectKeyCacheLocked()
}

func (s *TenantStore) resetObjectKeyCacheLocked() {
	s.objectKeyCache = map[string]struct{}{}
	s.objectKeySizes = map[string]int64{}
	s.objectKeyPrefixes = map[string]map[string]struct{}{}
	s.objectKeyIndexed = 0
}

func (s *TenantStore) objectKeyBucket(key string) string {
	tenantsPrefix := "tenants/"
	if s.Prefix != "" {
		tenantsPrefix = s.Prefix + "/tenants/"
	}
	if !strings.HasPrefix(key, tenantsPrefix) {
		return ""
	}
	rest := key[len(tenantsPrefix):]
	idx := strings.IndexByte(rest, '/')
	if idx <= 0 {
		return ""
	}
	return key[:len(tenantsPrefix)+idx+1]
}

func (s *TenantStore) indexObjectKeyLocked(key string) {
	if s.objectKeyPrefixes == nil {
		s.objectKeyPrefixes = map[string]map[string]struct{}{}
	}
	bucket := s.objectKeyBucket(key)
	keys := s.objectKeyPrefixes[bucket]
	if keys == nil {
		keys = map[string]struct{}{}
		s.objectKeyPrefixes[bucket] = keys
	}
	if _, exists := keys[key]; !exists {
		keys[key] = struct{}{}
		s.objectKeyIndexed++
	}
}

func (s *TenantStore) deleteObjectKeyCached(key string) {
	s.objectKeyMu.Lock()
	defer s.objectKeyMu.Unlock()
	if _, exists := s.objectKeyCache[key]; !exists {
		return
	}
	delete(s.objectKeyCache, key)
	delete(s.objectKeySizes, key)
	bucket := s.objectKeyBucket(key)
	if keys, ok := s.objectKeyPrefixes[bucket]; ok {
		if _, exists := keys[key]; exists {
			delete(keys, key)
			s.objectKeyIndexed--
			if len(keys) == 0 {
				delete(s.objectKeyPrefixes, bucket)
			}
		}
	}
}

func (s *TenantStore) clearObjectKeyPrefix(prefix string) {
	s.objectKeyMu.Lock()
	defer s.objectKeyMu.Unlock()
	if prefix == "" {
		s.resetObjectKeyCacheLocked()
		return
	}
	if s.objectKeyIndexed == len(s.objectKeyCache) && s.objectKeyBucket(prefix) == prefix {
		if keys, ok := s.objectKeyPrefixes[prefix]; ok {
			for key := range keys {
				delete(s.objectKeyCache, key)
				delete(s.objectKeySizes, key)
			}
			s.objectKeyIndexed -= len(keys)
			delete(s.objectKeyPrefixes, prefix)
		}
		return
	}
	for key := range s.objectKeyCache {
		if strings.HasPrefix(key, prefix) {
			delete(s.objectKeyCache, key)
			delete(s.objectKeySizes, key)
			bucket := s.objectKeyBucket(key)
			if keys, ok := s.objectKeyPrefixes[bucket]; ok {
				if _, exists := keys[key]; exists {
					delete(keys, key)
					s.objectKeyIndexed--
					if len(keys) == 0 {
						delete(s.objectKeyPrefixes, bucket)
					}
				}
			}
		}
	}
}
