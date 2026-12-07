package storage

import "gitlab.jiagouyun.com/guance/graphdb/internal/storage/backend"

type MemoryStore = backend.MemoryStore

func NewMemoryStore() *MemoryStore {
	return backend.NewMemoryStore()
}
