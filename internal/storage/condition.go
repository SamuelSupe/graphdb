package storage

import "gitlab.jiagouyun.com/guance/graphdb/internal/storage/backend"

func checkCondition(condition PutCondition, currentETag string, exists bool) error {
	return backend.CheckCondition(condition, currentETag, exists)
}
