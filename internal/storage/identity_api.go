package storage

import "gitlab.jiagouyun.com/guance/graphdb/internal/storage/identity"

func ValidateTenantID(tenantID string) error { return identity.ValidateTenantID(tenantID) }
