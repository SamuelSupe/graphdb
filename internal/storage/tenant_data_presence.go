package storage

import (
	"context"
	"strings"
)

func (s *TenantStore) tenantDataExists(ctx context.Context, tenantID string) (bool, error) {
	prefix := s.tenantObjectPrefix(tenantID)
	return objectPrefixMatches(ctx, s.Objects, prefix, func(object ObjectInfo) bool {
		return tenantDataObject(strings.TrimPrefix(object.Key, prefix))
	})
}

func tenantDataObject(relativeKey string) bool {
	// Coordinators also persist the restore task itself under control-archives.
	// Classify a recognized archive by its original key, keeping unknown files.
	if archive, ok := strings.CutPrefix(relativeKey, controlArchivesDirName+"/"); ok {
		if key, _, _, valid := parseControlArchiveEntry(archive); valid {
			relativeKey = key
		}
	}
	return relativeKey != "" &&
		!strings.HasPrefix(relativeKey, "control/") &&
		!strings.HasPrefix(relativeKey, "coordination/") &&
		!strings.HasPrefix(relativeKey, "tasks/")
}
