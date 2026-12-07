package storage

import (
	"context"
	"encoding/base32"
	"path"
	"strconv"
	"strings"

	"gitlab.jiagouyun.com/guance/graphdb/internal/storage/identity"
)

// IndexWriteLayout is part of a replicated command. A false setting is
// explicit too: replay must not substitute this process's startup defaults.
type IndexWriteLayout struct {
	WriteIndexFlatLayout         bool `json:"flat"`
	WriteIndexIncrementalPacking bool `json:"incremental_packing"`
}

type parquetIndexLayout struct {
	Prefix string
	IndexWriteLayout
	WriteEntityRecords     bool
	EntityPagePackMaxBytes int64
}

type replicatedIndexLayoutKey struct{}

// ReplicatedIndexLayoutContext pins the writer's policy for this command and
// its workers, without changing the defaults used by concurrent operations.
func ReplicatedIndexLayoutContext(ctx context.Context, layout IndexWriteLayout) context.Context {
	return context.WithValue(ctx, replicatedIndexLayoutKey{}, layout)
}

func (s *TenantStore) indexLayoutFor(ctx context.Context) parquetIndexLayout {
	layout := s.parquetIndexLayout
	if recorded, ok := ctx.Value(replicatedIndexLayoutKey{}).(IndexWriteLayout); ok {
		layout.IndexWriteLayout = recorded
	}
	return layout
}

const flatIndexObjectPrefix = "flat1_"

var flatIndexObjectEncoding = base32.HexEncoding.WithPadding(base32.NoPadding)

// Reversible names let orphan GC validate the same logical identity as the
// legacy layout, without a separate mapping file (or another inode per object).
// Lowercase base32 avoids case-folding aliases on supported local filesystems.
// Long names retain the old path instead of exceeding filesystem NAME_MAX.
func flatIndexObjectName(relative string) (string, bool) {
	if len(flatIndexObjectPrefix)+flatIndexObjectEncoding.EncodedLen(len(relative))+len(".parquet") > 255 || !validParquetObjectSuffix(relative, false) {
		return "", false
	}
	name := flatIndexObjectPrefix + strings.ToLower(flatIndexObjectEncoding.EncodeToString([]byte(relative))) + ".parquet"
	return name, true
}

// Nested layouts also allow dot-prefixed business names that cannot be flattened.
func validParquetObjectSuffix(relative string, allowDotNames bool) bool {
	if relative == "" || strings.ContainsAny(relative, "\\\x00") {
		return false
	}
	p := strings.Split(relative, "/")
	for _, part := range p {
		if part == "" || part == "." || part == ".." || (!allowDotNames && strings.HasPrefix(part, ".")) {
			return false
		}
	}
	if !strings.HasSuffix(p[len(p)-1], ".parquet") || p[len(p)-1] == ".parquet" {
		return false
	}
	switch p[0] {
	case "catalogs":
		return len(p) == 2
	case "fields":
		return len(p) == 3 || (len(p) == 5 && p[3] == "shards")
	case "entities":
		return (len(p) == 3 && p[1] == "pages") || (len(p) == 4 && p[1] == "pages" && p[2] == "packs")
	case "edges":
		return len(p) == 3 || (len(p) == 4 && p[2] == "packs")
	default:
		return false
	}
}

func decodeFlatIndexObjectName(name string) (string, bool) {
	if !strings.HasPrefix(name, flatIndexObjectPrefix) || !strings.HasSuffix(name, ".parquet") || len(name) > 255 {
		return "", false
	}
	encoded := strings.TrimSuffix(strings.TrimPrefix(name, flatIndexObjectPrefix), ".parquet")
	data, err := flatIndexObjectEncoding.DecodeString(strings.ToUpper(encoded))
	if err != nil {
		return "", false
	}
	relative := string(data)
	canonical, ok := flatIndexObjectName(relative)
	return relative, ok && canonical == name
}

// Normalize for identity/GC/classification and legacy implicit-key fallbacks.
// Explicit catalog object keys always stay physical, regardless of write policy.
func logicalParquetObjectKey(key string) string {
	dir, name := path.Split(key)
	if !strings.HasPrefix(name, flatIndexObjectPrefix) {
		return key
	}
	marker := "/indexes/parquet/versions/v"
	pos := strings.LastIndex(dir, marker)
	if pos < 0 {
		return key
	}
	version := strings.TrimSuffix(dir[pos+len(marker):], "/")
	if v, err := strconv.ParseInt(version, 10, 64); err != nil || v < 0 {
		return key
	}
	if relative, ok := decodeFlatIndexObjectName(name); ok {
		return dir + relative
	}
	return key
}

func (s parquetIndexLayout) parquetVersionObjectKey(tenantID string, version int64, relative string) string {
	if s.WriteIndexFlatLayout {
		if name, ok := flatIndexObjectName(relative); ok {
			return path.Join(s.parquetVersionPrefix(tenantID, version), name)
		}
	}
	return path.Join(s.parquetVersionPrefix(tenantID, version), relative)
}

// Historical cursors can outlive a change in write policy. Mark and read both
// catalog aliases; the fixed catalog.parquet first-publication path is retained.
func (s parquetIndexLayout) indexCatalogVersionHashKeys(tenantID string, version int64, hash string) []string {
	if hash == "" {
		return []string{s.indexCatalogVersionKey(tenantID, version)}
	}
	relative := path.Join("catalogs", identity.ObjectSegment(hash)+".parquet")
	legacy := path.Join(s.parquetVersionPrefix(tenantID, version), relative)
	name, ok := flatIndexObjectName(relative)
	if !ok {
		return []string{legacy}
	}
	flat := path.Join(s.parquetVersionPrefix(tenantID, version), name)
	if s.WriteIndexFlatLayout {
		return []string{flat, legacy}
	}
	return []string{legacy, flat}
}
