package storage

import (
	"encoding/base32"
	"path"
	"strconv"
	"strings"
)

const flatIndexObjectPrefix = "flat1_"

var flatIndexObjectEncoding = base32.HexEncoding.WithPadding(base32.NoPadding)

// Reversible names let orphan GC validate the same logical identity as the
// legacy layout, without a separate mapping file (or another inode per object).
// Lowercase base32 avoids case-folding aliases on supported local filesystems.
// Long names retain the old path instead of exceeding filesystem NAME_MAX.
func flatIndexObjectName(relative string) (string, bool) {
	if len(flatIndexObjectPrefix)+flatIndexObjectEncoding.EncodedLen(len(relative))+len(".parquet") > 255 || !flattenableIndexObject(relative) {
		return "", false
	}
	name := flatIndexObjectPrefix + strings.ToLower(flatIndexObjectEncoding.EncodeToString([]byte(relative))) + ".parquet"
	return name, true
}

func flattenableIndexObject(relative string) bool {
	if relative == "" || strings.ContainsAny(relative, "\\\x00") || path.Clean(relative) != relative || strings.HasPrefix(relative, "/") {
		return false
	}
	p := strings.Split(relative, "/")
	for _, part := range p {
		if part == "" || strings.HasPrefix(part, ".") {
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

func (s *TenantStore) parquetVersionObjectKey(tenantID string, version int64, relative string) string {
	if s.WriteIndexFlatLayout {
		if name, ok := flatIndexObjectName(relative); ok {
			return path.Join(s.parquetVersionPrefix(tenantID, version), name)
		}
	}
	return path.Join(s.parquetVersionPrefix(tenantID, version), relative)
}

// Historical cursors can outlive a change in write policy. Mark and read both
// catalog aliases; the fixed catalog.parquet first-publication path is retained.
func (s *TenantStore) indexCatalogVersionHashKeys(tenantID string, version int64, hash string) []string {
	if hash == "" {
		return []string{s.indexCatalogVersionKey(tenantID, version)}
	}
	relative := path.Join("catalogs", objectSegment(hash)+".parquet")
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
