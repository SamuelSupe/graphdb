package storage

// Construct the legacy nested path only for catalogs with no explicit key.
func (s parquetIndexLayout) entityPageObjectKey(tenantID string, version int64, spec EntityPageSpec) string {
	if object, ok := firstIndexObject(spec.Objects, "page", IndexObject{}); ok {
		return object.Key
	}
	return logicalParquetObjectKey(s.parquetEntityPageVersionKey(tenantID, version, spec.Shard))
}

func firstIndexObjectKey(objects []IndexObject, role string, fallback string) string {
	// Catalogs without explicit object keys predate flat writes. Their implicit
	// paths remain nested regardless of this process's current write policy.
	object, ok := firstIndexObject(objects, role, IndexObject{})
	if !ok {
		return logicalParquetObjectKey(fallback)
	}
	return object.Key
}

func firstIndexObject(objects []IndexObject, role string, fallback IndexObject) (IndexObject, bool) {
	for _, object := range objects {
		if object.Role == role && object.Key != "" {
			return object, true
		}
	}
	for _, object := range objects {
		if object.Key != "" {
			return object, true
		}
	}
	return fallback, fallback.Key != ""
}
