package storage

import "reflect"

func sameTenantMigrationLocation(
	source ObjectStore,
	sourcePrefix string,
	target ObjectStore,
	targetPrefix string,
) bool {
	if sourcePrefix != targetPrefix {
		return false
	}
	source = unwrapTenantMigrationStore(source)
	target = unwrapTenantMigrationStore(target)
	switch sourceStore := source.(type) {
	case *MemoryStore:
		targetStore, ok := target.(*MemoryStore)
		return ok && sourceStore == targetStore
	case *S3Store:
		targetStore, ok := target.(*S3Store)
		return ok && sourceStore.bucket == targetStore.bucket && sourceStore.endpoint == targetStore.endpoint
	}
	sourceValue := reflect.ValueOf(source)
	targetValue := reflect.ValueOf(target)
	return sourceValue.IsValid() &&
		targetValue.IsValid() &&
		sourceValue.Type() == targetValue.Type() &&
		sourceValue.Kind() == reflect.Pointer &&
		sourceValue.Pointer() == targetValue.Pointer()
}

func unwrapTenantMigrationStore(store ObjectStore) ObjectStore {
	for store != nil {
		unwrapper, ok := store.(objectStoreUnwrapper)
		if !ok {
			return store
		}
		next := unwrapper.UnwrapObjectStore()
		if next == nil || next == store {
			return store
		}
		store = next
	}
	return nil
}
