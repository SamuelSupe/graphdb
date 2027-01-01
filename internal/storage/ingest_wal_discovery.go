package storage

import (
	"context"
	"strings"

	"github.com/SamuelSupe/graphdb/v3/internal/coord"
)

// Stream IDs are single escaped path components. Ask S3 to collapse each
// stream, including our own potentially huge segment history, to one prefix.
// The resulting lease keys are candidates only: recovery always fetches
// the lease and claims it before inspecting live records.
func scanWALWriterPrefixes(ctx context.Context, objects ObjectStore, prefix string, visit func([]ObjectInfo) error) (bool, error) {
	var token string
	for {
		var page []ObjectInfo
		var next string
		var supported bool
		err := withListPage(ctx, objects, prefix, func(ctx context.Context, inner ObjectStore) error {
			if cs, ok := inner.(*CoordinatedObjectStore); ok {
				// Lease objects in this mode are synthesized exclusively
				// from coordinator leases. Listing S3 segments adds no keys.
				inspector, ok := cs.Coord().(coord.Inspector)
				if !ok {
					return nil
				}
				ns := coord.WALLeaseNamespace(cs.prefix, "")
				leases, err := inspector.ListLeases(ctx, ns)
				if err != nil {
					return translateCoordErr(err)
				}
				for _, l := range leases {
					id, ok := strings.CutPrefix(l.Namespace, ns)
					if !ok || id == "" || id == "." || id == ".." || strings.Contains(id, "/") {
						return nil
					}
					page = append(page, ObjectInfo{Key: prefix + id + "/" + ingestWALLeaseObject})
				}
				supported = true
				return nil
			}
			lister, ok := inner.(LevelLister)
			if !ok {
				return nil
			}
			level, ok, err := lister.ListLevel(ctx, prefix, token)
			if err != nil || !ok {
				return err
			}
			for _, dir := range level.Dirs {
				page = append(page, ObjectInfo{Key: dir + ingestWALLeaseObject})
			}
			next = level.Next
			supported = true
			return nil
		})
		if err != nil || !supported {
			return false, err
		}
		if err := visit(page); err != nil {
			return false, err
		}
		if next == "" {
			return true, nil
		}
		token = next
	}
}
