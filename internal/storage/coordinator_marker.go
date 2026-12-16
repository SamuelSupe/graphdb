package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"time"
)

const coordinationMarkerLayoutVersion = 1
const packedReceiptMarkerLayoutVersion = 2

type coordinationMarker struct {
	LayoutVersion int       `json:"layout_version"`
	Backend       string    `json:"backend"`
	Namespace     string    `json:"namespace"`
	UpdatedAt     time.Time `json:"updated_at"`
}

func decodeCoordinationMarker(data []byte) (coordinationMarker, error) {
	var marker coordinationMarker
	if err := json.Unmarshal(data, &marker); err != nil {
		return coordinationMarker{}, fmt.Errorf("decode coordination marker: %w", err)
	}
	if marker.LayoutVersion != coordinationMarkerLayoutVersion &&
		(marker.LayoutVersion != packedReceiptMarkerLayoutVersion || marker.Backend != "local") {
		return coordinationMarker{}, fmt.Errorf(
			"unsupported coordination marker layout version %d",
			marker.LayoutVersion,
		)
	}
	return marker, nil
}

func (s *TenantStore) coordinationMarkerKey() string {
	return path.Join(s.Prefix, "coordination", "mode.json")
}

func (s *TenantStore) EnsureLocalWriterAllowed(ctx context.Context) error {
	// Guard against split-brain when an s3cas (non-coordinated) writer opens a
	// prefix actively owned by an embedded/remote/raft coordinator.
	cs := FindCoordinatedObjectStore(s.Objects)
	checkOwner := func() error {
		if owner, active, err := ActiveCoordOwner(ctx, s.Objects, s.Prefix); err != nil {
			return fmt.Errorf("check coordinator owner marker: %w", err)
		} else if active && owner.ClusterID != S3CASCoordClusterID {
			return fmt.Errorf("%w: cannot open prefix %q in s3cas mode while owned by %s coordinator cluster %q (instance=%q)",
				ErrCoordOwnerConflict, cleanPrefix(s.Prefix), owner.Mode, owner.ClusterID, owner.InstanceID)
		}
		return nil
	}
	checkMarker := func(store ObjectStore) error {
		data, err := store.Get(ctx, s.coordinationMarkerKey())
		if errors.Is(err, ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		marker, err := decodeCoordinationMarker(data)
		if err != nil {
			return err
		}
		if marker.Backend == "postgres" {
			return fmt.Errorf("writer is disabled: object prefix is managed by legacy PostgreSQL coordinator namespace %q", marker.Namespace)
		}
		if marker.LayoutVersion == packedReceiptMarkerLayoutVersion {
			return fmt.Errorf("object prefix contains 2.x local packed-receipt marker; use a clean 3.0 object-storage prefix or restore from backup")
		}
		return nil
	}
	if cs == nil {
		if s.s3IngestOptimizations {
			// Both startup guards are read-only. Preserve owner error
			// precedence and require both probes before starting a writer.
			mode := make(chan error, 1)
			go func() { mode <- checkMarker(s.Objects) }()
			ownerErr, markerErr := checkOwner(), <-mode
			if ownerErr != nil {
				return ownerErr
			}
			return markerErr
		}
		if err := checkOwner(); err != nil {
			return err
		}
	}
	if err := checkMarker(s.Objects); err != nil {
		return err
	}
	// In coordinated mode, s.Objects routes coordination/mode.json to coord KV only;
	// also inspect the underlying S3/blob store so legacy 2.x PostgreSQL / packed-receipt
	// prefixes cannot bypass the marker guard.
	if cs != nil && cs.Blobs() != nil {
		if err := checkMarker(cs.Blobs()); err != nil {
			return err
		}
	}
	return nil
}

func (s *TenantStore) EnsureLocalMigrationAllowed(ctx context.Context) error {
	return s.EnsureLocalWriterAllowed(ctx)
}
