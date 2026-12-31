package storage

import (
	"errors"
	"fmt"
)

var (
	// ErrVersionBelowRequired indicates a loaded graph or cursor version is older
	// than the caller's min_version freshness requirement.
	ErrVersionBelowRequired = errors.New("version is below required version")
	// ErrGCCheckpointStuck indicates a GC pass failed to make forward cursor progress.
	ErrGCCheckpointStuck = errors.New("gc checkpoint did not advance")
	// ErrManifestCASConflict indicates a manifest compare-and-swap conflict.
	ErrManifestCASConflict = fmt.Errorf("%w: manifest changed", ErrConflict)
)

// VersionBelowRequiredError carries structured visible/required version metadata
// while preserving the historical human-readable error message.
type VersionBelowRequiredError struct {
	Subject         string
	VisibleVersion  int64
	RequiredVersion int64
}

func (e *VersionBelowRequiredError) Error() string {
	subject := e.Subject
	if subject == "" {
		subject = "loaded graph"
	}
	return fmt.Sprintf("%s version %d is below required version %d", subject, e.VisibleVersion, e.RequiredVersion)
}

func (e *VersionBelowRequiredError) Unwrap() error {
	return ErrVersionBelowRequired
}

// CodedError attaches a structured machine error code and retryability flag to
// an underlying error so HTTP/RPC adapters do not rely on English text matching.
type CodedError struct {
	Code      string
	Retryable bool
	Err       error
}

func (e *CodedError) Error() string {
	if e.Err != nil {
		return e.Err.Error()
	}
	return e.Code
}

func (e *CodedError) Unwrap() error {
	return e.Err
}
