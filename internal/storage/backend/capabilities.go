package backend

import "context"

// StoreCapabilities describes the optional semantics and optimizations
// supported by an ObjectStore backend (including live runtime downgrades).
type StoreCapabilities struct {
	RemoteObjectStore   bool
	ConditionalWrites   bool
	ConditionalGet      bool
	BatchDelete         bool
	DelimiterListing    bool
	RangeRead           bool
	OptimizeIngest      bool
	OptimizeIndex       bool
	ReceiptDirectories  bool
	PipelinedIndexBuild bool
}

// CapabilityProvider may be implemented by ObjectStore backends to advertise
// their capabilities without requiring callers to type-assert concrete types.
type CapabilityProvider interface {
	StoreCapabilities() StoreCapabilities
}

// ObjectLevel represents one shallow directory listing page with collapsed
// child prefixes.
type ObjectLevel struct {
	Files []ObjectInfo
	Dirs  []string
	Next  string
}

// LevelLister may be implemented by ObjectStore backends that support shallow
// delimiter-based directory listing.
type LevelLister interface {
	ListLevel(ctx context.Context, prefix, token string) (ObjectLevel, bool, error)
}

// StrictPageLister may be implemented by ObjectStore backends that can return
// an unfiltered, strictly ordered listing page for absence proofs and GC.
type StrictPageLister interface {
	ListProofPage(ctx context.Context, prefix, after string, limit int) ([]ObjectInfo, string, error)
}
