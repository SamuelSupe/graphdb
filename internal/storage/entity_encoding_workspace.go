package storage

import (
	"runtime"
	"sort"
	"sync"
	"unsafe"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"github.com/SamuelSupe/graphdb/v3/internal/storage/codec"
	"github.com/SamuelSupe/graphdb/v3/internal/storage/parquetio"
)

const (
	entityEncodingWorkspaceMaxBytes = 64 << 20
	entityEncodingWorkspaceMaxBlock = 256 << 10
	// Allow the byte budget to hold a full set of maximum-sized workspaces.
	entityEncodingWorkspaceMaxItems = entityEncodingWorkspaceMaxBytes / entityEncodingWorkspaceMaxBlock
)

type entityRowPosition struct {
	index int
	shard string
}

// A workspace is exclusively owned by one encoder. Arrow's Append methods copy
// its values, and encoded output never aliases these scratch slices.
type entityEncodingWorkspace struct {
	rows         []entityPageRow
	keys         []string
	order        []entityRowPosition
	shardRowEnds []int64
	charge       *scratchPoolCharge
	cleanup      runtime.Cleanup
}

func (w *entityEncodingWorkspace) capacityBytes() int {
	return int(unsafe.Sizeof(*w)) +
		cap(w.rows)*int(unsafe.Sizeof(entityPageRow{})) +
		cap(w.keys)*int(unsafe.Sizeof("")) +
		cap(w.order)*int(unsafe.Sizeof(entityRowPosition{})) +
		cap(w.shardRowEnds)*int(unsafe.Sizeof(int64(0)))
}

func (w *entityEncodingWorkspace) reset() {
	// Clear the capacity, not just length: a smaller subsequent entity can leave
	// old strings and time.Location pointers above the current high-water mark.
	clear(w.rows[:cap(w.rows)])
	clear(w.keys[:cap(w.keys)])
	clear(w.order[:cap(w.order)])
	clear(w.shardRowEnds[:cap(w.shardRowEnds)])
	w.rows, w.keys, w.order, w.shardRowEnds = w.rows[:0], w.keys[:0], w.order[:0], w.shardRowEnds[:0]
}

// Limits bound idle backing storage; active encoders remain subject to the
// existing admission/memory budgets and never wait for a workspace. sync.Pool
// may discard idle workspaces at any GC. Their separate cleanup tickets return
// the charged capacity asynchronously; until then admission is conservative.
type entityEncodingWorkspacePool struct {
	idle                         sync.Pool
	init                         sync.Once
	budget                       *scratchPoolBudget
	maxBytes, maxBlock, maxItems int
}

var entityEncodingWorkspaces = entityEncodingWorkspacePool{
	maxBytes: entityEncodingWorkspaceMaxBytes,
	maxBlock: entityEncodingWorkspaceMaxBlock,
	maxItems: entityEncodingWorkspaceMaxItems,
}

func (p *entityEncodingWorkspacePool) accounting() *scratchPoolBudget {
	p.init.Do(func() { p.budget = &scratchPoolBudget{} })
	return p.budget
}

func (p *entityEncodingWorkspacePool) get() *entityEncodingWorkspace {
	if value := p.idle.Get(); value != nil {
		w := value.(*entityEncodingWorkspace)
		// Only idle capacity is charged. The ticket stays attached for future
		// puts, avoiding per-use cleanup registration and allocation.
		w.charge.release()
		runtime.KeepAlive(w)
		return w
	}
	// A miss is not proof that all P-local/victim caches are empty: never
	// reset the budget here. GC may still be holding an older workspace.
	return &entityEncodingWorkspace{}
}

func (w *entityEncodingWorkspace) discard() {
	if w.charge != nil {
		w.cleanup.Stop()
		w.charge.release()
		// Stop must see its referent alive, even when only its ticket was
		// needed by the immediately preceding operations.
		runtime.KeepAlive(w)
	}
	*w = entityEncodingWorkspace{}
}

func (p *entityEncodingWorkspacePool) put(w *entityEncodingWorkspace) {
	if w == nil {
		return
	}
	size := w.capacityBytes()
	if size > p.maxBlock || size > p.maxBytes || p.maxItems <= 0 {
		w.discard()
		return
	}
	w.reset()
	budget := p.accounting()
	if w.charge != nil && w.charge.budget != budget {
		// Workspaces normally return to their originating pool. Releasing
		// another pool's ticket must not keep or corrupt its accounting.
		w.discard()
		return
	}
	charge := w.charge
	if charge == nil {
		charge = &scratchPoolCharge{budget: budget}
	}
	if !charge.reserve(size, p.maxBytes, p.maxItems) {
		w.discard()
		return
	}
	if w.charge == nil {
		w.charge = charge
		// The cleanup argument holds only the accounting ticket, never the
		// workspace or its buffers, so sync.Pool can release them at GC.
		w.cleanup = runtime.AddCleanup(w, releaseScratchPoolCharge, charge)
	}
	p.idle.Put(w)
	runtime.KeepAlive(w)
}

func workspaceSortedKeys[V any](w *entityEncodingWorkspace, values map[string]V) []string {
	clear(w.keys)
	if cap(w.keys) < len(values) {
		w.keys = make([]string, 0, len(values))
	} else {
		w.keys = w.keys[:0]
	}
	for key := range values {
		w.keys = append(w.keys, key)
	}
	sort.Strings(w.keys)
	return w.keys
}

func entityPageRowCount(entity graph.Entity) int {
	rowCount := len(entity.Fields) + len(entity.FieldSources) + len(entity.Identity) + len(entity.Sources) + len(entity.MergedFrom)
	if entity.ExistenceSource != nil {
		rowCount++
	}
	return max(1, rowCount)
}

func (w *entityEncodingWorkspace) entityRows(entity graph.Entity) ([]entityPageRow, error) {
	clear(w.rows)
	rowCount := entityPageRowCount(entity)
	if cap(w.rows) < rowCount {
		w.rows = make([]entityPageRow, 0, rowCount)
	} else {
		w.rows = w.rows[:0]
	}
	for i, field := range workspaceSortedKeys(w, entity.Fields) {
		value, err := parquetio.ValueFromAny(entity.Fields[field])
		if err != nil {
			return nil, err
		}
		w.rows = append(w.rows, entityPageRow{Kind: entityPageRowField, Ordinal: i, Key: field, Value: value})
	}
	for i, field := range workspaceSortedKeys(w, entity.FieldSources) {
		w.rows = append(w.rows, entityPageRow{Kind: codec.EntityPageRowFieldSource, Ordinal: i, Key: field, FieldSource: entity.FieldSources[field]})
	}
	for i, key := range workspaceSortedKeys(w, entity.Identity) {
		value, err := parquetio.ValueFromAny(entity.Identity[key])
		if err != nil {
			return nil, err
		}
		w.rows = append(w.rows, entityPageRow{Kind: codec.EntityPageRowIdentity, Ordinal: i, Key: key, Value: value})
	}
	for i, source := range entity.Sources {
		w.rows = append(w.rows, entityPageRow{Kind: entityPageRowSource, Ordinal: i, EntitySource: source})
	}
	for i, mergedFrom := range entity.MergedFrom {
		w.rows = append(w.rows, entityPageRow{Kind: codec.EntityPageRowMergedFrom, Ordinal: i, Value: parquetValue{Kind: parquetValueKindString, StringValue: mergedFrom}})
	}
	if entity.ExistenceSource != nil {
		w.rows = append(w.rows, entityPageRow{Kind: entityPageRowExistenceSource, FieldSource: *entity.ExistenceSource})
	}
	if len(w.rows) == 0 {
		w.rows = append(w.rows, entityPageRow{Kind: entityPageRowMetadata})
	}
	return w.rows, nil
}
