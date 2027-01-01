package graph

import (
	"fmt"
	"sort"
	"sync"
	"time"
)

type fieldValueIndex = ShardedMap[*ShardedMap[struct{}]]

type Graph struct {
	Version  int64
	CITypes  map[string]CIType
	Entities *ShardedMap[Entity]

	RelationTypes map[string]RelationType
	Edges         *ShardedMap[Edge]

	out                   *ShardedMap[*ShardedMap[struct{}]]
	in                    *ShardedMap[*ShardedMap[struct{}]]
	edgeAliasIndex        *ShardedMap[*ShardedMap[struct{}]]
	edgeTypeIndex         *ShardedMap[*ShardedMap[struct{}]]
	entityAliasIndex      *ShardedMap[*ShardedMap[struct{}]]
	kindCounts            map[string]int
	kindEntityIDs         *ShardedMap[*ShardedMap[struct{}]]
	nonScalarFields       *ShardedMap[int]
	fieldIndex            map[string]map[string]*fieldValueIndex
	identityIndex         map[string]*ShardedMap[string]
	legacyIdentity        bool
	entityPartitions      *entityPartitions
	entityPartitionsMu    sync.Mutex
	cow                   *copyOnWriteState
	entityOrder           map[string][]string
	entityOrderMu         sync.Mutex
	entityOrderBytes      int64
	entityOrderShared     bool
	fieldIndexOrder       map[fieldIndexOrderKey][]string
	fieldIndexOrderBytes  int64
	fieldIndexOrderShared bool
	fieldValueOrder       map[fieldValueOrderKey]fieldValueOrder
	fieldValueOrderBytes  int64
	fieldValueOrderShared bool
	fieldSortOrder        map[fieldSortOrderKey][]string
	fieldSortOrderBytes   int64
	fieldSortOrderShared  bool
	fieldIndexOrderMu     sync.Mutex
	neighborOrder         map[string][]neighborRef
	neighborOrderMu       sync.Mutex
	neighborOrderBytes    int64
	neighborOrderShared   bool

	contentFingerprint      [32]byte
	contentFingerprintReady bool
	contentFingerprintMu    sync.Mutex
	logicalHashCache        *logicalHashCache
	logicalHashMu           sync.Mutex
}

func New() *Graph {
	return NewWithOptions(GraphOptions{})
}

func NewWithOptions(opts GraphOptions) *Graph {
	g := &Graph{
		CITypes:       map[string]CIType{},
		Entities:      NewShardedMap[Entity](),
		RelationTypes: map[string]RelationType{},
		Edges:         NewShardedMap[Edge](),
	}
	preset := opts.RelationPreset
	if preset == "" {
		preset = DefaultSchemaPreset()
	}
	if preset == SchemaPresetCMDBV1 {
		for _, relationType := range StandardRelationTypes() {
			g.RelationTypes[relationType.Name] = relationType
		}
	}
	for _, relationType := range opts.CustomRelationTypes {
		if normalized, err := normalizeRelationType(relationType); err == nil {
			g.RelationTypes[normalized.Name] = normalized
		}
	}
	g.rebuildIndexes()
	return g
}

func FromSnapshot(snapshot Snapshot) (*Graph, error) {
	g, _, err := fromSnapshot(snapshot, false)
	return g, err
}

func FromSnapshotDroppingMissingRelationTypeEdges(snapshot Snapshot) (*Graph, []Edge, error) {
	return fromSnapshot(snapshot, true)
}

func fromSnapshot(snapshot Snapshot, dropMissing bool) (*Graph, []Edge, error) {
	if snapshot.Version < 0 {
		return nil, nil, fmt.Errorf("invalid negative snapshot version %d", snapshot.Version)
	}
	g := New()
	g.Version = snapshot.Version
	if snapshot.RelationTypes != nil {
		// Explicit relation-type snapshot (including empty non-nil slice when all
		// standard relation types were deleted) is authoritative; nil retains
		// StandardRelationTypes() for shorthand callers and legacy snapshots (P0-R7-22).
		g.RelationTypes = map[string]RelationType{}
	}
	for _, ciType := range snapshot.CITypes {
		normalized, err := normalizeCIType(ciType)
		if err != nil {
			return nil, nil, err
		}
		if _, exists := g.CITypes[normalized.Name]; exists {
			return nil, nil, fmt.Errorf("snapshot contains duplicate ci type %q", normalized.Name)
		}
		g.CITypes[normalized.Name] = normalized
	}
	if err := g.validateCITypes(); err != nil {
		return nil, nil, err
	}
	for _, relationType := range snapshot.RelationTypes {
		normalized, err := normalizeRelationType(relationType)
		if err != nil {
			return nil, nil, err
		}
		if _, exists := g.RelationTypes[normalized.Name]; exists {
			return nil, nil, fmt.Errorf("snapshot contains duplicate relation type %q", normalized.Name)
		}
		g.RelationTypes[normalized.Name] = normalized
	}
	for _, entity := range snapshot.Entities {
		if entity.Version < 0 || entity.Version > snapshot.Version {
			return nil, nil, fmt.Errorf("entity %q version %d is outside snapshot version %d", entity.ID, entity.Version, snapshot.Version)
		}
		normalized, err := normalizeStoredEntity(entity)
		if err != nil {
			return nil, nil, err
		}
		if _, exists := g.Entities.Get(normalized.ID); exists {
			return nil, nil, fmt.Errorf("snapshot contains duplicate entity %q", normalized.ID)
		}
		g.Entities.Set(normalized.ID, normalized)
	}
	entityAliases, err := g.canonicalizeEntitySet(snapshot.Version, snapshotVersionTime(snapshot))
	if err != nil {
		return nil, nil, err
	}
	if len(g.CITypes) > 0 && g.Entities.Len() > 0 {
		if err := g.validateEntitiesAgainstCITypesForKinds(nil); err != nil {
			return nil, nil, err
		}
	}
	edges := make([]Edge, 0, len(snapshot.Edges))
	for _, edge := range snapshot.Edges {
		if edge.Version < 0 || edge.Version > snapshot.Version {
			return nil, nil, fmt.Errorf("edge %q version %d is outside snapshot version %d", edge.ID, edge.Version, snapshot.Version)
		}
		normalized, err := normalizeEdge(edge)
		if err != nil {
			return nil, nil, err
		}
		if id := entityAliases[normalized.From]; id != "" {
			normalized.From = id
		}
		if id := entityAliases[normalized.To]; id != "" {
			normalized.To = id
		}
		edges = append(edges, normalized)
	}
	g.Edges, _, err = mergeEdgeList(edges, snapshot.Version, snapshotVersionTime(snapshot))
	if err != nil {
		return nil, nil, err
	}
	dropped := []Edge{}
	if dropMissing {
		for id, edge := range g.Edges.All() {
			if _, ok := g.RelationTypes[edge.Type]; !ok {
				dropped = append(dropped, copyEdge(edge))
				g.Edges.Delete(id)
			}
		}
		sort.Slice(dropped, func(i, j int) bool { return dropped[i].ID < dropped[j].ID })
	}
	for id, edge := range g.Edges.All() {
		g.addEdgeToIndexes(id, edge)
	}
	if err := g.validateAllEdges(); err != nil {
		return nil, nil, err
	}
	return g, dropped, nil
}

func (g *Graph) Clone() *Graph {
	fingerprint, fingerprintReady := g.contentFingerprintState()
	logicalHashCache := g.shareLogicalHashCache()
	clone := &Graph{
		Version:                 g.Version,
		CITypes:                 map[string]CIType{},
		Entities:                NewShardedMap[Entity](),
		RelationTypes:           map[string]RelationType{},
		Edges:                   NewShardedMap[Edge](),
		out:                     cloneNestedIndex(g.out),
		in:                      cloneNestedIndex(g.in),
		edgeAliasIndex:          cloneNestedIndex(g.edgeAliasIndex),
		edgeTypeIndex:           cloneNestedIndex(g.edgeTypeIndex),
		entityAliasIndex:        cloneNestedIndex(g.entityAliasIndex),
		kindCounts:              shallowCopyMap(g.kindCounts),
		kindEntityIDs:           cloneNestedIndex(g.kindEntityIDs),
		nonScalarFields:         g.nonScalarFields.Clone(),
		fieldIndex:              copyFieldIndex(g.fieldIndex),
		identityIndex:           copyStringMap(g.identityIndex),
		legacyIdentity:          g.legacyIdentity,
		contentFingerprint:      fingerprint,
		contentFingerprintReady: fingerprintReady,
		logicalHashCache:        logicalHashCache,
		entityPartitions:        g.inheritedEntityPartitions(),
	}
	for name, ciType := range g.CITypes {
		clone.CITypes[name] = copyCIType(ciType)
	}
	for id, entity := range g.Entities.All() {
		clone.Entities.Set(id, copyEntity(entity))
	}
	for name, relationType := range g.RelationTypes {
		clone.RelationTypes[name] = copyRelationType(relationType)
	}
	for id, edge := range g.Edges.All() {
		clone.Edges.Set(id, copyEdge(edge))
	}
	clone.inheritReadOrder(g)
	return clone
}

func snapshotVersionTime(snapshot Snapshot) time.Time {
	for _, edge := range snapshot.Edges {
		if !edge.UpdatedAt.IsZero() {
			return edge.UpdatedAt
		}
	}
	for _, entity := range snapshot.Entities {
		if !entity.UpdatedAt.IsZero() {
			return entity.UpdatedAt
		}
	}
	return time.Time{}
}

func (g *Graph) Snapshot() Snapshot { return g.snapshot(true) }

// SnapshotForStorage borrows nested values from an immutable graph. Callers must
// keep the graph alive and must not mutate any nested values in the snapshot.
func (g *Graph) SnapshotForStorage() Snapshot { return g.snapshot(false) }

func (g *Graph) snapshot(copyValues bool) Snapshot {
	snapshot := Snapshot{
		Version:       g.Version,
		CITypes:       make([]CIType, 0, len(g.CITypes)),
		Entities:      make([]Entity, 0, g.Entities.Len()),
		RelationTypes: make([]RelationType, 0, len(g.RelationTypes)),
		Edges:         make([]Edge, 0, g.Edges.Len()),
	}
	for _, ciType := range g.CITypes {
		if copyValues {
			ciType = copyCIType(ciType)
		}
		snapshot.CITypes = append(snapshot.CITypes, ciType)
	}
	for _, entity := range g.Entities.All() {
		if copyValues {
			entity = copyEntity(entity)
		}
		snapshot.Entities = append(snapshot.Entities, entity)
	}
	for _, relationType := range g.RelationTypes {
		if copyValues {
			relationType = copyRelationType(relationType)
		}
		snapshot.RelationTypes = append(snapshot.RelationTypes, relationType)
	}
	for _, edge := range g.Edges.All() {
		if copyValues {
			edge = copyEdge(edge)
		}
		snapshot.Edges = append(snapshot.Edges, edge)
	}
	sort.Slice(snapshot.CITypes, func(i, j int) bool {
		return snapshot.CITypes[i].Name < snapshot.CITypes[j].Name
	})
	sort.Slice(snapshot.Entities, func(i, j int) bool {
		return snapshot.Entities[i].ID < snapshot.Entities[j].ID
	})
	sort.Slice(snapshot.RelationTypes, func(i, j int) bool {
		return snapshot.RelationTypes[i].Name < snapshot.RelationTypes[j].Name
	})
	sort.Slice(snapshot.Edges, func(i, j int) bool {
		return snapshot.Edges[i].ID < snapshot.Edges[j].ID
	})
	return snapshot
}

func (g *Graph) GetEntity(id string) (Entity, bool) {
	entity, ok := g.Entities.Get(id)
	return copyEntity(entity), ok
}

func (g *Graph) GetEdge(id string) (Edge, bool) {
	edge, ok := g.Edges.Get(id)
	return copyEdge(edge), ok
}

func (g *Graph) GetEntityByReference(id string) (Entity, bool) {
	entityID := g.ResolveEntityReference(id)
	if entityID == "" {
		return Entity{}, false
	}
	return g.GetEntity(entityID)
}

func (g *Graph) ResolveEntityReference(id string) string {
	if id == "" {
		return ""
	}
	if _, ok := g.Entities.Get(id); ok {
		return id
	}
	matches := g.entityAliasIndex.At(id)
	if matches.Len() != 1 {
		return ""
	}
	for entityID := range matches.Keys() {
		if _, ok := g.Entities.Get(entityID); ok {
			return entityID
		}
	}
	return ""
}

func (g *Graph) ListCITypes() []CIType {
	items := make([]CIType, 0, len(g.CITypes))
	for _, ciType := range g.CITypes {
		items = append(items, copyCIType(ciType))
	}
	sort.Slice(items, func(i, j int) bool {
		return items[i].Name < items[j].Name
	})
	return items
}

func (g *Graph) ListRelationTypes() []RelationType {
	items := make([]RelationType, 0, len(g.RelationTypes))
	for _, relationType := range g.RelationTypes {
		items = append(items, copyRelationType(relationType))
	}
	sort.Slice(items, func(i, j int) bool {
		return items[i].Name < items[j].Name
	})
	return items
}
