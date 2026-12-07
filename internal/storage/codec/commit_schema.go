package codec

import (
	"strings"
	"time"

	"github.com/SamuelSupe/graphdb/v2/internal/graph"
	"github.com/SamuelSupe/graphdb/v2/internal/storage/parquetio"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/parquet"
)

const (
	parquetCommitColumnTenantID = iota
	parquetCommitColumnSegmentKey
	parquetCommitColumnCommitTenantID
	parquetCommitColumnCommitID
	parquetCommitColumnVersion
	parquetCommitColumnCreatedAt
	parquetCommitColumnContentHash
	parquetCommitColumnRowKind
	parquetCommitColumnComponentKind
	parquetCommitColumnParentOrdinal
	parquetCommitColumnChildOrdinal
	parquetCommitColumnNestedOrdinal
	parquetCommitColumnEntryKey
	parquetCommitColumnValueKind
	parquetCommitColumnStringValue
	parquetCommitColumnBoolValue
	parquetCommitColumnFloatValue
	parquetCommitColumnID
	parquetCommitColumnName
	parquetCommitColumnDisplayName
	parquetCommitColumnKindName
	parquetCommitColumnTypeName
	parquetCommitColumnFieldType
	parquetCommitColumnSource
	parquetCommitColumnExternalID
	parquetCommitColumnFrom
	parquetCommitColumnTo
	parquetCommitColumnTargetID
	parquetCommitColumnSourceID
	parquetCommitColumnReason
	parquetCommitColumnAction
	parquetCommitColumnStrategy
	parquetCommitColumnReverseName
	parquetCommitColumnFromKind
	parquetCommitColumnToKind
	parquetCommitColumnCardinality
	parquetCommitColumnImpactDirection
	parquetCommitColumnSplitFrom
	parquetCommitColumnRequired
	parquetCommitColumnIndexed
	parquetCommitColumnUnique
	parquetCommitColumnDirected
	parquetCommitColumnAllowCrossKind
	parquetCommitColumnStandard
	parquetCommitColumnConfidence
	parquetCommitColumnSourcePriority
	parquetCommitColumnVersionValue
	parquetCommitColumnCreatedAtValue
	parquetCommitColumnUpdatedAtValue
	parquetCommitColumnFieldSourceSource
	parquetCommitColumnFieldSourcePriority
	parquetCommitColumnFieldSourceConfidence
	parquetCommitColumnFieldSourceVersion
	parquetCommitColumnFieldSourceUpdatedAt
	parquetCommitColumnEntitySourceSource
	parquetCommitColumnEntitySourceExternalID
	parquetCommitColumnEntitySourceConfidence
	parquetCommitColumnEntitySourcePriority
	parquetCommitColumnEntitySourceObservedAt
	parquetCommitColumnEntitySourceStale
	parquetCommitColumnEntitySourceStaleAt
	parquetCommitColumnEdgeSourceSource
	parquetCommitColumnEdgeSourceExternalID
	parquetCommitColumnEdgeSourceEdgeID
	parquetCommitColumnEdgeSourceConfidence
	parquetCommitColumnEdgeSourcePriority
	ParquetCommitColumnEdgeSourceObservedAt
)

const (
	CommitRowMetadata              = "metadata"
	CommitRowUpsertCIType          = "upsert_ci_type"
	CommitRowCITypeExtends         = "ci_type_extends"
	CommitRowCITypeField           = "ci_type_field"
	CommitRowCITypeFieldEnum       = "ci_type_field_enum"
	CommitRowCITypeFieldDefault    = "ci_type_field_default"
	CommitRowCITypeIdentity        = "ci_type_identity"
	CommitRowCITypeIdentityField   = "ci_type_identity_field"
	commitRowDeleteCIType          = "delete_ci_type"
	CommitRowUpsertRelationType    = "upsert_relation_type"
	CommitRowRelationFromKind      = "relation_from_kind"
	CommitRowRelationToKind        = "relation_to_kind"
	commitRowDeleteRelationType    = "delete_relation_type"
	CommitRowUpsertEntity          = "upsert_entity"
	CommitRowDeleteEntity          = "delete_entity"
	commitRowConditionalEntity     = "conditional_entity"
	commitRowDeleteEntityRequest   = "delete_entity_request"
	commitRowMarkSourceStale       = "mark_source_stale"
	commitRowStaleObservedExternal = "stale_observed_external_id"
	CommitRowUpsertEdge            = "upsert_edge"
	commitRowDeleteEdge            = "delete_edge"
	commitRowDeleteEdgeRequest     = "delete_edge_request"
	commitRowMergeEntity           = "merge_entity"
	commitRowMergeSource           = "merge_source"
	commitRowSplitRequest          = "split_request"
	commitRowSplitEntity           = "split_entity"
)

type CommitTableItem struct {
	Key         string
	Commit      graph.Commit
	ContentHash string
}

type ParquetCommitRow struct {
	Kind            string
	ComponentKind   string
	ParentOrdinal   int
	ChildOrdinal    int
	NestedOrdinal   int
	EntryKey        string
	Value           parquetio.Value
	ID              string
	Name            string
	DisplayName     string
	KindName        string
	TypeName        string
	FieldType       string
	Source          string
	ExternalID      string
	From            string
	To              string
	TargetID        string
	SourceID        string
	Reason          string
	Action          string
	Strategy        string
	ReverseName     string
	FromKind        string
	ToKind          string
	Cardinality     string
	ImpactDirection string
	SplitFrom       string
	Required        bool
	Indexed         bool
	Unique          bool
	Directed        bool
	AllowCrossKind  bool
	Standard        bool
	Confidence      float64
	SourcePriority  int
	VersionValue    int64
	CreatedAtValue  time.Time
	UpdatedAtValue  time.Time
	FieldSource     graph.FieldSource
	EntitySource    graph.EntitySource
	EdgeSource      graph.EdgeSource
}

type parquetCommitColumnSet struct {
	tenantID               *array.String
	segmentKey             *array.String
	commitTenantID         *array.String
	commitID               *array.String
	version                *array.Int64
	createdAt              *array.String
	contentHash            *array.String
	rowKind                *array.String
	componentKind          *array.String
	parentOrdinal          *array.Int64
	childOrdinal           *array.Int64
	nestedOrdinal          *array.Int64
	entryKey               *array.String
	valueKind              *array.String
	stringValue            *array.String
	boolValue              *array.Boolean
	floatValue             *array.Float64
	id                     *array.String
	name                   *array.String
	displayName            *array.String
	kindName               *array.String
	typeName               *array.String
	fieldType              *array.String
	source                 *array.String
	externalID             *array.String
	from                   *array.String
	to                     *array.String
	targetID               *array.String
	sourceID               *array.String
	reason                 *array.String
	action                 *array.String
	strategy               *array.String
	reverseName            *array.String
	fromKind               *array.String
	toKind                 *array.String
	cardinality            *array.String
	impactDirection        *array.String
	splitFrom              *array.String
	required               *array.Boolean
	indexed                *array.Boolean
	unique                 *array.Boolean
	directed               *array.Boolean
	allowCrossKind         *array.Boolean
	standard               *array.Boolean
	confidence             *array.Float64
	sourcePriority         *array.Int64
	versionValue           *array.Int64
	createdAtValue         *array.String
	updatedAtValue         *array.String
	fieldSourceSource      *array.String
	fieldSourcePriority    *array.Int64
	fieldSourceConfidence  *array.Float64
	fieldSourceVersion     *array.Int64
	fieldSourceUpdatedAt   *array.String
	entitySourceSource     *array.String
	entitySourceExternalID *array.String
	entitySourceConfidence *array.Float64
	entitySourcePriority   *array.Int64
	entitySourceObservedAt *array.String
	entitySourceStale      *array.Boolean
	entitySourceStaleAt    *array.String
	edgeSourceSource       *array.String
	edgeSourceExternalID   *array.String
	edgeSourceEdgeID       *array.String
	edgeSourceConfidence   *array.Float64
	edgeSourcePriority     *array.Int64
	edgeSourceObservedAt   *array.String
}

type ParquetCommitRowWriter struct {
	tenantID               *array.StringBuilder
	segmentKey             *array.StringBuilder
	commitTenantID         *array.StringBuilder
	commitID               *array.StringBuilder
	version                *array.Int64Builder
	createdAt              *array.StringBuilder
	contentHash            *array.StringBuilder
	rowKind                *array.StringBuilder
	componentKind          *array.StringBuilder
	parentOrdinal          *array.Int64Builder
	childOrdinal           *array.Int64Builder
	nestedOrdinal          *array.Int64Builder
	entryKey               *array.StringBuilder
	valueKind              *array.StringBuilder
	stringValue            *array.StringBuilder
	boolValue              *array.BooleanBuilder
	floatValue             *array.Float64Builder
	id                     *array.StringBuilder
	name                   *array.StringBuilder
	displayName            *array.StringBuilder
	kindName               *array.StringBuilder
	typeName               *array.StringBuilder
	fieldType              *array.StringBuilder
	source                 *array.StringBuilder
	externalID             *array.StringBuilder
	from                   *array.StringBuilder
	to                     *array.StringBuilder
	targetID               *array.StringBuilder
	sourceID               *array.StringBuilder
	reason                 *array.StringBuilder
	action                 *array.StringBuilder
	strategy               *array.StringBuilder
	reverseName            *array.StringBuilder
	fromKind               *array.StringBuilder
	toKind                 *array.StringBuilder
	cardinality            *array.StringBuilder
	impactDirection        *array.StringBuilder
	splitFrom              *array.StringBuilder
	required               *array.BooleanBuilder
	indexed                *array.BooleanBuilder
	unique                 *array.BooleanBuilder
	directed               *array.BooleanBuilder
	allowCrossKind         *array.BooleanBuilder
	standard               *array.BooleanBuilder
	confidence             *array.Float64Builder
	sourcePriority         *array.Int64Builder
	versionValue           *array.Int64Builder
	createdAtValue         *array.StringBuilder
	updatedAtValue         *array.StringBuilder
	fieldSourceSource      *array.StringBuilder
	fieldSourcePriority    *array.Int64Builder
	fieldSourceConfidence  *array.Float64Builder
	fieldSourceVersion     *array.Int64Builder
	fieldSourceUpdatedAt   *array.StringBuilder
	entitySourceSource     *array.StringBuilder
	entitySourceExternalID *array.StringBuilder
	entitySourceConfidence *array.Float64Builder
	entitySourcePriority   *array.Int64Builder
	entitySourceObservedAt *array.StringBuilder
	entitySourceStale      *array.BooleanBuilder
	entitySourceStaleAt    *array.StringBuilder
	edgeSourceSource       *array.StringBuilder
	edgeSourceExternalID   *array.StringBuilder
	edgeSourceEdgeID       *array.StringBuilder
	edgeSourceConfidence   *array.Float64Builder
	edgeSourcePriority     *array.Int64Builder
	edgeSourceObservedAt   *array.StringBuilder

	lastTime    time.Time
	lastTimeStr string
}

func NewParquetCommitRowWriter(builder *array.RecordBuilder) *ParquetCommitRowWriter {
	return &ParquetCommitRowWriter{
		tenantID:               builder.Field(parquetCommitColumnTenantID).(*array.StringBuilder),
		segmentKey:             builder.Field(parquetCommitColumnSegmentKey).(*array.StringBuilder),
		commitTenantID:         builder.Field(parquetCommitColumnCommitTenantID).(*array.StringBuilder),
		commitID:               builder.Field(parquetCommitColumnCommitID).(*array.StringBuilder),
		version:                builder.Field(parquetCommitColumnVersion).(*array.Int64Builder),
		createdAt:              builder.Field(parquetCommitColumnCreatedAt).(*array.StringBuilder),
		contentHash:            builder.Field(parquetCommitColumnContentHash).(*array.StringBuilder),
		rowKind:                builder.Field(parquetCommitColumnRowKind).(*array.StringBuilder),
		componentKind:          builder.Field(parquetCommitColumnComponentKind).(*array.StringBuilder),
		parentOrdinal:          builder.Field(parquetCommitColumnParentOrdinal).(*array.Int64Builder),
		childOrdinal:           builder.Field(parquetCommitColumnChildOrdinal).(*array.Int64Builder),
		nestedOrdinal:          builder.Field(parquetCommitColumnNestedOrdinal).(*array.Int64Builder),
		entryKey:               builder.Field(parquetCommitColumnEntryKey).(*array.StringBuilder),
		valueKind:              builder.Field(parquetCommitColumnValueKind).(*array.StringBuilder),
		stringValue:            builder.Field(parquetCommitColumnStringValue).(*array.StringBuilder),
		boolValue:              builder.Field(parquetCommitColumnBoolValue).(*array.BooleanBuilder),
		floatValue:             builder.Field(parquetCommitColumnFloatValue).(*array.Float64Builder),
		id:                     builder.Field(parquetCommitColumnID).(*array.StringBuilder),
		name:                   builder.Field(parquetCommitColumnName).(*array.StringBuilder),
		displayName:            builder.Field(parquetCommitColumnDisplayName).(*array.StringBuilder),
		kindName:               builder.Field(parquetCommitColumnKindName).(*array.StringBuilder),
		typeName:               builder.Field(parquetCommitColumnTypeName).(*array.StringBuilder),
		fieldType:              builder.Field(parquetCommitColumnFieldType).(*array.StringBuilder),
		source:                 builder.Field(parquetCommitColumnSource).(*array.StringBuilder),
		externalID:             builder.Field(parquetCommitColumnExternalID).(*array.StringBuilder),
		from:                   builder.Field(parquetCommitColumnFrom).(*array.StringBuilder),
		to:                     builder.Field(parquetCommitColumnTo).(*array.StringBuilder),
		targetID:               builder.Field(parquetCommitColumnTargetID).(*array.StringBuilder),
		sourceID:               builder.Field(parquetCommitColumnSourceID).(*array.StringBuilder),
		reason:                 builder.Field(parquetCommitColumnReason).(*array.StringBuilder),
		action:                 builder.Field(parquetCommitColumnAction).(*array.StringBuilder),
		strategy:               builder.Field(parquetCommitColumnStrategy).(*array.StringBuilder),
		reverseName:            builder.Field(parquetCommitColumnReverseName).(*array.StringBuilder),
		fromKind:               builder.Field(parquetCommitColumnFromKind).(*array.StringBuilder),
		toKind:                 builder.Field(parquetCommitColumnToKind).(*array.StringBuilder),
		cardinality:            builder.Field(parquetCommitColumnCardinality).(*array.StringBuilder),
		impactDirection:        builder.Field(parquetCommitColumnImpactDirection).(*array.StringBuilder),
		splitFrom:              builder.Field(parquetCommitColumnSplitFrom).(*array.StringBuilder),
		required:               builder.Field(parquetCommitColumnRequired).(*array.BooleanBuilder),
		indexed:                builder.Field(parquetCommitColumnIndexed).(*array.BooleanBuilder),
		unique:                 builder.Field(parquetCommitColumnUnique).(*array.BooleanBuilder),
		directed:               builder.Field(parquetCommitColumnDirected).(*array.BooleanBuilder),
		allowCrossKind:         builder.Field(parquetCommitColumnAllowCrossKind).(*array.BooleanBuilder),
		standard:               builder.Field(parquetCommitColumnStandard).(*array.BooleanBuilder),
		confidence:             builder.Field(parquetCommitColumnConfidence).(*array.Float64Builder),
		sourcePriority:         builder.Field(parquetCommitColumnSourcePriority).(*array.Int64Builder),
		versionValue:           builder.Field(parquetCommitColumnVersionValue).(*array.Int64Builder),
		createdAtValue:         builder.Field(parquetCommitColumnCreatedAtValue).(*array.StringBuilder),
		updatedAtValue:         builder.Field(parquetCommitColumnUpdatedAtValue).(*array.StringBuilder),
		fieldSourceSource:      builder.Field(parquetCommitColumnFieldSourceSource).(*array.StringBuilder),
		fieldSourcePriority:    builder.Field(parquetCommitColumnFieldSourcePriority).(*array.Int64Builder),
		fieldSourceConfidence:  builder.Field(parquetCommitColumnFieldSourceConfidence).(*array.Float64Builder),
		fieldSourceVersion:     builder.Field(parquetCommitColumnFieldSourceVersion).(*array.Int64Builder),
		fieldSourceUpdatedAt:   builder.Field(parquetCommitColumnFieldSourceUpdatedAt).(*array.StringBuilder),
		entitySourceSource:     builder.Field(parquetCommitColumnEntitySourceSource).(*array.StringBuilder),
		entitySourceExternalID: builder.Field(parquetCommitColumnEntitySourceExternalID).(*array.StringBuilder),
		entitySourceConfidence: builder.Field(parquetCommitColumnEntitySourceConfidence).(*array.Float64Builder),
		entitySourcePriority:   builder.Field(parquetCommitColumnEntitySourcePriority).(*array.Int64Builder),
		entitySourceObservedAt: builder.Field(parquetCommitColumnEntitySourceObservedAt).(*array.StringBuilder),
		entitySourceStale:      builder.Field(parquetCommitColumnEntitySourceStale).(*array.BooleanBuilder),
		entitySourceStaleAt:    builder.Field(parquetCommitColumnEntitySourceStaleAt).(*array.StringBuilder),
		edgeSourceSource:       builder.Field(parquetCommitColumnEdgeSourceSource).(*array.StringBuilder),
		edgeSourceExternalID:   builder.Field(parquetCommitColumnEdgeSourceExternalID).(*array.StringBuilder),
		edgeSourceEdgeID:       builder.Field(parquetCommitColumnEdgeSourceEdgeID).(*array.StringBuilder),
		edgeSourceConfidence:   builder.Field(parquetCommitColumnEdgeSourceConfidence).(*array.Float64Builder),
		edgeSourcePriority:     builder.Field(parquetCommitColumnEdgeSourcePriority).(*array.Int64Builder),
		edgeSourceObservedAt:   builder.Field(ParquetCommitColumnEdgeSourceObservedAt).(*array.StringBuilder),
	}
}

func (w *ParquetCommitRowWriter) formatTime(value time.Time) string {
	if value.IsZero() {
		return ""
	}
	if value.Equal(w.lastTime) && !w.lastTime.IsZero() {
		return w.lastTimeStr
	}
	formatted := parquetio.FormatTime(value)
	w.lastTime = value
	w.lastTimeStr = formatted
	return formatted
}

func (w *ParquetCommitRowWriter) Append(tenantID string, key string, commit graph.Commit, hash string, row ParquetCommitRow) {
	w.tenantID.Append(tenantID)
	w.segmentKey.Append(key)
	w.commitTenantID.Append(commit.TenantID)
	w.commitID.Append(commit.ID)
	w.version.Append(commit.Version)
	w.createdAt.Append(w.formatTime(commit.CreatedAt))
	w.contentHash.Append(hash)
	w.rowKind.Append(row.Kind)
	w.componentKind.Append(row.ComponentKind)
	w.parentOrdinal.Append(int64(row.ParentOrdinal))
	w.childOrdinal.Append(int64(row.ChildOrdinal))
	w.nestedOrdinal.Append(int64(row.NestedOrdinal))
	w.entryKey.Append(row.EntryKey)
	w.valueKind.Append(row.Value.Kind)
	w.stringValue.Append(row.Value.StringValue)
	w.boolValue.Append(row.Value.BoolValue)
	w.floatValue.Append(row.Value.FloatValue)
	w.id.Append(row.ID)
	w.name.Append(row.Name)
	w.displayName.Append(row.DisplayName)
	w.kindName.Append(row.KindName)
	w.typeName.Append(row.TypeName)
	w.fieldType.Append(row.FieldType)
	w.source.Append(row.Source)
	w.externalID.Append(row.ExternalID)
	w.from.Append(row.From)
	w.to.Append(row.To)
	w.targetID.Append(row.TargetID)
	w.sourceID.Append(row.SourceID)
	w.reason.Append(row.Reason)
	w.action.Append(row.Action)
	w.strategy.Append(row.Strategy)
	w.reverseName.Append(row.ReverseName)
	w.fromKind.Append(row.FromKind)
	w.toKind.Append(row.ToKind)
	w.cardinality.Append(row.Cardinality)
	w.impactDirection.Append(row.ImpactDirection)
	w.splitFrom.Append(row.SplitFrom)
	w.required.Append(row.Required)
	w.indexed.Append(row.Indexed)
	w.unique.Append(row.Unique)
	w.directed.Append(row.Directed)
	w.allowCrossKind.Append(row.AllowCrossKind)
	w.standard.Append(row.Standard)
	w.confidence.Append(row.Confidence)
	w.sourcePriority.Append(int64(row.SourcePriority))
	w.versionValue.Append(row.VersionValue)
	w.createdAtValue.Append(w.formatTime(row.CreatedAtValue))
	w.updatedAtValue.Append(w.formatTime(row.UpdatedAtValue))
	w.fieldSourceSource.Append(row.FieldSource.Source)
	w.fieldSourcePriority.Append(int64(row.FieldSource.Priority))
	w.fieldSourceConfidence.Append(row.FieldSource.Confidence)
	w.fieldSourceVersion.Append(row.FieldSource.Version)
	w.fieldSourceUpdatedAt.Append(w.formatTime(row.FieldSource.UpdatedAt))
	w.entitySourceSource.Append(row.EntitySource.Source)
	w.entitySourceExternalID.Append(row.EntitySource.ExternalID)
	w.entitySourceConfidence.Append(row.EntitySource.Confidence)
	w.entitySourcePriority.Append(int64(row.EntitySource.Priority))
	w.entitySourceObservedAt.Append(w.formatTime(row.EntitySource.ObservedAt))
	w.entitySourceStale.Append(row.EntitySource.Stale)
	w.entitySourceStaleAt.Append(w.formatTime(row.EntitySource.StaleAt))
	w.edgeSourceSource.Append(row.EdgeSource.Source)
	w.edgeSourceExternalID.Append(row.EdgeSource.ExternalID)
	w.edgeSourceEdgeID.Append(row.EdgeSource.EdgeID)
	w.edgeSourceConfidence.Append(row.EdgeSource.Confidence)
	w.edgeSourcePriority.Append(int64(row.EdgeSource.Priority))
	w.edgeSourceObservedAt.Append(w.formatTime(row.EdgeSource.ObservedAt))
}

func AppendParquetCommitRow(builder *array.RecordBuilder, tenantID string, key string, commit graph.Commit, hash string, row ParquetCommitRow) {
	NewParquetCommitRowWriter(builder).Append(tenantID, key, commit, hash, row)
}

var (
	cachedParquetCommitSchema = arrow.NewSchema([]arrow.Field{
		{Name: "tenant_id", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "segment_key", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "commit_tenant_id", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "commit_id", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "version", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "created_at", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "content_hash", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "row_kind", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "component_kind", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "parent_ordinal", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "child_ordinal", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "nested_ordinal", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "entry_key", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "value_kind", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "string_value", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "bool_value", Type: arrow.FixedWidthTypes.Boolean, Nullable: false},
		{Name: "float_value", Type: arrow.PrimitiveTypes.Float64, Nullable: false},
		{Name: "id", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "name", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "display_name", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "kind", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "type", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "field_type", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "source", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "external_id", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "from", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "to", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "target_id", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "source_id", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "reason", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "action", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "strategy", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "reverse_name", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "from_kind", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "to_kind", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "cardinality", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "impact_direction", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "split_from", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "required", Type: arrow.FixedWidthTypes.Boolean, Nullable: false},
		{Name: "indexed", Type: arrow.FixedWidthTypes.Boolean, Nullable: false},
		{Name: "unique", Type: arrow.FixedWidthTypes.Boolean, Nullable: false},
		{Name: "directed", Type: arrow.FixedWidthTypes.Boolean, Nullable: false},
		{Name: "allow_cross_kind", Type: arrow.FixedWidthTypes.Boolean, Nullable: false},
		{Name: "standard", Type: arrow.FixedWidthTypes.Boolean, Nullable: false},
		{Name: "confidence", Type: arrow.PrimitiveTypes.Float64, Nullable: false},
		{Name: "source_priority", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "version_value", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "created_at_value", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "updated_at_value", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "field_source_source", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "field_source_priority", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "field_source_confidence", Type: arrow.PrimitiveTypes.Float64, Nullable: false},
		{Name: "field_source_version", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "field_source_updated_at", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "entity_source_source", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "entity_source_external_id", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "entity_source_confidence", Type: arrow.PrimitiveTypes.Float64, Nullable: false},
		{Name: "entity_source_priority", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "entity_source_observed_at", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "entity_source_stale", Type: arrow.FixedWidthTypes.Boolean, Nullable: false},
		{Name: "entity_source_stale_at", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "edge_source_source", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "edge_source_external_id", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "edge_source_edge_id", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "edge_source_confidence", Type: arrow.PrimitiveTypes.Float64, Nullable: false},
		{Name: "edge_source_priority", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "edge_source_observed_at", Type: arrow.BinaryTypes.String, Nullable: false},
	}, nil)
	cachedParquetCommitDataProps        = parquetio.DataWriterProperties(cachedParquetCommitSchema)
	cachedParquetCommitNoStatsDataProps = parquetio.DataWriterProperties(cachedParquetCommitSchema, parquet.WithStats(false))
)

func ParquetCommitArrowSchema() *arrow.Schema {
	return cachedParquetCommitSchema
}

func ParquetCommitDataWriterProperties() *parquet.WriterProperties {
	return cachedParquetCommitDataProps
}

func ParquetCommitNoStatsWriterProperties() *parquet.WriterProperties {
	return cachedParquetCommitNoStatsDataProps
}

func ParquetCommitColumns(batch arrow.RecordBatch) (parquetCommitColumnSet, error) {
	var columns parquetCommitColumnSet
	var err error
	if columns.tenantID, err = parquetio.StringColumn(batch, parquetCommitColumnTenantID, "tenant_id"); err != nil {
		return columns, err
	}
	if columns.segmentKey, err = parquetio.StringColumn(batch, parquetCommitColumnSegmentKey, "segment_key"); err != nil {
		return columns, err
	}
	if columns.commitTenantID, err = parquetio.StringColumn(batch, parquetCommitColumnCommitTenantID, "commit_tenant_id"); err != nil {
		return columns, err
	}
	if columns.commitID, err = parquetio.StringColumn(batch, parquetCommitColumnCommitID, "commit_id"); err != nil {
		return columns, err
	}
	if columns.createdAt, err = parquetio.StringColumn(batch, parquetCommitColumnCreatedAt, "created_at"); err != nil {
		return columns, err
	}
	if columns.contentHash, err = parquetio.StringColumn(batch, parquetCommitColumnContentHash, "content_hash"); err != nil {
		return columns, err
	}
	if columns.rowKind, err = parquetio.StringColumn(batch, parquetCommitColumnRowKind, "row_kind"); err != nil {
		return columns, err
	}
	if columns.componentKind, err = parquetio.StringColumn(batch, parquetCommitColumnComponentKind, "component_kind"); err != nil {
		return columns, err
	}
	if columns.entryKey, err = parquetio.StringColumn(batch, parquetCommitColumnEntryKey, "entry_key"); err != nil {
		return columns, err
	}
	if columns.valueKind, err = parquetio.StringColumn(batch, parquetCommitColumnValueKind, "value_kind"); err != nil {
		return columns, err
	}
	if columns.stringValue, err = parquetio.StringColumn(batch, parquetCommitColumnStringValue, "string_value"); err != nil {
		return columns, err
	}
	if columns.id, err = parquetio.StringColumn(batch, parquetCommitColumnID, "id"); err != nil {
		return columns, err
	}
	if columns.name, err = parquetio.StringColumn(batch, parquetCommitColumnName, "name"); err != nil {
		return columns, err
	}
	if columns.displayName, err = parquetio.StringColumn(batch, parquetCommitColumnDisplayName, "display_name"); err != nil {
		return columns, err
	}
	if columns.kindName, err = parquetio.StringColumn(batch, parquetCommitColumnKindName, "kind"); err != nil {
		return columns, err
	}
	if columns.typeName, err = parquetio.StringColumn(batch, parquetCommitColumnTypeName, "type"); err != nil {
		return columns, err
	}
	if columns.fieldType, err = parquetio.StringColumn(batch, parquetCommitColumnFieldType, "field_type"); err != nil {
		return columns, err
	}
	if columns.source, err = parquetio.StringColumn(batch, parquetCommitColumnSource, "source"); err != nil {
		return columns, err
	}
	if columns.externalID, err = parquetio.StringColumn(batch, parquetCommitColumnExternalID, "external_id"); err != nil {
		return columns, err
	}
	if columns.from, err = parquetio.StringColumn(batch, parquetCommitColumnFrom, "from"); err != nil {
		return columns, err
	}
	if columns.to, err = parquetio.StringColumn(batch, parquetCommitColumnTo, "to"); err != nil {
		return columns, err
	}
	if columns.targetID, err = parquetio.StringColumn(batch, parquetCommitColumnTargetID, "target_id"); err != nil {
		return columns, err
	}
	if columns.sourceID, err = parquetio.StringColumn(batch, parquetCommitColumnSourceID, "source_id"); err != nil {
		return columns, err
	}
	if columns.reason, err = parquetio.StringColumn(batch, parquetCommitColumnReason, "reason"); err != nil {
		return columns, err
	}
	if columns.action, err = parquetio.StringColumn(batch, parquetCommitColumnAction, "action"); err != nil {
		return columns, err
	}
	if columns.strategy, err = parquetio.StringColumn(batch, parquetCommitColumnStrategy, "strategy"); err != nil {
		return columns, err
	}
	if columns.reverseName, err = parquetio.StringColumn(batch, parquetCommitColumnReverseName, "reverse_name"); err != nil {
		return columns, err
	}
	if columns.fromKind, err = parquetio.StringColumn(batch, parquetCommitColumnFromKind, "from_kind"); err != nil {
		return columns, err
	}
	if columns.toKind, err = parquetio.StringColumn(batch, parquetCommitColumnToKind, "to_kind"); err != nil {
		return columns, err
	}
	if columns.cardinality, err = parquetio.StringColumn(batch, parquetCommitColumnCardinality, "cardinality"); err != nil {
		return columns, err
	}
	if columns.impactDirection, err = parquetio.StringColumn(batch, parquetCommitColumnImpactDirection, "impact_direction"); err != nil {
		return columns, err
	}
	if columns.splitFrom, err = parquetio.StringColumn(batch, parquetCommitColumnSplitFrom, "split_from"); err != nil {
		return columns, err
	}
	if columns.createdAtValue, err = parquetio.StringColumn(batch, parquetCommitColumnCreatedAtValue, "created_at_value"); err != nil {
		return columns, err
	}
	if columns.updatedAtValue, err = parquetio.StringColumn(batch, parquetCommitColumnUpdatedAtValue, "updated_at_value"); err != nil {
		return columns, err
	}
	if columns.fieldSourceSource, err = parquetio.StringColumn(batch, parquetCommitColumnFieldSourceSource, "field_source_source"); err != nil {
		return columns, err
	}
	if columns.fieldSourceUpdatedAt, err = parquetio.StringColumn(batch, parquetCommitColumnFieldSourceUpdatedAt, "field_source_updated_at"); err != nil {
		return columns, err
	}
	if columns.entitySourceSource, err = parquetio.StringColumn(batch, parquetCommitColumnEntitySourceSource, "entity_source_source"); err != nil {
		return columns, err
	}
	if columns.entitySourceExternalID, err = parquetio.StringColumn(batch, parquetCommitColumnEntitySourceExternalID, "entity_source_external_id"); err != nil {
		return columns, err
	}
	if columns.entitySourceObservedAt, err = parquetio.StringColumn(batch, parquetCommitColumnEntitySourceObservedAt, "entity_source_observed_at"); err != nil {
		return columns, err
	}
	if columns.entitySourceStaleAt, err = parquetio.StringColumn(batch, parquetCommitColumnEntitySourceStaleAt, "entity_source_stale_at"); err != nil {
		return columns, err
	}
	if columns.edgeSourceSource, err = parquetio.StringColumn(batch, parquetCommitColumnEdgeSourceSource, "edge_source_source"); err != nil {
		return columns, err
	}
	if columns.edgeSourceExternalID, err = parquetio.StringColumn(batch, parquetCommitColumnEdgeSourceExternalID, "edge_source_external_id"); err != nil {
		return columns, err
	}
	if columns.edgeSourceEdgeID, err = parquetio.StringColumn(batch, parquetCommitColumnEdgeSourceEdgeID, "edge_source_edge_id"); err != nil {
		return columns, err
	}
	if columns.edgeSourceObservedAt, err = parquetio.StringColumn(batch, ParquetCommitColumnEdgeSourceObservedAt, "edge_source_observed_at"); err != nil {
		return columns, err
	}
	if columns.version, err = parquetio.Int64Column(batch, parquetCommitColumnVersion, "version"); err != nil {
		return columns, err
	}
	if columns.parentOrdinal, err = parquetio.Int64Column(batch, parquetCommitColumnParentOrdinal, "parent_ordinal"); err != nil {
		return columns, err
	}
	if columns.childOrdinal, err = parquetio.Int64Column(batch, parquetCommitColumnChildOrdinal, "child_ordinal"); err != nil {
		return columns, err
	}
	if columns.nestedOrdinal, err = parquetio.Int64Column(batch, parquetCommitColumnNestedOrdinal, "nested_ordinal"); err != nil {
		return columns, err
	}
	if columns.sourcePriority, err = parquetio.Int64Column(batch, parquetCommitColumnSourcePriority, "source_priority"); err != nil {
		return columns, err
	}
	if columns.versionValue, err = parquetio.Int64Column(batch, parquetCommitColumnVersionValue, "version_value"); err != nil {
		return columns, err
	}
	if columns.fieldSourcePriority, err = parquetio.Int64Column(batch, parquetCommitColumnFieldSourcePriority, "field_source_priority"); err != nil {
		return columns, err
	}
	if columns.fieldSourceVersion, err = parquetio.Int64Column(batch, parquetCommitColumnFieldSourceVersion, "field_source_version"); err != nil {
		return columns, err
	}
	if columns.entitySourcePriority, err = parquetio.Int64Column(batch, parquetCommitColumnEntitySourcePriority, "entity_source_priority"); err != nil {
		return columns, err
	}
	if columns.edgeSourcePriority, err = parquetio.Int64Column(batch, parquetCommitColumnEdgeSourcePriority, "edge_source_priority"); err != nil {
		return columns, err
	}
	if columns.boolValue, err = parquetio.BoolColumn(batch, parquetCommitColumnBoolValue, "bool_value"); err != nil {
		return columns, err
	}
	if columns.required, err = parquetio.BoolColumn(batch, parquetCommitColumnRequired, "required"); err != nil {
		return columns, err
	}
	if columns.indexed, err = parquetio.BoolColumn(batch, parquetCommitColumnIndexed, "indexed"); err != nil {
		return columns, err
	}
	if columns.unique, err = parquetio.BoolColumn(batch, parquetCommitColumnUnique, "unique"); err != nil {
		return columns, err
	}
	if columns.directed, err = parquetio.BoolColumn(batch, parquetCommitColumnDirected, "directed"); err != nil {
		return columns, err
	}
	if columns.allowCrossKind, err = parquetio.BoolColumn(batch, parquetCommitColumnAllowCrossKind, "allow_cross_kind"); err != nil {
		return columns, err
	}
	if columns.standard, err = parquetio.BoolColumn(batch, parquetCommitColumnStandard, "standard"); err != nil {
		return columns, err
	}
	if columns.entitySourceStale, err = parquetio.BoolColumn(batch, parquetCommitColumnEntitySourceStale, "entity_source_stale"); err != nil {
		return columns, err
	}
	if columns.floatValue, err = parquetio.Float64Column(batch, parquetCommitColumnFloatValue, "float_value"); err != nil {
		return columns, err
	}
	if columns.confidence, err = parquetio.Float64Column(batch, parquetCommitColumnConfidence, "confidence"); err != nil {
		return columns, err
	}
	if columns.fieldSourceConfidence, err = parquetio.Float64Column(batch, parquetCommitColumnFieldSourceConfidence, "field_source_confidence"); err != nil {
		return columns, err
	}
	if columns.entitySourceConfidence, err = parquetio.Float64Column(batch, parquetCommitColumnEntitySourceConfidence, "entity_source_confidence"); err != nil {
		return columns, err
	}
	if columns.edgeSourceConfidence, err = parquetio.Float64Column(batch, parquetCommitColumnEdgeSourceConfidence, "edge_source_confidence"); err != nil {
		return columns, err
	}
	return columns, nil
}

func ParquetCommitRowFromColumns(columns parquetCommitColumnSet, row int) ParquetCommitRow {
	return ParquetCommitRow{
		Kind:          strings.Clone(columns.rowKind.Value(row)),
		ComponentKind: strings.Clone(columns.componentKind.Value(row)),
		ParentOrdinal: int(columns.parentOrdinal.Value(row)),
		ChildOrdinal:  int(columns.childOrdinal.Value(row)),
		NestedOrdinal: int(columns.nestedOrdinal.Value(row)),
		EntryKey:      strings.Clone(columns.entryKey.Value(row)),
		Value: parquetio.Value{
			Kind:        strings.Clone(columns.valueKind.Value(row)),
			StringValue: strings.Clone(columns.stringValue.Value(row)),
			BoolValue:   columns.boolValue.Value(row),
			FloatValue:  columns.floatValue.Value(row),
		},
		ID:              strings.Clone(columns.id.Value(row)),
		Name:            strings.Clone(columns.name.Value(row)),
		DisplayName:     strings.Clone(columns.displayName.Value(row)),
		KindName:        strings.Clone(columns.kindName.Value(row)),
		TypeName:        strings.Clone(columns.typeName.Value(row)),
		FieldType:       strings.Clone(columns.fieldType.Value(row)),
		Source:          strings.Clone(columns.source.Value(row)),
		ExternalID:      strings.Clone(columns.externalID.Value(row)),
		From:            strings.Clone(columns.from.Value(row)),
		To:              strings.Clone(columns.to.Value(row)),
		TargetID:        strings.Clone(columns.targetID.Value(row)),
		SourceID:        strings.Clone(columns.sourceID.Value(row)),
		Reason:          strings.Clone(columns.reason.Value(row)),
		Action:          strings.Clone(columns.action.Value(row)),
		Strategy:        strings.Clone(columns.strategy.Value(row)),
		ReverseName:     strings.Clone(columns.reverseName.Value(row)),
		FromKind:        strings.Clone(columns.fromKind.Value(row)),
		ToKind:          strings.Clone(columns.toKind.Value(row)),
		Cardinality:     strings.Clone(columns.cardinality.Value(row)),
		ImpactDirection: strings.Clone(columns.impactDirection.Value(row)),
		SplitFrom:       strings.Clone(columns.splitFrom.Value(row)),
		Required:        columns.required.Value(row),
		Indexed:         columns.indexed.Value(row),
		Unique:          columns.unique.Value(row),
		Directed:        columns.directed.Value(row),
		AllowCrossKind:  columns.allowCrossKind.Value(row),
		Standard:        columns.standard.Value(row),
		Confidence:      columns.confidence.Value(row),
		SourcePriority:  int(columns.sourcePriority.Value(row)),
		VersionValue:    columns.versionValue.Value(row),
		CreatedAtValue:  parquetio.ParseTime(columns.createdAtValue.Value(row)),
		UpdatedAtValue:  parquetio.ParseTime(columns.updatedAtValue.Value(row)),
		FieldSource: graph.FieldSource{
			Source:     strings.Clone(columns.fieldSourceSource.Value(row)),
			Priority:   int(columns.fieldSourcePriority.Value(row)),
			Confidence: columns.fieldSourceConfidence.Value(row),
			Version:    columns.fieldSourceVersion.Value(row),
			UpdatedAt:  parquetio.ParseTime(columns.fieldSourceUpdatedAt.Value(row)),
		},
		EntitySource: graph.EntitySource{
			Source:     strings.Clone(columns.entitySourceSource.Value(row)),
			ExternalID: strings.Clone(columns.entitySourceExternalID.Value(row)),
			Confidence: columns.entitySourceConfidence.Value(row),
			Priority:   int(columns.entitySourcePriority.Value(row)),
			ObservedAt: parquetio.ParseTime(columns.entitySourceObservedAt.Value(row)),
			Stale:      columns.entitySourceStale.Value(row),
			StaleAt:    parquetio.ParseTime(columns.entitySourceStaleAt.Value(row)),
		},
		EdgeSource: graph.EdgeSource{
			Source:     strings.Clone(columns.edgeSourceSource.Value(row)),
			ExternalID: strings.Clone(columns.edgeSourceExternalID.Value(row)),
			EdgeID:     strings.Clone(columns.edgeSourceEdgeID.Value(row)),
			Confidence: columns.edgeSourceConfidence.Value(row),
			Priority:   int(columns.edgeSourcePriority.Value(row)),
			ObservedAt: parquetio.ParseTime(columns.edgeSourceObservedAt.Value(row)),
		},
	}
}

const (
	ParquetCommitColumnComponentKind       = parquetCommitColumnComponentKind
	ParquetCommitColumnCreatedAt           = parquetCommitColumnCreatedAt
	ParquetCommitColumnFieldSourcePriority = parquetCommitColumnFieldSourcePriority
	ParquetCommitColumnRowKind             = parquetCommitColumnRowKind
	ParquetCommitColumnUpdatedAtValue      = parquetCommitColumnUpdatedAtValue
)
