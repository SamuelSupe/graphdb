package codec

import (
	"encoding/json"
	"fmt"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"github.com/SamuelSupe/graphdb/v3/internal/storage/parquetio"
)

func VisitCommitRows(commit graph.Commit, visit func(ParquetCommitRow) error) error {
	if err := visit(ParquetCommitRow{Kind: CommitRowMetadata}); err != nil {
		return err
	}
	if commit.IdentityEncoding != 0 {
		if err := visit(ParquetCommitRow{Kind: "identity_encoding", Name: fmt.Sprint(commit.IdentityEncoding)}); err != nil {
			return err
		}
	}
	if commit.MergeSemantics != 0 {
		if err := visit(ParquetCommitRow{Kind: "merge_semantics", Name: fmt.Sprint(commit.MergeSemantics)}); err != nil {
			return err
		}
	}
	for i, ciType := range commit.Mutations.UpsertCITypes {
		ciRows, err := CITypeRows(i, ciType)
		if err != nil {
			return err
		}
		for _, row := range ciRows {
			if err := visit(row); err != nil {
				return err
			}
		}
	}
	for i, name := range commit.Mutations.DeleteCITypes {
		if err := visit(ParquetCommitRow{Kind: commitRowDeleteCIType, ParentOrdinal: i, Name: name}); err != nil {
			return err
		}
	}
	for i, relationType := range commit.Mutations.UpsertRelationTypes {
		for _, row := range RelationTypeRows(i, relationType) {
			if err := visit(row); err != nil {
				return err
			}
		}
	}
	for i, name := range commit.Mutations.DeleteRelationTypes {
		if err := visit(ParquetCommitRow{Kind: commitRowDeleteRelationType, ParentOrdinal: i, Name: name}); err != nil {
			return err
		}
	}
	for i, entity := range commit.Mutations.UpsertEntities {
		if err := VisitEntityMutationRows(CommitRowUpsertEntity, i, 0, entity, visit); err != nil {
			return err
		}
	}
	for i, mutation := range commit.Mutations.ConditionalEntities {
		payload, err := json.Marshal(storedConditionalEntityMutation{
			ConditionalEntityMutation: mutation,
			StoredFieldPriorities:     mutation.FieldPriorities,
		})
		if err != nil {
			return fmt.Errorf("marshal conditional entity mutation %d: %w", i, err)
		}
		if err := visit(ParquetCommitRow{Kind: commitRowConditionalEntity, ParentOrdinal: i, Value: StringCommitValue(string(payload))}); err != nil {
			return err
		}
	}
	for i, id := range commit.Mutations.DeleteEntities {
		if err := visit(ParquetCommitRow{Kind: CommitRowDeleteEntity, ParentOrdinal: i, ID: id}); err != nil {
			return err
		}
	}
	for i, request := range commit.Mutations.DeleteEntityRequests {
		if err := visit(ParquetCommitRow{
			Kind:           commitRowDeleteEntityRequest,
			ParentOrdinal:  i,
			ID:             request.ID,
			KindName:       request.Kind,
			Source:         request.Source,
			ExternalID:     request.ExternalID,
			SourcePriority: request.SourceRank,
			Confidence:     request.Confidence,
			Reason:         request.Reason,
		}); err != nil {
			return err
		}
	}
	for i, request := range commit.Mutations.MarkSourceStale {
		if err := visit(ParquetCommitRow{
			Kind:           commitRowMarkSourceStale,
			ParentOrdinal:  i,
			Source:         request.Source,
			KindName:       request.Kind,
			Action:         request.Action,
			SourcePriority: request.SourceRank,
			Confidence:     request.Confidence,
			Reason:         request.Reason,
		}); err != nil {
			return err
		}
		for j, externalID := range request.ObservedExternalIDs {
			if err := visit(ParquetCommitRow{Kind: commitRowStaleObservedExternal, ParentOrdinal: i, ChildOrdinal: j, Value: StringCommitValue(externalID)}); err != nil {
				return err
			}
		}
	}
	for i, edge := range commit.Mutations.UpsertEdges {
		if err := VisitEdgeMutationRows(CommitRowUpsertEdge, i, edge, visit); err != nil {
			return err
		}
	}
	for i, id := range commit.Mutations.DeleteEdges {
		if err := visit(ParquetCommitRow{Kind: commitRowDeleteEdge, ParentOrdinal: i, ID: id}); err != nil {
			return err
		}
	}
	for i, request := range commit.Mutations.DeleteEdgeRequests {
		if err := visit(ParquetCommitRow{
			Kind:           commitRowDeleteEdgeRequest,
			ParentOrdinal:  i,
			ID:             request.ID,
			TypeName:       request.Type,
			From:           request.From,
			To:             request.To,
			Source:         request.Source,
			SourcePriority: request.SourceRank,
			Confidence:     request.Confidence,
			Reason:         request.Reason,
		}); err != nil {
			return err
		}
	}
	for i, merge := range commit.Mutations.MergeEntities {
		if err := visit(ParquetCommitRow{Kind: commitRowMergeEntity, ParentOrdinal: i, TargetID: merge.TargetID}); err != nil {
			return err
		}
		for j, sourceID := range merge.SourceIDs {
			if err := visit(ParquetCommitRow{Kind: commitRowMergeSource, ParentOrdinal: i, ChildOrdinal: j, SourceID: sourceID}); err != nil {
				return err
			}
		}
	}
	for i, split := range commit.Mutations.SplitEntities {
		if err := visit(ParquetCommitRow{Kind: commitRowSplitRequest, ParentOrdinal: i, SourceID: split.SourceID}); err != nil {
			return err
		}
		for j, entity := range split.Entities {
			if err := VisitEntityMutationRows(commitRowSplitEntity, i, j, entity, visit); err != nil {
				return err
			}
		}
	}
	return nil
}

func CommitRows(commit graph.Commit) ([]ParquetCommitRow, error) {
	var rows []ParquetCommitRow
	if err := VisitCommitRows(commit, func(row ParquetCommitRow) error {
		rows = append(rows, row)
		return nil
	}); err != nil {
		return nil, err
	}
	return rows, nil
}

func CITypeRows(ordinal int, ciType graph.CIType) ([]ParquetCommitRow, error) {
	rows := []ParquetCommitRow{{
		Kind:          CommitRowUpsertCIType,
		ParentOrdinal: ordinal,
		Name:          ciType.Name,
		DisplayName:   ciType.DisplayName,
	}}
	for i, extend := range ciType.Extends {
		rows = append(rows, ParquetCommitRow{Kind: CommitRowCITypeExtends, ParentOrdinal: ordinal, ChildOrdinal: i, Value: StringCommitValue(extend)})
	}
	fieldNames := sortedFieldSpecKeys(ciType.Fields)
	for i, fieldName := range fieldNames {
		spec := ciType.Fields[fieldName]
		rows = append(rows, ParquetCommitRow{
			Kind:          CommitRowCITypeField,
			ParentOrdinal: ordinal,
			ChildOrdinal:  i,
			EntryKey:      fieldName,
			FieldType:     spec.Type,
			Strategy:      spec.MergeStrategy,
			Required:      spec.Required,
			Indexed:       spec.Indexed,
			Unique:        spec.Unique,
		})
		for j, enumValue := range spec.Enum {
			value, err := parquetio.ValueFromAny(enumValue)
			if err != nil {
				return nil, fmt.Errorf("ci type %q field %q enum[%d]: %w", ciType.Name, fieldName, j, err)
			}
			rows = append(rows, ParquetCommitRow{Kind: CommitRowCITypeFieldEnum, ParentOrdinal: ordinal, ChildOrdinal: i, NestedOrdinal: j, EntryKey: fieldName, Value: value})
		}
		if spec.Default != nil {
			value, err := parquetio.ValueFromAny(spec.Default)
			if err != nil {
				return nil, fmt.Errorf("ci type %q field %q default: %w", ciType.Name, fieldName, err)
			}
			rows = append(rows, ParquetCommitRow{Kind: CommitRowCITypeFieldDefault, ParentOrdinal: ordinal, ChildOrdinal: i, EntryKey: fieldName, Value: value})
		}
	}
	for i, identity := range ciType.IdentityKeys {
		rows = append(rows, ParquetCommitRow{
			Kind:          CommitRowCITypeIdentity,
			ParentOrdinal: ordinal,
			ChildOrdinal:  i,
			Name:          identity.Name,
			Confidence:    identity.ConfidenceThreshold,
			Strategy:      identity.Strategy,
		})
		for j, field := range identity.Fields {
			rows = append(rows, ParquetCommitRow{Kind: CommitRowCITypeIdentityField, ParentOrdinal: ordinal, ChildOrdinal: i, NestedOrdinal: j, Value: StringCommitValue(field)})
		}
	}
	return rows, nil
}

func RelationTypeRows(ordinal int, relationType graph.RelationType) []ParquetCommitRow {
	rows := []ParquetCommitRow{{
		Kind:            CommitRowUpsertRelationType,
		ParentOrdinal:   ordinal,
		Name:            relationType.Name,
		DisplayName:     relationType.DisplayName,
		ReverseName:     relationType.ReverseName,
		FromKind:        relationType.FromKind,
		ToKind:          relationType.ToKind,
		Directed:        relationType.Directed,
		Cardinality:     relationType.Cardinality,
		ImpactDirection: relationType.ImpactDirection,
		AllowCrossKind:  relationType.AllowCrossKind,
		Standard:        relationType.Standard,
	}}
	for i, kind := range relationType.FromKinds {
		rows = append(rows, ParquetCommitRow{Kind: CommitRowRelationFromKind, ParentOrdinal: ordinal, ChildOrdinal: i, Value: StringCommitValue(kind)})
	}
	for i, kind := range relationType.ToKinds {
		rows = append(rows, ParquetCommitRow{Kind: CommitRowRelationToKind, ParentOrdinal: ordinal, ChildOrdinal: i, Value: StringCommitValue(kind)})
	}
	return rows
}

func VisitEntityMutationRows(kind string, parent int, child int, entity graph.Entity, visit func(ParquetCommitRow) error) error {
	base := ParquetCommitRow{
		Kind:           kind,
		ParentOrdinal:  parent,
		ChildOrdinal:   child,
		ID:             entity.ID,
		KindName:       entity.Kind,
		Source:         entity.Source,
		ExternalID:     entity.ExternalID,
		Confidence:     entity.Confidence,
		SourcePriority: entity.SourceRank,
		VersionValue:   entity.Version,
		CreatedAtValue: entity.CreatedAt,
		UpdatedAtValue: entity.UpdatedAt,
		SplitFrom:      entity.SplitFrom,
	}
	return VisitEntityRows(entity, func(component EntityRow) error {
		row := base
		row.ComponentKind = component.Kind
		row.NestedOrdinal = component.Ordinal
		row.EntryKey = component.Key
		row.Value = component.Value
		if len(entity.FieldWriteModes) > 0 {
			row.Strategy = entity.FieldWriteModes[component.Key]
		}
		row.FieldSource = component.FieldSource
		row.EntitySource = component.EntitySource
		return visit(row)
	})
}

func EntityMutationRows(kind string, parent int, child int, entity graph.Entity) ([]ParquetCommitRow, error) {
	var rows []ParquetCommitRow
	if err := VisitEntityMutationRows(kind, parent, child, entity, func(row ParquetCommitRow) error {
		rows = append(rows, row)
		return nil
	}); err != nil {
		return nil, err
	}
	return rows, nil
}

func VisitEdgeMutationRows(kind string, parent int, edge graph.Edge, visit func(ParquetCommitRow) error) error {
	base := ParquetCommitRow{
		Kind:           kind,
		ParentOrdinal:  parent,
		ID:             edge.ID,
		TypeName:       edge.Type,
		From:           edge.From,
		To:             edge.To,
		Source:         edge.Source,
		ExternalID:     edge.ExternalID,
		Confidence:     edge.Confidence,
		SourcePriority: edge.SourceRank,
		VersionValue:   edge.Version,
		CreatedAtValue: edge.CreatedAt,
		UpdatedAtValue: edge.UpdatedAt,
	}
	return VisitEdgeRows(edge, func(component EdgeRow) error {
		row := base
		row.ComponentKind = component.Kind
		row.ChildOrdinal = component.Ordinal
		row.EntryKey = component.Key
		row.Value = component.Value
		row.FieldSource = component.FieldSource
		row.EdgeSource = component.EdgeSource
		return visit(row)
	})
}

func EdgeMutationRows(kind string, parent int, edge graph.Edge) ([]ParquetCommitRow, error) {
	var rows []ParquetCommitRow
	if err := VisitEdgeMutationRows(kind, parent, edge, func(row ParquetCommitRow) error {
		rows = append(rows, row)
		return nil
	}); err != nil {
		return nil, err
	}
	return rows, nil
}
