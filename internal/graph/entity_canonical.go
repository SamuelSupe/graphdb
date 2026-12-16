package graph

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"
	"strings"
	"time"
)

func CanonicalEntityIDParts(kind string, source string, externalID string) string {
	sum := sha256.Sum256([]byte(strings.TrimSpace(kind) + "\x00" + strings.TrimSpace(source) + "\x00" + strings.TrimSpace(externalID)))
	return "entity:" + hex.EncodeToString(sum[:])[:32]
}

func canonicalEntityID(entity Entity) string {
	source, externalID, ok := primarySourceIdentity(entity)
	if !ok {
		return ""
	}
	return CanonicalEntityIDParts(entity.Kind, source, externalID)
}

func primarySourceIdentity(entity Entity) (string, string, bool) {
	if entity.Source != "" && entity.ExternalID != "" {
		return entity.Source, entity.ExternalID, true
	}
	for _, source := range entity.Sources {
		if source.Source != "" && source.ExternalID != "" {
			return source.Source, source.ExternalID, true
		}
	}
	return "", "", false
}

func entityCanonicalization(entity Entity, incomingID string, canonicalID string) EntityCanonicalization {
	source, externalID, _ := primarySourceIdentity(entity)
	return EntityCanonicalization{
		CanonicalID: canonicalID,
		IncomingID:  incomingID,
		Kind:        entity.Kind,
		Source:      source,
		ExternalID:  externalID,
	}
}

func (g *Graph) canonicalizeEntitySet(version int64, updatedAt time.Time) (map[string]string, error) {
	ids := sortedEntityIDs(g.Entities)
	aliases := map[string]string{}
	owners := map[[3]string]string{}
	fieldSpecsByKind := map[string]map[string]FieldSpec{}
	for _, id := range ids {
		entity := g.Entities.At(id)
		targetID := ""
		for _, source := range entity.Sources {
			owner := owners[[3]string{entity.Kind, source.Source, source.ExternalID}]
			if owner == "" {
				continue
			}
			if targetID != "" && targetID != owner {
				return nil, fmt.Errorf("snapshot entity %q has conflicting source owners %q and %q", id, targetID, owner)
			}
			targetID = owner
		}
		if targetID == "" {
			targetID = id
		}
		for _, source := range entity.Sources {
			owners[[3]string{entity.Kind, source.Source, source.ExternalID}] = targetID
		}
		if targetID == id {
			backfillFieldSources(&entity)
			g.Entities.Set(id, entity)
			continue
		}
		target := g.Entities.At(targetID)
		fields, _ := g.effectiveFieldsCached(target.Kind, fieldSpecsByKind)
		merged := mergeEntityWithSpecs(target, entity, fields)
		if !target.CreatedAt.IsZero() {
			merged.CreatedAt = target.CreatedAt
		}
		merged.ID = targetID
		merged.Version = version
		merged.UpdatedAt = updatedAt
		g.Entities.Set(targetID, merged)
		g.Entities.Delete(id)
		aliases[id] = targetID
		for _, oldID := range entity.MergedFrom {
			aliases[oldID] = targetID
		}
	}
	g.rebuildIndexes()
	return aliases, nil
}

func sortedEntityIDs(entities *ShardedMap[Entity],
) []string {
	ids := make([]string, 0, entities.Len())
	for id := range entities.All() {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}
