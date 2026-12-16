package graph

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"
)

func (g *Graph) resolveEntityID(entity Entity) (string, error) {
	if entity.ID == "" {
		if id, _, err := g.findEntityByIdentity(entity); err != nil {
			return "", err
		} else if id != "" {
			return id, nil
		}
		if id := canonicalEntityID(entity); id != "" {
			// No lookup signature matched. An occupied generated ID alone
			// cannot establish that this is the same source.
			if _, exists := g.Entities.Get(id); exists {
				return "", fmt.Errorf("generated entity id %q is already owned by a different identity", id)
			}
			return id, nil
		}
		return "", fmt.Errorf("entity id is required when no identity match exists")
	}
	if id, signature, err := g.findEntityByIdentity(entity); err != nil {
		return "", err
	} else if id != "" && id != entity.ID {
		if signature.Strategy == "reject" {
			return "", fmt.Errorf("entity %q duplicates identity %q owned by %q", entity.ID, signature.Value, id)
		}
		return id, nil
	}
	return entity.ID, nil
}

func (g *Graph) findEntityByIdentity(entity Entity) (string, identitySignature, error) {
	signatures := g.lookupIdentitySignatures(entity)
	ownerID := ""
	var ownerSignature identitySignature
	for _, signature := range signatures {
		id := g.identityIndex[entity.Kind].At(signature.Value)
		if id == "" {
			continue
		}
		if ownerID != "" && ownerID != id {
			return "", identitySignature{}, fmt.Errorf(
				"entity kind %q identities %q and %q resolve to conflicting owners %q and %q",
				entity.Kind,
				ownerSignature.Value,
				signature.Value,
				ownerID,
				id,
			)
		}
		if ownerID == "" || signature.Strategy == "reject" {
			ownerID = id
			ownerSignature = signature
		}
	}
	return ownerID, ownerSignature, nil
}

type identitySignature struct {
	Value    string
	Strategy string
}

func (g *Graph) identitySignatures(entity Entity) []identitySignature {
	ciSigs := g.ciIdentitySignatures(entity, entityConfidence(entity))
	srcSigs := g.sourceIdentitySignatures(entity.Sources)
	if len(ciSigs) == 0 && len(srcSigs) == 0 {
		return nil
	}
	var signatures []identitySignature
	if len(srcSigs) == 0 {
		signatures = ciSigs
	} else if len(ciSigs) == 0 {
		signatures = srcSigs
	} else {
		signatures = make([]identitySignature, 0, len(ciSigs)+len(srcSigs))
		signatures = append(signatures, ciSigs...)
		signatures = append(signatures, srcSigs...)
	}
	if len(signatures) > 1 {
		sortIdentitySignatures(signatures)
	}
	return signatures
}

func (g *Graph) lookupIdentitySignatures(entity Entity) []identitySignature {
	ciSigs := g.ciIdentitySignatures(entity, entity.Confidence)
	srcSigs := g.sourceIdentitySignatures(entity.Sources)
	hasDirect := entity.Source != "" && entity.ExternalID != ""
	total := len(ciSigs) + len(srcSigs)
	if hasDirect {
		total++
	}
	if total == 0 {
		return nil
	}
	signatures := make([]identitySignature, 0, total)
	signatures = append(signatures, ciSigs...)
	if hasDirect {
		signatures = append(signatures, g.sourceIdentitySignature(EntitySource{
			Source:     entity.Source,
			ExternalID: entity.ExternalID,
		}))
	}
	signatures = append(signatures, srcSigs...)
	if len(signatures) > 1 {
		sortIdentitySignatures(signatures)
	}
	return signatures
}

func (g *Graph) ciIdentitySignatures(entity Entity, confidence float64) []identitySignature {
	ciType, ok := g.CITypes[entity.Kind]
	if !ok || len(ciType.IdentityKeys) == 0 {
		return nil
	}
	var signatures []identitySignature
	for _, key := range ciType.IdentityKeys {
		if key.ConfidenceThreshold > 0 && confidence < key.ConfidenceThreshold {
			continue
		}
		if value, ok := ciIdentitySignature(entity, key, g.legacyIdentity); ok {
			signatures = append(signatures, identitySignature{Value: value, Strategy: key.Strategy})
		}
	}
	return signatures
}

// CIIdentitySignature returns the active identity of a stored entity,
// including the confidence of its recorded sources.
func CIIdentitySignature(entity Entity, key IdentityKey) (string, bool) {
	if key.ConfidenceThreshold > 0 && entityConfidence(entity) < key.ConfidenceThreshold {
		return "", false
	}
	return ciIdentitySignature(entity, key, false)
}

func ciIdentitySignature(entity Entity, key IdentityKey, legacy bool) (string, bool) {
	parts := []string{"rule", key.Name}
	var old []string
	for _, field := range key.Fields {
		value, ok := entity.Identity[field]
		if !ok {
			value, ok = entity.Fields[field]
		}
		scalar, scalarOK := ScalarIndexKey(value)
		if !ok || !scalarOK {
			return "", false
		}
		if legacy {
			old = append(old, field+"="+scalar)
		} else {
			parts = append(parts, field, scalar)
		}
	}
	if len(key.Fields) == 0 {
		return "", false
	}
	if legacy {
		return "rule:" + key.Name + "|" + strings.Join(old, "|"), true
	}
	return IdentityTuple(parts...), true
}

// IdentityTuple frames each component by its byte length. Embedded delimiters
// cannot move the boundary between two identifiers.
func IdentityTuple(parts ...string) string {
	var key strings.Builder
	n := 0
	for _, part := range parts {
		n += len(part) + 4
	}
	key.Grow(n)
	for _, part := range parts {
		key.WriteString(strconv.Itoa(len(part)))
		key.WriteByte(':')
		key.WriteString(part)
	}
	return key.String()
}

func (g *Graph) sourceIdentitySignatures(sources []EntitySource) []identitySignature {
	signatures := make([]identitySignature, 0, len(sources))
	for _, source := range sources {
		signatures = append(signatures, g.sourceIdentitySignature(source))
	}
	return signatures
}

func (g *Graph) sourceIdentitySignature(source EntitySource) identitySignature {
	value := IdentityTuple("source", source.Source, source.ExternalID)
	if g.legacyIdentity {
		value = "source:" + source.Source + "|external_id=" + source.ExternalID
	}
	return identitySignature{Value: value, Strategy: "merge"}
}

func legacyCommitIdentity(commit Commit) bool {
	return commit.LayoutVersion > 0 && commit.IdentityEncoding == 0
}

// WithCommitIdentity returns a graph with the requested matching rules, sharing
// unchanged data. A rule transition rebuilds the index in a private copy without
// applying mutations or updating entity timestamps and versions.
func (g *Graph) WithCommitIdentity(commit Commit) (*Graph, error) {
	if commit.IdentityEncoding >= 0 && commit.IdentityEncoding <= IdentityEncodingTuple && g.legacyIdentity == legacyCommitIdentity(commit) {
		return g, nil
	}
	clone := g.cloneForStorageImpact(storageMutationImpact{})
	if err := clone.useCommitIdentity(commit); err != nil {
		return nil, err
	}
	clone.cow = nil
	return clone, nil
}

// Only the identity index changes when old persisted commits are replayed.
// Published source graphs remain untouched when a mutation copy changes mode.
func (g *Graph) useCommitIdentity(commit Commit) error {
	if commit.IdentityEncoding < 0 || commit.IdentityEncoding > IdentityEncodingTuple {
		return fmt.Errorf("unsupported commit identity encoding %d", commit.IdentityEncoding)
	}
	legacy := legacyCommitIdentity(commit)
	if g.legacyIdentity == legacy {
		return nil
	}
	// A legacy delimiter can collapse two distinct tuple owners. Never
	// resolve a collision by the iteration order of a sharded map.
	next := Graph{
		CITypes: g.CITypes, legacyIdentity: legacy,
		identityIndex: make(map[string]*ShardedMap[string]),
	}
	for id, entity := range g.Entities.All() {
		signatures := next.identitySignatures(entity)
		if err := next.validateIdentityIndexAvailableWithSignatures(entity, signatures); err != nil {
			return fmt.Errorf("cannot switch commit identity encoding: %w", err)
		}
		if next.identityIndex[entity.Kind] == nil {
			next.identityIndex[entity.Kind] = NewShardedMap[string]()
		}
		for _, signature := range signatures {
			next.identityIndex[entity.Kind].Set(signature.Value, id)
		}
	}
	g.legacyIdentity, g.identityIndex = legacy, next.identityIndex
	return nil
}

func sortIdentitySignatures(signatures []identitySignature) {
	sort.Slice(signatures, func(i, j int) bool {
		return signatures[i].Value < signatures[j].Value
	})
}

func mergeEntityWithSpecs(existing, incoming Entity, fieldSpecs map[string]FieldSpec) Entity {
	return mergeEntityWithSpecsWithLegacy(existing, incoming, fieldSpecs, false)
}

func mergeEntityWithSpecsWithLegacy(existing, incoming Entity, fieldSpecs map[string]FieldSpec, legacyMerge bool) Entity {
	merged := copyEntity(existing)
	backfillFieldSources(&merged)
	incoming = copyEntity(incoming)
	backfillFieldSources(&incoming)
	for key, value := range incoming.Fields {
		if shouldAppendUnique(fieldSpecs[key], incoming, key) {
			if current, ok := merged.Fields[key]; ok {
				mergedValue, changed, ok := appendUniqueArrayField(current, value)
				if ok {
					if changed {
						merged.Fields[key] = mergedValue
						setFieldSource(&merged, key, betterFieldSource(fieldSourceOrEntityOwner(merged, key), fieldSourceOrEntityOwner(incoming, key)))
					}
					continue
				}
			}
		}
		if legacyMerge {
			if _, ok := merged.Fields[key]; !ok || entityRankCanOverwrite(incoming, existing) {
				merged.Fields[key] = copyAny(value)
				setFieldSource(&merged, key, fieldSourceOrEntityOwner(incoming, key))
			}
			continue
		}
		current, exists := merged.Fields[key]
		if !exists || isEmptyFieldValue(current) {
			if !exists || !isEmptyFieldValue(value) {
				merged.Fields[key] = copyAny(value)
				setFieldSource(&merged, key, fieldSourceOrEntityOwner(incoming, key))
			}
			continue
		}
		if isEmptyFieldValue(value) {
			continue
		}
		if incomingCanOverwrite(fieldSourceOrEntityOwner(merged, key), fieldSourceOrEntityOwner(incoming, key)) {
			merged.Fields[key] = copyAny(value)
			setFieldSource(&merged, key, fieldSourceOrEntityOwner(incoming, key))
		}
	}
	if len(incoming.Identity) > 0 && merged.Identity == nil {
		merged.Identity = make(map[string]any, len(incoming.Identity))
	}
	if legacyMerge {
		for key, value := range incoming.Identity {
			if _, ok := merged.Identity[key]; !ok || entityRankCanOverwrite(incoming, existing) {
				merged.Identity[key] = copyAny(value)
			}
		}
	} else {
		for key, value := range incoming.Identity {
			if fieldVal, hasField := merged.Fields[key]; hasField {
				merged.Identity[key] = copyAny(fieldVal)
			} else if _, ok := merged.Identity[key]; !ok || entityRankCanOverwrite(incoming, existing) {
				merged.Identity[key] = copyAny(value)
			}
		}
		for key := range merged.Identity {
			if fieldVal, hasField := merged.Fields[key]; hasField {
				merged.Identity[key] = copyAny(fieldVal)
			}
		}
	}
	merged.Sources = mergeSources(merged.Sources, incoming.Sources)
	merged.Confidence = maxFloat(existing.Confidence, incoming.Confidence)
	merged.SourceRank = maxInt(existing.SourceRank, incoming.SourceRank)
	merged.Source = firstNonEmpty(existing.Source, incoming.Source)
	merged.ExternalID = firstNonEmpty(existing.ExternalID, incoming.ExternalID)
	if !legacyMerge {
		incomingOwner := writeOwnerFromEntity(incoming, incoming.Version, incoming.UpdatedAt)
		if incoming.ExistenceSource != nil {
			incomingOwner = *incoming.ExistenceSource
		}
		if merged.ExistenceSource == nil || incomingCanOverwrite(*merged.ExistenceSource, incomingOwner) {
			ownerCopy := incomingOwner
			merged.ExistenceSource = &ownerCopy
		}
	}
	if incoming.ID != "" && incoming.ID != existing.ID {
		merged.MergedFrom = appendUnique(merged.MergedFrom, incoming.ID)
	}
	merged.MergedFrom = appendUnique(merged.MergedFrom, incoming.MergedFrom...)
	clearEntityWriteMetadata(&merged)
	return merged
}

func entityRankCanOverwrite(incoming Entity, existing Entity) bool {
	incomingPriority, incomingConfidence := bestEntitySourceRank(incoming)
	existingPriority, existingConfidence := bestEntitySourceRank(existing)
	if incomingPriority != existingPriority {
		return incomingPriority > existingPriority
	}
	return incomingConfidence >= existingConfidence
}

func entityConfidence(entity Entity) float64 {
	best := entity.Confidence
	for _, source := range entity.Sources {
		if source.Confidence > best {
			best = source.Confidence
		}
	}
	return best
}

func bestEntitySourceRank(entity Entity) (int, float64) {
	bestPriority := entity.SourceRank
	bestConfidence := entity.Confidence
	for _, source := range entity.Sources {
		if sourceRankBetter(source.Priority, source.Confidence, bestPriority, bestConfidence) {
			bestPriority = source.Priority
			bestConfidence = source.Confidence
		}
	}
	return bestPriority, bestConfidence
}

func mergeSources(left, right []EntitySource) []EntitySource {
	out := append([]EntitySource(nil), left...)
	seen := map[[2]string]int{}
	for i, source := range out {
		seen[[2]string{source.Source, source.ExternalID}] = i
	}
	for _, source := range right {
		key := [2]string{source.Source, source.ExternalID}
		if idx, ok := seen[key]; ok {
			if sourceRankBetter(source.Priority, source.Confidence, out[idx].Priority, out[idx].Confidence) {
				out[idx] = source
			} else if !source.ObservedAt.IsZero() {
				out[idx].ObservedAt = source.ObservedAt
			}
			if !source.Stale {
				out[idx].Stale = false
				out[idx].StaleAt = time.Time{}
			}
			continue
		}
		seen[key] = len(out)
		out = append(out, source)
	}
	return out
}

func sourceRankBetter(incomingPriority int, incomingConfidence float64, existingPriority int, existingConfidence float64) bool {
	if incomingPriority != existingPriority {
		return incomingPriority > existingPriority
	}
	return incomingConfidence > existingConfidence
}

func appendUnique(values []string, more ...string) []string {
	seen := make(map[string]struct{}, len(values)+len(more))
	out := make([]string, 0, len(values)+len(more))
	for _, slice := range [][]string{values, more} {
		for _, value := range slice {
			if value == "" {
				continue
			}
			if _, ok := seen[value]; ok {
				continue
			}
			seen[value] = struct{}{}
			out = append(out, value)
		}
	}
	return out
}

func firstNonEmpty(left, right string) string {
	if left != "" {
		return left
	}
	return right
}

func maxFloat(left, right float64) float64 {
	if left > right {
		return left
	}
	return right
}

func maxInt(left, right int) int {
	if left > right {
		return left
	}
	return right
}
