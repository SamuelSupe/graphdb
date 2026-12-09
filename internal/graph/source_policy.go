package graph

import (
	"fmt"
	"math"
	"sort"
	"strings"
)

func NormalizeSourcePolicy(policy SourcePolicy) (SourcePolicy, error) {
	seen := map[string]struct{}{}
	items := make([]SourcePolicyItem, 0, len(policy.Sources))
	for _, item := range policy.Sources {
		item.Name = strings.TrimSpace(item.Name)
		if item.Name == "" {
			return SourcePolicy{}, fmt.Errorf("source policy source name is required")
		}
		if _, ok := seen[item.Name]; ok {
			return SourcePolicy{}, fmt.Errorf("duplicate source policy source %q", item.Name)
		}
		seen[item.Name] = struct{}{}
		items = append(items, item)
	}
	policy.Sources = items
	aliasRules, err := normalizeFieldAliasRules(policy.FieldAliases)
	if err != nil {
		return SourcePolicy{}, err
	}
	policy.FieldAliases = aliasRules
	priorityRules, err := normalizeFieldPriorityRules(policy.FieldPriorities)
	if err != nil {
		return SourcePolicy{}, err
	}
	policy.FieldPriorities = priorityRules
	return policy, nil
}

func normalizeFieldAliasRules(rules []FieldAliasRule) ([]FieldAliasRule, error) {
	seen := map[string]struct{}{}
	out := make([]FieldAliasRule, 0, len(rules))
	for _, rule := range rules {
		rule.Source = strings.TrimSpace(rule.Source)
		rule.Kind = strings.TrimSpace(rule.Kind)
		if rule.Source == "" {
			return nil, fmt.Errorf("source policy field alias source is required")
		}
		aliases := make(map[string]string, len(rule.Aliases))
		for alias, canonical := range rule.Aliases {
			alias = strings.TrimSpace(alias)
			canonical = strings.TrimSpace(canonical)
			if alias == "" || canonical == "" {
				return nil, fmt.Errorf("source policy field alias and canonical field are required")
			}
			if alias == canonical {
				continue
			}
			key := rule.Source + "\x00" + rule.Kind + "\x00" + alias
			if _, ok := seen[key]; ok {
				return nil, fmt.Errorf("duplicate source policy field alias %q for source %q kind %q", alias, rule.Source, rule.Kind)
			}
			seen[key] = struct{}{}
			aliases[alias] = canonical
		}
		if len(aliases) == 0 {
			continue
		}
		rule.Aliases = aliases
		out = append(out, rule)
	}
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].Source != out[j].Source {
			return out[i].Source < out[j].Source
		}
		return out[i].Kind < out[j].Kind
	})
	return out, nil
}

func normalizeFieldPriorityRules(rules []FieldPriorityRule) ([]FieldPriorityRule, error) {
	seen := map[string]struct{}{}
	out := make([]FieldPriorityRule, 0, len(rules))
	for _, rule := range rules {
		rule.Source = strings.TrimSpace(rule.Source)
		rule.Kind = strings.TrimSpace(rule.Kind)
		if rule.Source == "" {
			return nil, fmt.Errorf("source policy field priority source is required")
		}
		fields := make(map[string]int, len(rule.Fields))
		for field, priority := range rule.Fields {
			field = strings.TrimSpace(field)
			if field == "" {
				return nil, fmt.Errorf("source policy field priority field is required")
			}
			key := rule.Source + "\x00" + rule.Kind + "\x00" + field
			if _, ok := seen[key]; ok {
				return nil, fmt.Errorf("duplicate source policy field priority %q for source %q kind %q", field, rule.Source, rule.Kind)
			}
			seen[key] = struct{}{}
			fields[field] = priority
		}
		if len(fields) == 0 {
			continue
		}
		rule.Fields = fields
		out = append(out, rule)
	}
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].Source != out[j].Source {
			return out[i].Source < out[j].Source
		}
		return out[i].Kind < out[j].Kind
	})
	return out, nil
}

func (p SourcePolicy) PriorityFor(source string, fallback int) int {
	source = strings.TrimSpace(source)
	for _, item := range p.Sources {
		if item.Name == source {
			return item.Priority
		}
	}
	return p.DefaultPriority
}

type policyScopeKey struct {
	source string
	kind   string
}

type sourcePolicyIndex struct {
	defaultPriority int
	priorities      map[string]int
	aliases         map[policyScopeKey]map[string]string
	fieldPriorities map[policyScopeKey]map[string]int
}

func newSourcePolicyIndex(policy SourcePolicy) *sourcePolicyIndex {
	idx := &sourcePolicyIndex{
		defaultPriority: policy.DefaultPriority,
	}
	if len(policy.Sources) > 0 {
		idx.priorities = make(map[string]int, len(policy.Sources))
		for _, item := range policy.Sources {
			idx.priorities[item.Name] = item.Priority
		}
	}
	if len(policy.FieldAliases) > 0 {
		idx.aliases = make(map[policyScopeKey]map[string]string, len(policy.FieldAliases))
		for _, rule := range policy.FieldAliases {
			key := policyScopeKey{source: rule.Source, kind: rule.Kind}
			m := idx.aliases[key]
			if m == nil {
				m = make(map[string]string, len(rule.Aliases))
				idx.aliases[key] = m
			}
			for alias, canonical := range rule.Aliases {
				m[alias] = canonical
			}
		}
	}
	if len(policy.FieldPriorities) > 0 {
		idx.fieldPriorities = make(map[policyScopeKey]map[string]int, len(policy.FieldPriorities))
		for _, rule := range policy.FieldPriorities {
			key := policyScopeKey{source: rule.Source, kind: rule.Kind}
			m := idx.fieldPriorities[key]
			if m == nil {
				m = make(map[string]int, len(rule.Fields))
				idx.fieldPriorities[key] = m
			}
			for field, priority := range rule.Fields {
				m[field] = priority
			}
		}
	}
	return idx
}

func (idx *sourcePolicyIndex) priorityFor(source string) int {
	if p, ok := idx.priorities[strings.TrimSpace(source)]; ok {
		return p
	}
	return idx.defaultPriority
}

func (idx *sourcePolicyIndex) aliasesFor(source, kind string) map[string]string {
	if len(idx.aliases) == 0 {
		return nil
	}
	source = strings.TrimSpace(source)
	kind = strings.TrimSpace(kind)
	global := idx.aliases[policyScopeKey{source: source}]
	var scoped map[string]string
	if kind != "" {
		scoped = idx.aliases[policyScopeKey{source: source, kind: kind}]
	}
	if len(scoped) == 0 {
		return global
	}
	if len(global) == 0 {
		return scoped
	}
	merged := make(map[string]string, len(global)+len(scoped))
	for alias, canonical := range global {
		merged[alias] = canonical
	}
	for alias, canonical := range scoped {
		merged[alias] = canonical
	}
	return merged
}

func (idx *sourcePolicyIndex) fieldPriorityFor(source, kind, field string) (int, bool) {
	if len(idx.fieldPriorities) == 0 {
		return 0, false
	}
	if kind != "" {
		if m := idx.fieldPriorities[policyScopeKey{source: source, kind: kind}]; m != nil {
			if p, ok := m[field]; ok {
				return p, true
			}
		}
	}
	if m := idx.fieldPriorities[policyScopeKey{source: source}]; m != nil {
		if p, ok := m[field]; ok {
			return p, true
		}
	}
	return 0, false
}

func ApplySourcePolicy(mutations Mutations, policy SourcePolicy) (Mutations, ApplyReport, error) {
	return ApplySourcePolicyWithKindResolver(mutations, policy, nil)
}

func ApplySourcePolicyWithKindResolver(mutations Mutations, policy SourcePolicy, resolveKind func(id string) string) (Mutations, ApplyReport, error) {
	if len(mutations.UpsertEntities) == 0 && len(mutations.ConditionalEntities) == 0 && len(mutations.SplitEntities) == 0 && len(mutations.UpsertEdges) == 0 && len(mutations.DeleteEdgeRequests) == 0 &&
		len(mutations.DeleteEntityRequests) == 0 && len(mutations.MarkSourceStale) == 0 {
		return mutations, ApplyReport{}, nil
	}
	var err error
	mutations, err = PrepareEntityFieldWrites(mutations)
	if err != nil {
		return Mutations{}, ApplyReport{}, err
	}
	policy, err = NormalizeSourcePolicy(policy)
	if err != nil {
		return Mutations{}, ApplyReport{}, err
	}
	idx := newSourcePolicyIndex(policy)
	report := ApplyReport{}
	upsertKinds := make(map[string]string, len(mutations.UpsertEntities))
	for i := range mutations.UpsertEntities {
		mutations.UpsertEntities[i].FieldSources = nil
		applyPolicyToEntityIndexed(&mutations.UpsertEntities[i], idx)
		report.Suppressed = append(report.Suppressed, applyFieldAliasesToEntityIndexed(&mutations.UpsertEntities[i], idx)...)
		applyFieldPrioritiesToEntity(&mutations.UpsertEntities[i], idx)
		if mutations.UpsertEntities[i].ID != "" && mutations.UpsertEntities[i].Kind != "" {
			upsertKinds[mutations.UpsertEntities[i].ID] = mutations.UpsertEntities[i].Kind
		}
	}
	mutations.ConditionalEntities = append([]ConditionalEntityMutation(nil), mutations.ConditionalEntities...)
	for i := range mutations.ConditionalEntities {
		kindResolver := func(id string) string {
			if k := upsertKinds[id]; k != "" {
				return k
			}
			if resolveKind != nil {
				return resolveKind(id)
			}
			return ""
		}
		applyPolicyToConditionalEntity(&mutations.ConditionalEntities[i], idx, kindResolver)
	}
	for i := range mutations.SplitEntities {
		for j := range mutations.SplitEntities[i].Entities {
			mutations.SplitEntities[i].Entities[j].FieldSources = nil
			applyPolicyToEntityIndexed(&mutations.SplitEntities[i].Entities[j], idx)
			report.Suppressed = append(report.Suppressed, applyFieldAliasesToEntityIndexed(&mutations.SplitEntities[i].Entities[j], idx)...)
			applyFieldPrioritiesToEntity(&mutations.SplitEntities[i].Entities[j], idx)
		}
	}
	mutations.DeleteEntityRequests = append([]EntityDeleteRequest(nil), mutations.DeleteEntityRequests...)
	for i := range mutations.DeleteEntityRequests {
		applyPolicyToEntityDelete(&mutations.DeleteEntityRequests[i], idx)
	}
	mutations.MarkSourceStale = append([]SourceStaleRequest(nil), mutations.MarkSourceStale...)
	for i := range mutations.MarkSourceStale {
		applyPolicyToSourceStale(&mutations.MarkSourceStale[i], idx)
	}
	mutations.UpsertEdges = append([]Edge(nil), mutations.UpsertEdges...)
	for i := range mutations.UpsertEdges {
		applyPolicyToEdge(&mutations.UpsertEdges[i], idx)
	}
	mutations.DeleteEdgeRequests = append([]EdgeDeleteRequest(nil), mutations.DeleteEdgeRequests...)
	for i := range mutations.DeleteEdgeRequests {
		applyPolicyToEdgeDelete(&mutations.DeleteEdgeRequests[i], idx)
	}
	return mutations, report, nil
}

func applyPolicyToEntity(entity *Entity, policy SourcePolicy) {
	applyPolicyToEntityIndexed(entity, newSourcePolicyIndex(policy))
}

func applyPolicyToEntityIndexed(entity *Entity, idx *sourcePolicyIndex) {
	entity.Source = strings.TrimSpace(entity.Source)
	entity.ExternalID = strings.TrimSpace(entity.ExternalID)
	rawSources := entity.Sources
	entity.Sources = make([]EntitySource, 0, len(rawSources))
	seen := make(map[string]int, len(rawSources))
	for _, item := range rawSources {
		item.Source = strings.TrimSpace(item.Source)
		item.ExternalID = strings.TrimSpace(item.ExternalID)
		if item.Source == "" || item.ExternalID == "" {
			continue
		}
		if math.IsNaN(item.Confidence) || math.IsInf(item.Confidence, 0) || item.Confidence < 0 || item.Confidence > 1 {
			item.Confidence = 0
		}
		item.Priority = idx.priorityFor(item.Source)
		key := item.Source + "\x00" + item.ExternalID
		if pos, exists := seen[key]; exists {
			if item.Priority > entity.Sources[pos].Priority ||
				(item.Priority == entity.Sources[pos].Priority && item.Confidence > entity.Sources[pos].Confidence) {
				entity.Sources[pos] = item
			}
			continue
		}
		seen[key] = len(entity.Sources)
		entity.Sources = append(entity.Sources, item)
	}
	if entity.Source == "" && entity.ExternalID == "" && len(entity.Sources) == 1 {
		entity.Source = entity.Sources[0].Source
		entity.ExternalID = entity.Sources[0].ExternalID
		entity.Confidence = entity.Sources[0].Confidence
		entity.SourceRank = entity.Sources[0].Priority
		return
	}
	entity.SourceRank = idx.priorityFor(entity.Source)
}

func applyPolicyToEdge(edge *Edge, idx *sourcePolicyIndex) {
	edge.Source = strings.TrimSpace(edge.Source)
	edge.SourceRank = idx.priorityFor(edge.Source)
	edge.Sources = append([]EdgeSource(nil), edge.Sources...)
	for i := range edge.Sources {
		edge.Sources[i].Source = strings.TrimSpace(edge.Sources[i].Source)
		edge.Sources[i].Priority = idx.priorityFor(edge.Sources[i].Source)
	}
}

func applyPolicyToEdgeDelete(request *EdgeDeleteRequest, idx *sourcePolicyIndex) {
	request.Source = strings.TrimSpace(request.Source)
	request.SourceRank = idx.priorityFor(request.Source)
}

func applyPolicyToEntityDelete(request *EntityDeleteRequest, idx *sourcePolicyIndex) {
	request.Source = strings.TrimSpace(request.Source)
	request.SourceRank = idx.priorityFor(request.Source)
}

func applyPolicyToSourceStale(request *SourceStaleRequest, idx *sourcePolicyIndex) {
	request.Source = strings.TrimSpace(request.Source)
	request.SourceRank = idx.priorityFor(request.Source)
}

func applyPolicyToConditionalEntity(mutation *ConditionalEntityMutation, idx *sourcePolicyIndex, resolveKind func(string) string) {
	mutation.Source = strings.TrimSpace(mutation.Source)
	mutation.Kind = strings.TrimSpace(mutation.Kind)
	if mutation.Source != "" {
		mutation.SourceRank = idx.priorityFor(mutation.Source)
	}
	effectiveKind := mutation.Kind
	if effectiveKind == "" && resolveKind != nil && mutation.ID != "" {
		effectiveKind = strings.TrimSpace(resolveKind(strings.TrimSpace(mutation.ID)))
	}
	aliases := idx.aliasesFor(mutation.Source, effectiveKind)
	if len(aliases) > 0 {
		if len(mutation.SetFields) > 0 {
			rewritten := make(Fields, len(mutation.SetFields))
			// Sort field keys so competing aliases mapping to the same canonical field
			// resolve deterministically across Go map iterations (canonical field wins first,
			// then lexicographically smallest alias).
			keys := make([]string, 0, len(mutation.SetFields))
			for field := range mutation.SetFields {
				keys = append(keys, field)
			}
			sort.Strings(keys)
			for _, field := range keys {
				value := mutation.SetFields[field]
				canonical := field
				if mapped, ok := aliases[field]; ok && mapped != "" {
					canonical = mapped
				}
				if canonical == field {
					rewritten[canonical] = value
					continue
				}
				if _, explicitCanonical := mutation.SetFields[canonical]; explicitCanonical {
					continue
				}
				if _, alreadyMapped := rewritten[canonical]; !alreadyMapped {
					rewritten[canonical] = value
				}
			}
			mutation.SetFields = rewritten
		}
		if len(mutation.UnsetFields) > 0 {
			rewrittenUnset := make([]string, 0, len(mutation.UnsetFields))
			for _, field := range mutation.UnsetFields {
				if mapped, ok := aliases[field]; ok && mapped != "" {
					field = mapped
				}
				rewrittenUnset = append(rewrittenUnset, field)
			}
			mutation.UnsetFields = rewrittenUnset
		}
	}
	mutation.FieldPriorities = nil
	if mutation.Source != "" && len(mutation.SetFields) > 0 {
		for field := range mutation.SetFields {
			if p, ok := idx.fieldPriorityFor(mutation.Source, effectiveKind, field); ok {
				if mutation.FieldPriorities == nil {
					mutation.FieldPriorities = make(map[string]int, len(mutation.SetFields))
				}
				mutation.FieldPriorities[field] = p
			}
		}
	}
}
