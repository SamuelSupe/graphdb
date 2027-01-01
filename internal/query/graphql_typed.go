package query

import (
	"fmt"
	"sort"
	"strings"
	"unicode"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"github.com/vektah/gqlparser/v2/ast"
	"github.com/vektah/gqlparser/v2/gqlerror"
	"github.com/vektah/gqlparser/v2/parser"
)

// BuildTypedGraphQLSDL dynamically generates a read-only typed GraphQL schema
// SDL from the tenant graph's EntityTypes (CITypes) and RelationTypes while
// preserving the generic `graph(request: QueryRequest!)` escape hatch.
func BuildTypedGraphQLSDL(g *graph.Graph) string {
	var b strings.Builder
	b.WriteString("scalar JSON\nscalar Long\nscalar QueryRequest\n\n")
	b.WriteString("type GraphQueryResult {\n")
	b.WriteString("  version: Long!\n")
	b.WriteString("  results: [JSON!]!\n")
	b.WriteString("  nextCursor: String\n")
	b.WriteString("  stats: JSON!\n")
	b.WriteString("  aggregates: JSON\n")
	b.WriteString("  groups: [JSON!]\n")
	b.WriteString("  plan: JSON\n")
	b.WriteString("  profile: [JSON!]\n")
	b.WriteString("}\n\n")

	typeNames := make([]string, 0)
	if g != nil {
		for name := range g.CITypes {
			typeNames = append(typeNames, name)
		}
	}
	sort.Strings(typeNames)

	b.WriteString("type Query {\n")
	b.WriteString("  graph(request: QueryRequest!): GraphQueryResult!\n")
	usedFields := map[string]bool{"graph": true}
	for _, kind := range typeNames {
		singular := graphQLFieldName(kind)
		if singular == "" || usedFields[singular] {
			continue
		}
		usedFields[singular] = true
		b.WriteString(fmt.Sprintf("  %s(id: ID!, minVersion: Long, allowStale: Boolean): GraphQueryResult!\n", singular))
		plural := singular + "List"
		if !usedFields[plural] {
			usedFields[plural] = true
			b.WriteString(fmt.Sprintf("  %s(limit: Int, cursor: String, filters: JSON, where: [JSON!], sort: [JSON!], minVersion: Long, allowStale: Boolean): GraphQueryResult!\n", plural))
		}
	}
	b.WriteString("}\n")
	return b.String()
}

// ParseTypedGraphQL compiles a GraphQL query against a tenant graph's dynamic
// schema (falling back to ParseGraphQL for generic `graph(...)` queries).
func ParseTypedGraphQL(g *graph.Graph, req GraphQLRequest) (GraphQLPlan, gqlerror.List) {
	if err := validateGraphQLDocumentShape(req.Query); err != nil {
		return GraphQLPlan{}, gqlerror.List{gqlerror.Errorf("%s", err.Error())}
	}
	if len(req.Variables) > 0 {
		if err := validateJSONValueShape(req.Variables); err != nil {
			return GraphQLPlan{}, gqlerror.List{gqlerror.Errorf("GraphQL variables %v", err)}
		}
	}
	doc, parseErr := parser.ParseQueryWithTokenLimit(&ast.Source{Name: "query.graphql", Input: req.Query}, maxGraphQLTokens)
	if parseErr != nil {
		return GraphQLPlan{}, graphQLErrorFrom(parseErr)
	}
	if err := validateGraphQLDocumentLimits(doc); err != nil {
		return GraphQLPlan{}, gqlerror.List{gqlerror.Errorf("%s", err.Error())}
	}
	var op *ast.OperationDefinition
	for _, candidate := range doc.Operations {
		if req.OperationName == "" || candidate.Name == req.OperationName {
			op = candidate
			break
		}
	}
	if op == nil || op.Operation != ast.Query || len(op.SelectionSet) != 1 {
		return ParseGraphQL(req)
	}
	rootField, ok := op.SelectionSet[0].(*ast.Field)
	if !ok || rootField.Name == "graph" {
		return ParseGraphQL(req)
	}
	fieldToKind := map[string]struct {
		kind   string
		isList bool
	}{}
	if g != nil {
		names := make([]string, 0, len(g.CITypes))
		for name := range g.CITypes {
			names = append(names, name)
		}
		sort.Strings(names)
		for _, kind := range names {
			singular := graphQLFieldName(kind)
			if singular == "" {
				continue
			}
			if _, exists := fieldToKind[singular]; !exists {
				fieldToKind[singular] = struct {
					kind   string
					isList bool
				}{kind: kind, isList: false}
				fieldToKind[singular+"List"] = struct {
					kind   string
					isList bool
				}{kind: kind, isList: true}
			}
		}
	}
	entry, found := fieldToKind[rootField.Name]
	if !found {
		return GraphQLPlan{}, gqlerror.List{gqlerror.Errorf("unknown typed GraphQL root field %q", rootField.Name)}
	}
	queryReq := Request{Op: "match", Kind: entry.kind}
	for _, arg := range rootField.Arguments {
		val, err := arg.Value.Value(req.Variables)
		if err != nil {
			return GraphQLPlan{}, gqlerror.List{gqlerror.Errorf("invalid argument %q: %v", arg.Name, err)}
		}
		switch arg.Name {
		case "id":
			if s, ok := val.(string); ok && s != "" {
				queryReq.ID = s
				queryReq.Where = append(queryReq.Where, Filter{Field: "id", Op: "eq", Value: s})
				queryReq.Limit = 1
			}
		case "limit":
			if n, ok := toIntArg(val); ok {
				queryReq.Limit = n
			}
		case "cursor":
			if s, ok := val.(string); ok {
				queryReq.Cursor = s
			}
		case "minVersion":
			if n, ok := toInt64Arg(val); ok {
				queryReq.MinVersion = n
			}
		case "allowStale":
			if b, ok := val.(bool); ok {
				queryReq.AllowStale = b
			}
		case "filters":
			if m, ok := val.(map[string]any); ok {
				queryReq.Filters = graph.Fields(m)
			}
		}
	}
	if !entry.isList && queryReq.ID == "" {
		return GraphQLPlan{}, gqlerror.List{gqlerror.Errorf("field %q requires argument id", rootField.Name)}
	}
	alias := rootField.Alias
	if alias == "" {
		alias = rootField.Name
	}
	selected := make([]graphQLResultField, 0, len(rootField.SelectionSet))
	for _, sel := range rootField.SelectionSet {
		f, ok := sel.(*ast.Field)
		if !ok {
			continue
		}
		outKey := f.Alias
		if outKey == "" {
			outKey = f.Name
		}
		selected = append(selected, graphQLResultField{Name: f.Name, ResponseName: outKey})
	}
	if len(selected) == 0 {
		selected = []graphQLResultField{
			{Name: "version", ResponseName: "version"},
			{Name: "results", ResponseName: "results"},
		}
	}
	return GraphQLPlan{
		RootName:     alias,
		Request:      queryReq,
		resultFields: selected,
	}, nil
}

func graphQLFieldName(kind string) string {
	var b strings.Builder
	for i, r := range kind {
		if unicode.IsLetter(r) || (i > 0 && (unicode.IsDigit(r) || r == '_')) {
			b.WriteRune(r)
		} else if b.Len() > 0 {
			b.WriteByte('_')
		}
	}
	name := strings.Trim(b.String(), "_")
	if name == "" {
		return ""
	}
	return strings.ToLower(name[:1]) + name[1:]
}

func toIntArg(val any) (int, bool) {
	switch v := val.(type) {
	case int:
		return v, true
	case int64:
		return int(v), true
	case float64:
		return int(v), true
	default:
		return 0, false
	}
}

func toInt64Arg(val any) (int64, bool) {
	switch v := val.(type) {
	case int:
		return int64(v), true
	case int64:
		return v, true
	case float64:
		return int64(v), true
	default:
		return 0, false
	}
}
