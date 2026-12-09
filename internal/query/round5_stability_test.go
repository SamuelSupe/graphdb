package query

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

// TestProp_Round5_GraphQLRejectsIntrospectionAndFragmentDAGBomb verifies P0-D2:
//  1. __schema and __type introspection queries are rejected upfront before validation.
//  2. Exponential fragment DAGs (2^22 expanded selections from <50 raw selections)
//     are rejected in milliseconds BEFORE gqlparser validator.Validate runs, preventing
//     uninterruptible CPU DoS and QueryAdmission starvation.
func TestProp_Round5_GraphQLRejectsIntrospectionAndFragmentDAGBomb(t *testing.T) {
	for _, intro := range []string{
		`query { __schema { types { name } } }`,
		`query { __type(name: "Query") { name } }`,
	} {
		_, errs := ParseGraphQL(GraphQLRequest{Query: intro})
		if len(errs) == 0 {
			t.Fatalf("expected introspection query %q to be rejected", intro)
		}
	}

	// Build a 22-level binary-branching fragment DAG: 2^22 = 4,194,304 expanded
	// selections from only ~66 raw AST selections.
	var sb strings.Builder
	sb.WriteString("query Bomb { ...F0 }\n")
	for i := 0; i < 22; i++ {
		fmt.Fprintf(&sb, "fragment F%d on Query { ...F%d ...F%d }\n", i, i+1, i+1)
	}
	sb.WriteString("fragment F22 on Query { __typename }\n")

	started := time.Now()
	_, errs := ParseGraphQL(GraphQLRequest{Query: sb.String()})
	elapsed := time.Since(started)
	if len(errs) == 0 {
		t.Fatal("expected exponential fragment DAG to be rejected")
	}
	if elapsed > 500*time.Millisecond {
		t.Fatalf("fragment DAG rejection took %v (want <500ms); exponential validator blowup was not blocked", elapsed)
	}
}
