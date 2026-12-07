package main

import (
	"context"
	"fmt"
	"os"

	"gitlab.jiagouyun.com/guance/graphdb/internal/query"
	"gitlab.jiagouyun.com/guance/graphdb/internal/storage"
)

func runQuery(ctx context.Context, args []string, store *storage.TenantStore) error {
	if len(args) != 2 {
		return fmt.Errorf("usage: graphdb query <tenant-id> <query.json>")
	}
	var request query.Request
	if err := readJSONFile(args[1], &request); err != nil {
		return err
	}
	return executeQuery(ctx, store, args[0], request)
}

func runGraphQL(ctx context.Context, args []string, store *storage.TenantStore) error {
	if len(args) != 2 {
		return fmt.Errorf("usage: graphdb graphql <tenant-id> <graphql-request.json>")
	}
	var document query.GraphQLRequest
	if err := readJSONFile(args[1], &document); err != nil {
		return err
	}
	plan, requestErrors := query.ParseGraphQL(document)
	if len(requestErrors) > 0 {
		return requestErrors
	}
	g, _, err := store.Load(ctx, args[0])
	if err != nil {
		return err
	}
	response, err := query.ExecuteContext(ctx, g, plan.Request)
	if err != nil {
		return err
	}
	return printJSON(map[string]any{"data": plan.Data(response)})
}

// runGQL preserves the 1.0 FIND/MATCH text DSL compatibility command.
// It does not parse GraphQL documents.
func runGQL(ctx context.Context, args []string, store *storage.TenantStore) error {
	if len(args) != 2 {
		return fmt.Errorf("usage: graphdb gql <tenant-id> <query.gql>")
	}
	data, err := os.ReadFile(args[1])
	if err != nil {
		return err
	}
	request, err := query.ParseGQL(string(data))
	if err != nil {
		return err
	}
	return executeQuery(ctx, store, args[0], request)
}

func saveQuery(ctx context.Context, args []string, store *storage.TenantStore) error {
	if len(args) != 2 {
		return fmt.Errorf("usage: graphdb save-query <tenant-id> <saved-query.json>")
	}
	var saved storage.SavedQuery
	if err := readJSONFile(args[1], &saved); err != nil {
		return err
	}
	saved, err := store.SaveQuery(ctx, args[0], saved)
	if err != nil {
		return err
	}
	return printJSON(saved)
}

func listQueries(ctx context.Context, args []string, store *storage.TenantStore) error {
	if len(args) != 1 {
		return fmt.Errorf("usage: graphdb list-queries <tenant-id>")
	}
	queries, err := store.ListSavedQueries(ctx, args[0])
	if err != nil {
		return err
	}
	return printJSON(map[string]any{"queries": queries})
}

func runSavedQuery(ctx context.Context, args []string, store *storage.TenantStore) error {
	if len(args) != 2 {
		return fmt.Errorf("usage: graphdb run-saved-query <tenant-id> <name>")
	}
	saved, err := store.GetSavedQuery(ctx, args[0], args[1])
	if err != nil {
		return err
	}
	return executeQuery(ctx, store, args[0], saved.Request)
}

func executeQuery(ctx context.Context, store *storage.TenantStore, tenantID string, request query.Request) error {
	g, _, err := store.Load(ctx, tenantID)
	if err != nil {
		return err
	}
	response, err := query.ExecuteContext(ctx, g, request)
	if err != nil {
		return err
	}
	return printJSON(response)
}
