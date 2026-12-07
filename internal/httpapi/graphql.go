package httpapi

import (
	"net/http"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/query"
	"gitlab.jiagouyun.com/guance/graphdb/internal/storage"

	"github.com/vektah/gqlparser/v2/ast"
	"github.com/vektah/gqlparser/v2/gqlerror"
)

type graphQLResponse struct {
	Data   map[string]any `json:"data,omitempty"`
	Errors gqlerror.List  `json:"errors,omitempty"`
}

func (s *Server) queryGraphQL(w http.ResponseWriter, r *http.Request) {
	tenantID, ok := tenantFromRequest(w, r)
	if !ok {
		return
	}
	var body query.GraphQLRequest
	if !decodeJSONBody(w, r, &body, maxQueryRequestBytes) {
		return
	}
	start := time.Now()
	release, admitErr := s.acquireQuery(r.Context(), tenantID)
	if admitErr != nil {
		s.observeQuery(r.Context(), tenantID, query.Request{Op: "graphql"}, query.Response{}, admitErr, time.Since(start))
		status, apiError := queryErrorResponse(admitErr)
		if status == http.StatusTooManyRequests {
			w.Header().Set("Retry-After", "1")
		}
		writeJSON(w, status, graphQLResponse{
			Errors: gqlerror.List{&gqlerror.Error{
				Message: apiError.Message,
				Extensions: map[string]any{
					"code":       apiError.Code,
					"retryable":  apiError.Retryable,
					"httpStatus": status,
				},
			}},
		})
		return
	}
	defer release()
	plan, requestErrors := query.ParseGraphQL(body)
	if len(requestErrors) > 0 {
		s.observeQuery(r.Context(), tenantID, query.Request{Op: "graphql"}, query.Response{}, requestErrors[0], time.Since(start))
		writeJSON(w, http.StatusBadRequest, graphQLResponse{Errors: requestErrors})
		return
	}
	request := plan.Request
	if isAPITracing(r.Context()) {
		setAPITraceAttributes(r.Context(), queryRequestTraceAttributes(request)...)
	}
	ctx, queryID, finish := s.QueryRegistry.Start(
		r.Context(), tenantID, request, "POST /v1/query/graphql", r.RemoteAddr,
	)
	defer finish()
	w.Header().Set("X-GraphDB-Query-ID", queryID)
	var response query.Response
	err := query.ValidateRequest(request)
	if err == nil {
		execCtx, cancel := queryRequestContext(ctx, request)
		defer cancel()
		r = r.WithContext(storage.WithQueryReadMemo(execCtx))
		response, err = s.executeQueryAdmitted(r, tenantID, request)
		err = normalizeQueryExecutionError(execCtx, err)
	}
	s.observeQuery(r.Context(), tenantID, request, response, err, time.Since(start))
	if err != nil {
		status, apiError := queryErrorResponse(err)
		writeJSON(w, http.StatusOK, graphQLResponse{
			Data: map[string]any{plan.RootName: nil},
			Errors: gqlerror.List{&gqlerror.Error{
				Message: apiError.Message,
				Path:    ast.Path{ast.PathName(plan.RootName)},
				Extensions: map[string]any{
					"code":       apiError.Code,
					"retryable":  apiError.Retryable,
					"httpStatus": status,
					"detail":     apiError.Detail,
				},
			}},
		})
		return
	}
	writeJSON(w, http.StatusOK, graphQLResponse{Data: plan.Data(response)})
}
