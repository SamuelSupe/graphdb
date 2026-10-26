package httpapi

import (
	"context"
	"errors"
	"fmt"
	"gitlab.jiagouyun.com/guance/graphdb/internal/storage"
	"net/http"
	"strconv"
	"strings"
	"time"
)

const statusClientClosedRequest = 499
const writeExecutionTimeoutParameter = "write_execution_timeout_ms"

func (s *Server) writeExecutionContext(parent context.Context, override ...*time.Duration) (context.Context, context.CancelFunc) {
	var requested *time.Duration
	if len(override) > 0 {
		requested = override[0]
	}
	timeout := s.writeExecutionTimeout(requested)
	if timeout <= 0 || storage.IsReplicatedContext(parent) {
		return parent, func() {}
	}
	return context.WithTimeout(parent, timeout)
}

func (s *Server) writeExecutionTimeout(override *time.Duration) time.Duration {
	if override != nil {
		return *override
	}
	return s.WriteExecutionTimeout
}

func writeExecutionTimeoutFromRequest(r *http.Request) (*time.Duration, error) {
	return optionalMillisecondsDurationFromRequest(r, writeExecutionTimeoutParameter)
}

func optionalMillisecondsDurationFromRequest(r *http.Request, parameter string) (*time.Duration, error) {
	values, exists := r.URL.Query()[parameter]
	if !exists {
		return nil, nil
	}
	if len(values) != 1 || strings.TrimSpace(values[0]) == "" {
		return nil, fmt.Errorf("%s must be a non-negative integer", parameter)
	}
	milliseconds, err := strconv.ParseInt(strings.TrimSpace(values[0]), 10, 64)
	if err != nil || milliseconds < 0 {
		return nil, fmt.Errorf("%s must be a non-negative integer", parameter)
	}
	timeout, err := time.ParseDuration(strconv.FormatInt(milliseconds, 10) + "ms")
	if err != nil {
		return nil, fmt.Errorf("%s must be a non-negative integer", parameter)
	}
	return &timeout, nil
}

func writeRequestError(w http.ResponseWriter, err error) {
	switch {
	case err == nil:
		return
	case errors.Is(err, context.Canceled):
		writeErrorErr(w, statusClientClosedRequest, err)
	default:
		writeErrorErr(w, http.StatusGatewayTimeout, err)
	}
}
