package storage

import (
	"bytes"
	"context"
	"errors"
	"math/rand/v2"
	"net/http"
	"strconv"
	"strings"
	"time"

	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

type s3CreateRetryKey struct{}

type s3CreateRetry struct {
	key         string
	budget      time.Duration
	maxAttempts int
	recheck     func(attempt int, delay time.Duration) error
}

// Conditional operations normally have one attempt. Only a caller that owns
// this exact immutable key may opt in to retrying an explicit throttle. Keep
// retries inside the logical PUT so pressure records its full latency and
// final outcome. A transport failure or a conflict is never a successful PUT.
func (s *S3Store) putConditionalObject(ctx context.Context, input *s3.PutObjectInput, data []byte) (*s3.PutObjectOutput, error) {
	put := func() (*s3.PutObjectOutput, error) {
		return s.client.PutObject(ctx, input, func(o *s3.Options) { o.RetryMaxAttempts = 1 })
	}
	out, err := put()
	if err == nil || input.IfNoneMatch == nil {
		return out, s.translateConditionalError(err)
	}
	retry, ok := ctx.Value(s3CreateRetryKey{}).(*s3CreateRetry)
	if !ok || input.Key == nil || retry.key != *input.Key {
		return out, s.translateConditionalError(err)
	}
	remaining := retry.budget
	for attempt := 2; attempt <= retry.maxAttempts && s3Throttled(err); attempt++ {
		delay := 100 * time.Millisecond << (attempt - 2)
		delay = max(delay+rand.N(delay), s3RetryAfter(err))
		if delay > remaining {
			break
		}
		remaining -= delay
		if err := waitForRetry(ctx, delay); err != nil {
			return nil, err
		}
		if err := retry.recheck(attempt, delay); err != nil {
			return nil, err
		}
		input.Body = bytes.NewReader(data)
		out, err = put()
	}
	return out, s.translateConditionalError(err)
}

// A throttled immutable page should not force a whole index rebuild.
// Only retry a creation protected by the original standalone writer fence.
// Bound the delay while holding a read view and an upload slot.
func (s *TenantStore) retryFencedCreate(ctx context.Context, tenantID, key string) context.Context {
	if s.ReadOnly || s.coordStore() != nil {
		return ctx
	}
	bound, ok := s.writerFenceFromContext(ctx, tenantID)
	if !ok {
		return ctx
	}
	budget := min(time.Second, s.writerLeaseTTL()/4)
	if origin := underlyingS3Store(s.Objects); origin != nil && origin.throttleRetryBudget > 0 {
		budget = origin.throttleRetryBudget
		if ttl := s.writerLeaseTTL(); ttl > 0 {
			budget = min(budget, ttl/2)
		}
	}
	return context.WithValue(ctx, s3CreateRetryKey{}, &s3CreateRetry{
		key: key, maxAttempts: 2, budget: budget,
		recheck: func(_ int, _ time.Duration) error {
			return s.writerFenceStillCurrent(ctx, tenantID, bound.fence)
		},
	})
}

func s3Throttled(err error) bool {
	if err == nil {
		return false
	}
	switch s3HTTPStatusCode(err) {
	case http.StatusTooManyRequests, http.StatusServiceUnavailable:
		return true
	case 0, http.StatusBadRequest:
		return isS3APIError(err, "SlowDown")
	}
	return false
}

func s3RetryAfter(err error) time.Duration {
	var response *awshttp.ResponseError
	if !errors.As(err, &response) || response.HTTPResponse() == nil {
		return 0
	}
	value := strings.TrimSpace(response.HTTPResponse().Header.Get("Retry-After"))
	if value == "" {
		return 0
	}
	if seconds, parseErr := strconv.ParseUint(value, 10, 32); parseErr == nil || errors.Is(parseErr, strconv.ErrRange) {
		return time.Duration(seconds) * time.Second
	}
	if when, parseErr := http.ParseTime(value); parseErr == nil {
		return max(0, time.Until(when))
	}
	return 0
}
