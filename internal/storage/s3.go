package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"path"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/storage/backend"
	"github.com/SamuelSupe/graphdb/v3/internal/storage/identity"
	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
)

const (
	defaultS3MaxConns              = 128
	defaultS3MaxAttempts           = 3
	defaultS3ResponseHeaderTimeout = 60 * time.Second
	defaultS3DeleteBatchLimit      = 1000
	defaultS3RangeBlockBytes       = 256 << 10 // 256 KiB tail/chunk prefetch
	defaultS3MaxInlineObjectBytes  = 512 << 10 // <= 512 KiB fetched in one GET
	maxS3PreallocReadBytes         = 256 << 20 // cap single-shot ContentLength preallocation
)

type S3Config struct {
	Bucket                      string
	Endpoint                    string
	Region                      string
	AccessKeyID                 string
	SecretAccessKey             string
	SessionToken                string
	PathStyle                   bool
	DisableConditionalWrites    bool
	DisableIngestOptimizations  bool
	DisableIndexOptimizations   bool
	DisableReceiptDirectory     bool
	DisableConditionalWritesSet bool
	DisableBatchDelete          bool
	DisableDelimiter            bool
	DisableConditionalGet       bool
	DisableBucketHead           bool
	MaxConns                    int
	MaxAttempts                 int
	ResponseHeaderTimeout       time.Duration
	DeleteBatchLimit            int
	RangeBlockBytes             int64
	MaxInlineObjectBytes        int64
	RangeReaderMaxCachedBlocks  int
	MaxPreallocReadBytes        int64
	ThrottleRetryBudget         time.Duration
	HTTPClient                  *http.Client
	BlockCache                  *ImmutableBlockCache
}

func (c S3Config) Validate() error {
	bucket := strings.TrimSpace(c.Bucket)
	if bucket == "" {
		return fmt.Errorf("S3 bucket is required")
	}
	if strings.Contains(bucket, "/") || strings.Contains(bucket, "\\") || strings.Contains(bucket, "..") {
		return fmt.Errorf("invalid S3 bucket %q", bucket)
	}
	if (c.AccessKeyID == "") != (c.SecretAccessKey == "") || (c.SessionToken != "" && c.AccessKeyID == "") {
		return fmt.Errorf("S3 static credentials require both access key ID and secret access key")
	}
	if c.MaxConns < 0 || c.MaxAttempts < 0 || c.ResponseHeaderTimeout < 0 || c.DeleteBatchLimit < 0 || c.RangeReaderMaxCachedBlocks < 0 || c.MaxPreallocReadBytes < 0 || c.ThrottleRetryBudget < 0 {
		return fmt.Errorf("S3 transport and capability limits must be non-negative")
	}
	if c.Endpoint != "" {
		u, err := url.Parse(strings.TrimRight(c.Endpoint, "/"))
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
			return fmt.Errorf("S3 endpoint must be an HTTP(S) origin")
		}
	}
	return nil
}

type s3ConditionalDeleteState = uint32

const (
	s3ConditionalDeleteUnknown s3ConditionalDeleteState = iota
	s3ConditionalDeleteAvailable
	s3ConditionalDeleteUnavailable
)

// S3Store implements ObjectStore, pagination, batch deletion, health probing,
// conditional CAS writes, and HTTP Range random-access Parquet reading over S3.
type S3Store struct {
	client                     *s3.Client
	bucket                     string
	endpoint                   string
	disableConditionalWrites   bool
	disableIngestOptimizations bool
	disableIndexOptimizations  bool
	disableReceiptDirectory    bool
	deleteBatchLimit           int
	rangeBlockBytes            int64
	maxInlineObjectBytes       int64
	rangeReaderMaxCachedBlocks int
	maxPreallocReadBytes       int64
	throttleRetryBudget        time.Duration
	blockCache                 *ImmutableBlockCache

	conditionalDeleteMu       sync.Mutex
	conditionalDeleteState    atomic.Uint32
	deleteBatchUnsupported    atomic.Bool
	delimiterUnsupported      atomic.Bool
	bucketHeadUnsupported     atomic.Bool
	conditionalGetUnsupported atomic.Bool
}

func NewS3Store(ctx context.Context, cfg S3Config) (*S3Store, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	maxConns := cfg.MaxConns
	if maxConns <= 0 {
		maxConns = defaultS3MaxConns
	}
	maxAttempts := cfg.MaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = defaultS3MaxAttempts
	}
	responseHeaderTimeout := cfg.ResponseHeaderTimeout
	if responseHeaderTimeout <= 0 {
		responseHeaderTimeout = defaultS3ResponseHeaderTimeout
	}
	httpClient := cfg.HTTPClient
	if httpClient == nil {
		transport := &http.Transport{
			Proxy: http.ProxyFromEnvironment,
			DialContext: (&net.Dialer{
				Timeout:   30 * time.Second,
				KeepAlive: 30 * time.Second,
			}).DialContext,
			ForceAttemptHTTP2:     true,
			MaxIdleConns:          maxConns * 2,
			MaxIdleConnsPerHost:   maxConns,
			MaxConnsPerHost:       maxConns,
			IdleConnTimeout:       90 * time.Second,
			TLSHandshakeTimeout:   15 * time.Second,
			ExpectContinueTimeout: time.Second,
			ResponseHeaderTimeout: responseHeaderTimeout,
		}
		httpClient = &http.Client{Transport: transport}
	}
	region := strings.TrimSpace(cfg.Region)
	if region == "" {
		region = "us-east-1"
	}
	loadOpts := []func(*awsconfig.LoadOptions) error{
		awsconfig.WithHTTPClient(httpClient),
		awsconfig.WithRegion(region),
		awsconfig.WithRetryMaxAttempts(maxAttempts),
	}
	if cfg.AccessKeyID != "" {
		loadOpts = append(loadOpts, awsconfig.WithCredentialsProvider(
			credentials.NewStaticCredentialsProvider(cfg.AccessKeyID, cfg.SecretAccessKey, cfg.SessionToken),
		))
	}
	awsCfg, err := awsconfig.LoadDefaultConfig(ctx, loadOpts...)
	if err != nil {
		return nil, fmt.Errorf("load S3 configuration: %w", err)
	}
	endpoint := strings.TrimRight(strings.TrimSpace(cfg.Endpoint), "/")
	client := s3.NewFromConfig(awsCfg, func(o *s3.Options) {
		o.UsePathStyle = cfg.PathStyle
		if endpoint != "" {
			o.BaseEndpoint = aws.String(endpoint)
		}
		o.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
		o.ResponseChecksumValidation = aws.ResponseChecksumValidationWhenRequired
	})
	deleteBatchLimit := cfg.DeleteBatchLimit
	if deleteBatchLimit <= 0 {
		deleteBatchLimit = defaultS3DeleteBatchLimit
	}
	rangeBlock := cfg.RangeBlockBytes
	if rangeBlock <= 0 {
		rangeBlock = defaultS3RangeBlockBytes
	}
	maxInline := cfg.MaxInlineObjectBytes
	if maxInline <= 0 {
		maxInline = defaultS3MaxInlineObjectBytes
	}
	maxCachedBlocks := cfg.RangeReaderMaxCachedBlocks
	if maxCachedBlocks <= 0 {
		maxCachedBlocks = s3RangeReaderMaxCachedBlocks
	}
	maxPrealloc := cfg.MaxPreallocReadBytes
	if maxPrealloc <= 0 {
		maxPrealloc = maxS3PreallocReadBytes
	}
	store := &S3Store{
		client:                     client,
		bucket:                     strings.TrimSpace(cfg.Bucket),
		endpoint:                   endpoint,
		disableConditionalWrites:   cfg.DisableConditionalWrites,
		disableIngestOptimizations: cfg.DisableIngestOptimizations,
		disableIndexOptimizations:  cfg.DisableIndexOptimizations,
		disableReceiptDirectory:    cfg.DisableReceiptDirectory,
		deleteBatchLimit:           deleteBatchLimit,
		rangeBlockBytes:            rangeBlock,
		maxInlineObjectBytes:       maxInline,
		rangeReaderMaxCachedBlocks: maxCachedBlocks,
		maxPreallocReadBytes:       maxPrealloc,
		throttleRetryBudget:        cfg.ThrottleRetryBudget,
		blockCache:                 cfg.BlockCache,
	}
	if cfg.DisableBatchDelete {
		store.deleteBatchUnsupported.Store(true)
	}
	if cfg.DisableDelimiter {
		store.delimiterUnsupported.Store(true)
	}
	if cfg.DisableConditionalGet {
		store.conditionalGetUnsupported.Store(true)
	}
	if cfg.DisableBucketHead {
		store.bucketHeadUnsupported.Store(true)
	}
	return store, nil
}

func (s *S3Store) Bucket() string                   { return s.bucket }
func (s *S3Store) Endpoint() string                 { return s.endpoint }
func (s *S3Store) BlockCache() *ImmutableBlockCache { return s.blockCache }

func (s *S3Store) StoreCapabilities() StoreCapabilities {
	if s == nil {
		return StoreCapabilities{}
	}
	condWrites := !s.disableConditionalWrites
	return StoreCapabilities{
		RemoteObjectStore:   true,
		ConditionalWrites:   condWrites,
		ConditionalGet:      !s.conditionalGetUnsupported.Load(),
		BatchDelete:         !s.deleteBatchUnsupported.Load(),
		DelimiterListing:    !s.delimiterUnsupported.Load(),
		RangeRead:           true,
		OptimizeIngest:      !s.disableIngestOptimizations,
		OptimizeIndex:       !s.disableIndexOptimizations,
		ReceiptDirectories:  !s.disableIngestOptimizations && condWrites && !s.disableReceiptDirectory,
		PipelinedIndexBuild: true,
	}
}

func (s *S3Store) effectiveDeleteBatchLimit() int {
	if s != nil && s.deleteBatchLimit > 0 {
		return s.deleteBatchLimit
	}
	return defaultS3DeleteBatchLimit
}

func (s *S3Store) effectiveMaxPreallocReadBytes() int64 {
	if s != nil && s.maxPreallocReadBytes > 0 {
		return s.maxPreallocReadBytes
	}
	return maxS3PreallocReadBytes
}

func (s *S3Store) effectiveRangeReaderMaxCachedBlocks() int {
	if s != nil && s.rangeReaderMaxCachedBlocks > 0 {
		return s.rangeReaderMaxCachedBlocks
	}
	return s3RangeReaderMaxCachedBlocks
}

func (s *S3Store) ListProofPage(ctx context.Context, prefix, after string, limit int) ([]ObjectInfo, string, error) {
	return s.listPage(ctx, prefix, after, limit, true)
}

func (s *S3Store) Probe(ctx context.Context) error {
	if err := objectContextErr(ctx); err != nil {
		return err
	}
	// Probe the bucket on every call, without enumerating its contents.
	// Remember only a capability mismatch confirmed by a successful LIST,
	// never a health result. Do not double traffic on overload or timeout.
	if !s.bucketHeadUnsupported.Load() {
		_, err := s.client.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: aws.String(s.bucket)})
		if err == nil {
			return nil
		}
		switch s3HTTPStatusCode(err) {
		case http.StatusBadRequest, http.StatusForbidden, http.StatusNotFound, http.StatusMethodNotAllowed, http.StatusNotImplemented:
		default:
			return s.translateError(err)
		}
	}
	_, err := s.client.ListObjectsV2(ctx, &s3.ListObjectsV2Input{
		Bucket:  aws.String(s.bucket),
		MaxKeys: aws.Int32(1),
	})
	if err == nil {
		s.bucketHeadUnsupported.Store(true)
	}
	return s.translateError(err)
}

func (s *S3Store) Get(ctx context.Context, key string) ([]byte, error) {
	if err := objectContextErr(ctx); err != nil {
		return nil, err
	}
	if err := validateObjectKey(key); err != nil {
		return nil, err
	}
	if s.blockCache != nil && isImmutableDataPlaneKey(key) {
		if cached, ok := s.blockCache.GetObject(key); ok {
			return cached, nil
		}
	}
	data, _, err := s.GetWithMeta(ctx, key)
	return data, err
}

func (s *S3Store) GetWithMeta(ctx context.Context, key string) ([]byte, ObjectMeta, error) {
	if err := objectContextErr(ctx); err != nil {
		return nil, ObjectMeta{Key: key}, err
	}
	if err := validateObjectKey(key); err != nil {
		return nil, ObjectMeta{Key: key}, err
	}
	if s.blockCache != nil && isImmutableDataPlaneKey(key) {
		if cached, etag, ok := s.blockCache.GetObjectWithETag(key); ok && etag != "" {
			return cached, ObjectMeta{Key: key, ETag: etag, Exists: true}, nil
		}
	}
	fill := s.blockCache.beginFill(key)
	data, meta, err := s.getFromOriginWithCondition(ctx, key, manifestCondition(ctx, key))
	if err == nil {
		fill.object(data, meta.ETag)
	}
	return data, meta, err
}

func (s *S3Store) getFromOrigin(ctx context.Context, key string) ([]byte, ObjectMeta, error) {
	return s.getFromOriginWithCondition(ctx, key, "")
}

func (s *S3Store) getFromOriginWithCondition(ctx context.Context, key, etag string) ([]byte, ObjectMeta, error) {
	input := &s3.GetObjectInput{Bucket: aws.String(s.bucket), Key: aws.String(key)}
	if etag != "" && !s.conditionalGetUnsupported.Load() {
		input.IfNoneMatch = aws.String(quoteS3ETag(etag))
	}
	out, err := s.client.GetObject(ctx, input)
	if err != nil && input.IfNoneMatch != nil {
		switch s3HTTPStatusCode(err) {
		case http.StatusNotModified:
			var response *awshttp.ResponseError
			if errors.As(err, &response) && response.HTTPResponse() != nil {
				if tag := cleanS3ETag(response.HTTPResponse().Header.Get("ETag")); tag != "" && tag != etag {
					return s.getFromOrigin(ctx, key)
				}
			}
			return nil, ObjectMeta{Key: key, ETag: etag, Exists: true}, errManifestNotModified
		case http.StatusBadRequest, http.StatusNotImplemented, http.StatusPreconditionFailed:
			// Disable the capability only if a full GET succeeds.
			data, meta, fallbackErr := s.getFromOrigin(ctx, key)
			if fallbackErr == nil {
				s.conditionalGetUnsupported.Store(true)
			}
			return data, meta, fallbackErr
		}
	}
	if err != nil {
		return nil, ObjectMeta{Key: key}, s.translateError(err)
	}
	defer out.Body.Close()
	data, readErr := readS3BodyWithLimit(ctx, out.Body, aws.ToInt64(out.ContentLength), key, s.effectiveMaxPreallocReadBytes())
	if readErr != nil {
		return nil, ObjectMeta{Key: key}, readErr
	}
	meta := ObjectMeta{
		Key:    key,
		ETag:   cleanS3ETag(aws.ToString(out.ETag)),
		Exists: true,
	}
	if out.LastModified != nil {
		meta.LastModified = out.LastModified.UTC()
	}
	return data, meta, nil
}

func (s *S3Store) Head(ctx context.Context, key string) (ObjectMeta, error) {
	meta, _, err := s.headWithSize(ctx, key)
	return meta, err
}

func (s *S3Store) headWithSize(ctx context.Context, key string) (ObjectMeta, int64, error) {
	if err := objectContextErr(ctx); err != nil {
		return ObjectMeta{Key: key}, 0, err
	}
	if err := validateObjectKey(key); err != nil {
		return ObjectMeta{Key: key}, 0, err
	}
	out, err := s.client.HeadObject(ctx, &s3.HeadObjectInput{
		Bucket: aws.String(s.bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		return ObjectMeta{Key: key}, 0, s.translateError(err)
	}
	meta := ObjectMeta{
		Key:    key,
		ETag:   cleanS3ETag(aws.ToString(out.ETag)),
		Exists: true,
	}
	if out.LastModified != nil {
		meta.LastModified = out.LastModified.UTC()
	}
	return meta, aws.ToInt64(out.ContentLength), nil
}

func (s *S3Store) Exists(ctx context.Context, key string) (bool, error) {
	meta, err := s.Head(ctx, key)
	if errors.Is(err, ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return meta.Exists, nil
}

func (s *S3Store) Put(ctx context.Context, key string, data []byte) error {
	if err := objectContextErr(ctx); err != nil {
		return err
	}
	if err := validateObjectKey(key); err != nil {
		return err
	}
	fill := s.blockCache.beginFill(key)
	out, err := s.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket:        aws.String(s.bucket),
		Key:           aws.String(key),
		Body:          bytes.NewReader(data),
		ContentLength: aws.Int64(int64(len(data))),
	})
	if err != nil {
		s.blockCache.InvalidateKey(key)
		return s.translateError(err)
	}
	fill.replace(data, aws.ToString(out.ETag), true)
	return nil
}

func (s *S3Store) PutConditional(ctx context.Context, key string, data []byte, condition PutCondition) (ObjectMeta, error) {
	if err := objectContextErr(ctx); err != nil {
		return ObjectMeta{Key: key}, err
	}
	if err := validateObjectKey(key); err != nil {
		return ObjectMeta{Key: key}, err
	}
	fill := s.blockCache.beginFill(key)
	if s.disableConditionalWrites {
		out, err := s.client.PutObject(ctx, &s3.PutObjectInput{
			Bucket:        aws.String(s.bucket),
			Key:           aws.String(key),
			Body:          bytes.NewReader(data),
			ContentLength: aws.Int64(int64(len(data))),
		})
		if err != nil {
			s.blockCache.InvalidateKey(key)
			return ObjectMeta{Key: key}, s.translateError(err)
		}
		meta := ObjectMeta{
			Key:          key,
			ETag:         cleanS3ETag(aws.ToString(out.ETag)),
			LastModified: time.Now().UTC(),
			Exists:       true,
		}
		if meta.ETag == "" {
			headMeta, headErr := s.Head(ctx, key)
			if headErr != nil {
				s.blockCache.InvalidateKey(key)
				return ObjectMeta{Key: key}, headErr
			}
			meta = headMeta
		}
		fill.afterConditionalPut(ctx, data, meta.ETag)
		return meta, nil
	}
	if condition.IfNoneMatch && condition.IfMatch != "" {
		return ObjectMeta{Key: key}, ErrConflict
	}
	input := &s3.PutObjectInput{
		Bucket:        aws.String(s.bucket),
		Key:           aws.String(key),
		Body:          bytes.NewReader(data),
		ContentLength: aws.Int64(int64(len(data))),
	}
	if condition.IfNoneMatch {
		input.IfNoneMatch = aws.String("*")
	}
	if condition.IfMatch != "" {
		input.IfMatch = aws.String(quoteS3ETag(condition.IfMatch))
	}
	// Disable AWS SDK v2 automatic retries on conditional PutObject: if Attempt 1
	// lands on S3 and the HTTP response is lost, an SDK auto-retry with the same
	// If-Match / If-None-Match receives a self-inflicted 412 PreconditionFailed,
	// bypassing resolveAmbiguousConditionalPut and turning a committed write into
	// a spurious ErrConflict.
	out, err := s.putConditionalObject(ctx, input, data)
	if err != nil {
		// A conflict or a lost reply can leave the previous object stale.
		// Evict ranges as well, including earlier GETs still in flight.
		s.blockCache.InvalidateKey(key)
		if errors.Is(err, ErrConflict) || (condition.IfMatch != "" && errors.Is(err, ErrNotFound)) {
			return ObjectMeta{Key: key}, ErrConflict
		}
		if errors.Is(err, ErrConditionalWriteUnsupported) {
			return ObjectMeta{Key: key}, ErrConditionalWriteUnsupported
		}
		// On ambiguous transport/5xx errors for If-Match updates where our conditional PUT
		// may have landed before the response was lost, verify the ETag actually advanced
		// and stored the exact payload. Never resolve IfNoneMatch blindly by byte equality,
		// as another writer creating identical bytes would violate mutual exclusion.
		if condition.IfMatch != "" {
			if resolved, ok := s.resolveAmbiguousConditionalPut(ctx, key, condition.IfMatch, data); ok {
				return resolved, nil
			}
		}
		return ObjectMeta{Key: key}, err
	}
	meta := ObjectMeta{
		Key:          key,
		ETag:         cleanS3ETag(aws.ToString(out.ETag)),
		LastModified: time.Now().UTC(),
		Exists:       true,
	}
	if meta.ETag == "" {
		headMeta, headErr := s.Head(ctx, key)
		if headErr != nil {
			s.blockCache.InvalidateKey(key)
			return ObjectMeta{Key: key}, headErr
		}
		meta = headMeta
	}
	fill.afterConditionalPut(ctx, data, meta.ETag)
	return meta, nil
}

func (s *S3Store) resolveAmbiguousConditionalPut(ctx context.Context, key, prevETag string, expected []byte) (ObjectMeta, bool) {
	if ctx.Err() != nil {
		return ObjectMeta{}, false
	}
	// A cached copy cannot establish whether a conditional PUT took effect.
	current, meta, err := s.getFromOrigin(ctx, key)
	if err != nil || meta.ETag == "" || cleanS3ETag(meta.ETag) == cleanS3ETag(prevETag) || !bytes.Equal(current, expected) {
		return ObjectMeta{}, false
	}
	return meta, true
}

func (s *S3Store) Delete(ctx context.Context, key string) error {
	if err := objectContextErr(ctx); err != nil {
		return err
	}
	if err := validateObjectKey(key); err != nil {
		return err
	}
	if err := backend.CheckDeleteGuard(ctx, key); err != nil {
		return err
	}
	_, err := s.client.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket: aws.String(s.bucket),
		Key:    aws.String(key),
	})
	s.blockCache.InvalidateKey(key)
	translated := s.translateError(err)
	if translated == nil || errors.Is(translated, ErrNotFound) {
		return nil
	}
	return translated
}

func (s *S3Store) DeleteConditional(ctx context.Context, key string, condition PutCondition) error {
	if err := objectContextErr(ctx); err != nil {
		return err
	}
	if err := validateObjectKey(key); err != nil {
		return err
	}
	if !condition.IfNoneMatch && condition.IfMatch == "" {
		return s.Delete(ctx, key)
	}
	if s.disableConditionalWrites {
		return ErrConditionalDeleteUnsupported
	}
	if condition.IfNoneMatch {
		exists, err := s.Exists(ctx, key)
		if err != nil {
			return err
		}
		if exists {
			return ErrConflict
		}
		return nil
	}
	supported, err := s.supportsConditionalDelete(ctx, key)
	if err != nil {
		return err
	}
	if !supported {
		return ErrConditionalDeleteUnsupported
	}
	if err := backend.CheckDeleteGuard(ctx, key); err != nil {
		return err
	}
	_, err = s.client.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket:  aws.String(s.bucket),
		Key:     aws.String(key),
		IfMatch: aws.String(quoteS3ETag(condition.IfMatch)),
	}, func(o *s3.Options) {
		o.RetryMaxAttempts = 1
	})
	s.blockCache.InvalidateKey(key)
	if err == nil {
		return nil
	}
	translated := s.translateConditionalError(err)
	if errors.Is(translated, ErrNotFound) {
		return ErrConflict
	}
	return translated
}

func (s *S3Store) supportsConditionalDelete(ctx context.Context, targetKey string) (bool, error) {
	switch s.conditionalDeleteState.Load() {
	case s3ConditionalDeleteAvailable:
		return true, nil
	case s3ConditionalDeleteUnavailable:
		return false, nil
	}
	s.conditionalDeleteMu.Lock()
	defer s.conditionalDeleteMu.Unlock()
	switch s.conditionalDeleteState.Load() {
	case s3ConditionalDeleteAvailable:
		return true, nil
	case s3ConditionalDeleteUnavailable:
		return false, nil
	}
	supported, err := s.probeConditionalDelete(ctx, targetKey)
	if err != nil {
		return false, err
	}
	if supported {
		s.conditionalDeleteState.Store(s3ConditionalDeleteAvailable)
	} else {
		s.conditionalDeleteState.Store(s3ConditionalDeleteUnavailable)
	}
	return supported, nil
}

// probeConditionalDelete verifies that the S3 endpoint actively enforces If-Match
// on DeleteObject rather than silently ignoring the header and deleting mismatched objects.
func (s *S3Store) probeConditionalDelete(ctx context.Context, targetKey string) (bool, error) {
	probeID, err := identity.NewCommitID()
	if err != nil {
		return false, err
	}
	dir := path.Dir(targetKey)
	if dir == "." {
		dir = ""
	}
	probeKey := path.Join(dir, ".graphdb-cond-del-probe-"+probeID)
	first, err := s.PutConditional(ctx, probeKey, []byte("v1"), PutCondition{IfNoneMatch: true})
	if err != nil {
		return false, err
	}
	defer func() {
		// Use a clean background context so caller DeleteGuards or cancellation cannot leak probe objects.
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = s.Delete(cleanupCtx, probeKey)
	}()
	second, err := s.PutConditional(ctx, probeKey, []byte("v2"), PutCondition{IfMatch: first.ETag})
	if err != nil {
		return false, err
	}
	_, delErr := s.client.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket:  aws.String(s.bucket),
		Key:     aws.String(probeKey),
		IfMatch: aws.String(quoteS3ETag(first.ETag)),
	})
	if delErr != nil {
		translated := s.translateConditionalError(delErr)
		if errors.Is(translated, ErrConditionalDeleteUnsupported) || errors.Is(translated, ErrConditionalWriteUnsupported) {
			return false, nil
		}
		if !errors.Is(translated, ErrConflict) {
			// 400 InvalidArgument on If-Match header means conditional delete is unsupported.
			if statusCode := s3HTTPStatusCode(delErr); statusCode == http.StatusBadRequest || statusCode == http.StatusNotImplemented {
				return false, nil
			}
			return false, translated
		}
	}
	current, headErr := s.Head(ctx, probeKey)
	if errors.Is(headErr, ErrNotFound) {
		// Server silently ignored If-Match and deleted v2!
		return false, nil
	}
	if headErr != nil {
		return false, headErr
	}
	if cleanS3ETag(current.ETag) != cleanS3ETag(second.ETag) {
		return false, nil
	}
	_, matchDelErr := s.client.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket:  aws.String(s.bucket),
		Key:     aws.String(probeKey),
		IfMatch: aws.String(quoteS3ETag(second.ETag)),
	})
	if matchDelErr != nil {
		translated := s.translateConditionalError(matchDelErr)
		if errors.Is(translated, ErrConditionalDeleteUnsupported) || errors.Is(translated, ErrConditionalWriteUnsupported) {
			return false, nil
		}
		if statusCode := s3HTTPStatusCode(matchDelErr); statusCode == http.StatusBadRequest || statusCode == http.StatusNotImplemented {
			return false, nil
		}
		return false, translated
	}
	_, verifyErr := s.Head(ctx, probeKey)
	if errors.Is(verifyErr, ErrNotFound) {
		return true, nil
	}
	return false, verifyErr
}

func (s *S3Store) DeleteBatch(ctx context.Context, keys []string) error {
	if err := objectContextErr(ctx); err != nil {
		return err
	}
	if len(keys) == 0 {
		return nil
	}
	for _, key := range keys {
		if err := validateObjectKey(key); err != nil {
			return err
		}
		if err := backend.CheckDeleteGuard(ctx, key); err != nil {
			return err
		}
	}
	if s.deleteBatchUnsupported.Load() {
		for _, key := range keys {
			if delErr := s.Delete(ctx, key); delErr != nil {
				return delErr
			}
		}
		return nil
	}
	batchLimit := s.effectiveDeleteBatchLimit()
	for start := 0; start < len(keys); start += batchLimit {
		if err := objectContextErr(ctx); err != nil {
			return err
		}
		end := min(len(keys), start+batchLimit)
		identifiers := make([]types.ObjectIdentifier, 0, end-start)
		for _, key := range keys[start:end] {
			identifiers = append(identifiers, types.ObjectIdentifier{Key: aws.String(key)})
		}
		out, err := s.client.DeleteObjects(ctx, &s3.DeleteObjectsInput{
			Bucket: aws.String(s.bucket),
			Delete: &types.Delete{
				Objects: identifiers,
				Quiet:   aws.Bool(true),
			},
		})
		if s.blockCache != nil {
			for _, key := range keys[start:end] {
				s.blockCache.InvalidateKey(key)
			}
		}
		if err != nil {
			// Fallback to individual deletes if the S3 provider lacks multi-delete XML POST
			// or rejects aws-sdk-go-v2's CRC32 checksum in favor of legacy Content-MD5
			// (e.g. GCS XML interop, Ceph RGW, older MinIO).
			if s3DeleteBatchUnsupportedError(err) {
				s.deleteBatchUnsupported.Store(true)
				for _, key := range keys[start:] {
					if delErr := s.Delete(ctx, key); delErr != nil {
						return delErr
					}
				}
				return nil
			}
			return s.translateError(err)
		}
		for _, itemErr := range out.Errors {
			code := aws.ToString(itemErr.Code)
			if code == "NoSuchKey" || code == "NotFound" {
				continue
			}
			return fmt.Errorf("%w: batch delete %q failed (%s): %s", ErrObjectStoreUnavailable, aws.ToString(itemErr.Key), code, aws.ToString(itemErr.Message))
		}
	}
	return nil
}

func (s *S3Store) List(ctx context.Context, prefix string) ([]ObjectInfo, error) {
	if err := objectContextErr(ctx); err != nil {
		return nil, err
	}
	var items []ObjectInfo
	var continuationToken *string
	for {
		if err := objectContextErr(ctx); err != nil {
			return nil, err
		}
		out, err := s.client.ListObjectsV2(ctx, &s3.ListObjectsV2Input{
			Bucket:            aws.String(s.bucket),
			Prefix:            aws.String(prefix),
			ContinuationToken: continuationToken,
		})
		if err != nil {
			return nil, s.translateError(err)
		}
		if items == nil && len(out.Contents) > 0 {
			items = make([]ObjectInfo, 0, len(out.Contents))
		}
		for _, obj := range out.Contents {
			key := aws.ToString(obj.Key)
			if !strings.HasPrefix(key, prefix) {
				continue
			}
			info := ObjectInfo{
				Key:  key,
				Size: aws.ToInt64(obj.Size),
				ETag: cleanS3ETag(aws.ToString(obj.ETag)),
			}
			if obj.LastModified != nil {
				info.LastModified = obj.LastModified.UTC()
			}
			items = append(items, info)
		}
		if !aws.ToBool(out.IsTruncated) {
			break
		}
		nextTok := aws.ToString(out.NextContinuationToken)
		if nextTok == "" || (continuationToken != nil && nextTok == *continuationToken) {
			return nil, fmt.Errorf("%w: S3 ListObjectsV2 truncated without a valid next continuation token", ErrObjectStoreUnavailable)
		}
		continuationToken = aws.String(nextTok)
	}
	if !slices.IsSortedFunc(items, func(a, b ObjectInfo) int { return strings.Compare(a.Key, b.Key) }) {
		sort.Slice(items, func(i, j int) bool {
			return items[i].Key < items[j].Key
		})
	}
	return items, nil
}

func readS3Body(ctx context.Context, body io.Reader, contentLength int64, key string) ([]byte, error) {
	return readS3BodyWithLimit(ctx, body, contentLength, key, maxS3PreallocReadBytes)
}

func readS3BodyWithLimit(ctx context.Context, body io.Reader, contentLength int64, key string, maxPrealloc int64) ([]byte, error) {
	if maxPrealloc <= 0 {
		maxPrealloc = maxS3PreallocReadBytes
	}
	if contentLength > 0 && contentLength <= maxPrealloc {
		buf := make([]byte, contentLength)
		n, err := io.ReadFull(body, buf)
		if err == nil {
			// Drain EOF so HTTP/1.1 keep-alive connections return cleanly to the pool.
			var extra [1]byte
			en, extraErr := body.Read(extra[:])
			if en == 0 && (extraErr == nil || errors.Is(extraErr, io.EOF)) {
				return buf, nil
			}
			if en > 0 {
				rest, restErr := io.ReadAll(body)
				if restErr != nil {
					if ctxErr := objectContextErr(ctx); ctxErr != nil {
						return nil, ctxErr
					}
					return nil, fmt.Errorf("%w: read S3 object %q: %v", ErrObjectStoreUnavailable, key, restErr)
				}
				out := make([]byte, 0, len(buf)+1+len(rest))
				out = append(out, buf...)
				out = append(out, extra[0])
				out = append(out, rest...)
				return out, nil
			}
			if ctxErr := objectContextErr(ctx); ctxErr != nil {
				return nil, ctxErr
			}
			return nil, fmt.Errorf("%w: read S3 object %q: %v", ErrObjectStoreUnavailable, key, extraErr)
		}
		if ctxErr := objectContextErr(ctx); ctxErr != nil {
			return nil, ctxErr
		}
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return nil, fmt.Errorf("%w: truncated S3 object %q: read %d of %d bytes: %v", ErrObjectStoreUnavailable, key, n, contentLength, err)
		}
		return nil, fmt.Errorf("%w: read S3 object %q: %v", ErrObjectStoreUnavailable, key, err)
	}
	data, err := io.ReadAll(body)
	if err != nil {
		if ctxErr := objectContextErr(ctx); ctxErr != nil {
			return nil, ctxErr
		}
		return nil, fmt.Errorf("%w: read S3 object %q: %v", ErrObjectStoreUnavailable, key, err)
	}
	return data, nil
}

func (s *S3Store) ListPage(ctx context.Context, prefix string, after string, limit int) ([]ObjectInfo, string, error) {
	return s.listPage(ctx, prefix, after, limit, false)
}

func (s *S3Store) listPage(ctx context.Context, prefix string, after string, limit int, strict bool) ([]ObjectInfo, string, error) {
	if err := objectContextErr(ctx); err != nil {
		return nil, "", err
	}
	if limit <= 0 {
		items, err := s.List(ctx, prefix)
		if err != nil {
			return nil, "", err
		}
		if after != "" {
			idx := sort.Search(len(items), func(i int) bool { return items[i].Key > after })
			items = items[idx:]
		}
		return items, "", nil
	}
	items := make([]ObjectInfo, 0, min(limit, 1000))
	startAfter := after
	var continuationToken *string
	for len(items) < limit {
		if err := objectContextErr(ctx); err != nil {
			return nil, "", err
		}
		remaining := limit - len(items)
		maxKeys := int32(min(remaining, 1000))
		input := &s3.ListObjectsV2Input{
			Bucket:  aws.String(s.bucket),
			Prefix:  aws.String(prefix),
			MaxKeys: aws.Int32(maxKeys),
		}
		if continuationToken != nil {
			input.ContinuationToken = continuationToken
		} else if startAfter != "" {
			input.StartAfter = aws.String(startAfter)
		}
		out, err := s.client.ListObjectsV2(ctx, input)
		if err != nil {
			return nil, "", s.translateError(err)
		}
		// A filtered or incomplete response is not proof of absence. Some
		// compatible endpoints ignore StartAfter or omit pagination fields.
		if strict && (out.IsTruncated == nil || len(out.CommonPrefixes) > 0 || len(out.Contents) > remaining ||
			(out.KeyCount != nil && int(*out.KeyCount) != len(out.Contents))) {
			return nil, "", fmt.Errorf("%w: incomplete S3 listing", ErrObjectStoreUnavailable)
		}
		hasMoreInPage := false
		for _, obj := range out.Contents {
			key := aws.ToString(obj.Key)
			if strict && (!strings.HasPrefix(key, prefix) || key <= after || len(items) > 0 && key <= items[len(items)-1].Key) {
				return nil, "", fmt.Errorf("%w: S3 listing outside requested range", ErrObjectStoreUnavailable)
			}
			if !strings.HasPrefix(key, prefix) || (after != "" && key <= after) {
				continue
			}
			if len(items) == limit {
				hasMoreInPage = true
				break
			}
			info := ObjectInfo{
				Key:  key,
				Size: aws.ToInt64(obj.Size),
				ETag: cleanS3ETag(aws.ToString(obj.ETag)),
			}
			if obj.LastModified != nil {
				info.LastModified = obj.LastModified.UTC()
			}
			items = append(items, info)
		}
		if hasMoreInPage {
			return items, items[len(items)-1].Key, nil
		}
		if !aws.ToBool(out.IsTruncated) {
			return items, "", nil
		}
		if strict && len(items) == 0 {
			return nil, "", fmt.Errorf("%w: truncated empty S3 listing", ErrObjectStoreUnavailable)
		}
		if strict || len(items) == limit {
			return items, items[len(items)-1].Key, nil
		}
		nextTok := aws.ToString(out.NextContinuationToken)
		if nextTok == "" || (continuationToken != nil && nextTok == *continuationToken) {
			return nil, "", fmt.Errorf("%w: S3 ListObjectsV2 truncated without a valid next continuation token", ErrObjectStoreUnavailable)
		}
		continuationToken = aws.String(nextTok)
	}
	if len(items) == 0 {
		return items, "", nil
	}
	return items, items[len(items)-1].Key, nil
}

func (s *S3Store) translateConditionalError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	status := s3HTTPStatusCode(err)
	switch status {
	case http.StatusPreconditionFailed, http.StatusConflict:
		return ErrConflict
	case http.StatusNotImplemented:
		return ErrConditionalWriteUnsupported
	}
	if isS3APIError(err, "PreconditionFailed", "ConditionalRequestConflict") {
		return ErrConflict
	}
	if isS3APIError(err, "NotImplemented") {
		return ErrConditionalWriteUnsupported
	}
	return s.translateError(err)
}

func (s *S3Store) translateError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	if isS3APIError(err, "NoSuchBucket") {
		return fmt.Errorf("%w: S3 bucket %q does not exist: %v", ErrObjectStoreUnavailable, s.bucket, err)
	}
	status := s3HTTPStatusCode(err)
	if status == http.StatusNotFound || isS3APIError(err, "NoSuchKey", "NotFound", "404") {
		return ErrNotFound
	}
	return fmt.Errorf("%w: %v", ErrObjectStoreUnavailable, err)
}

func s3DeleteBatchUnsupportedError(err error) bool {
	code := s3HTTPStatusCode(err)
	if code == http.StatusNotImplemented || code == http.StatusMethodNotAllowed {
		return true
	}
	if code == http.StatusBadRequest && isS3APIError(err, "MissingContentMD5", "InvalidRequest", "InvalidArgument", "NotImplemented") {
		return true
	}
	return isS3APIError(err, "MissingContentMD5", "NotImplemented")
}

func isS3APIError(err error, codes ...string) bool {
	var apiErr smithy.APIError
	if !errors.As(err, &apiErr) {
		return false
	}
	for _, code := range codes {
		if strings.EqualFold(apiErr.ErrorCode(), code) {
			return true
		}
	}
	return false
}

func s3HTTPStatusCode(err error) int {
	var respErr *awshttp.ResponseError
	if errors.As(err, &respErr) {
		return respErr.HTTPStatusCode()
	}
	return 0
}

func cleanS3ETag(raw string) string {
	trimmed := strings.TrimSpace(raw)
	trimmed = strings.TrimPrefix(trimmed, "W/")
	trimmed = strings.Trim(trimmed, `"`)
	return trimmed
}

func quoteS3ETag(etag string) string {
	cleaned := cleanS3ETag(etag)
	if cleaned == "*" {
		return "*"
	}
	return `"` + cleaned + `"`
}
