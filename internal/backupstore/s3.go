package backupstore

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
)

var ErrNotFound = errors.New("object backup not found")

var bucketNamePattern = regexp.MustCompile(`^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$`)

type Config struct {
	Bucket, Prefix, Endpoint, Region           string
	AccessKeyID, SecretAccessKey, SessionToken string
	PathStyle                                  bool
	PartSize                                   int64
	Concurrency                                int
	CleanupTimeout                             time.Duration
	HTTPTimeout                                time.Duration
}

func (c Config) Validate() error {
	if c.Bucket == "" {
		if c.Prefix != "" || c.Endpoint != "" || c.Region != "" || c.AccessKeyID != "" || c.SecretAccessKey != "" || c.SessionToken != "" || c.PathStyle {
			return fmt.Errorf("GRAPHDB_BACKUP_S3_BUCKET is required when configuring object backups")
		}
		return nil
	}
	if !bucketNamePattern.MatchString(c.Bucket) || strings.Contains(c.Bucket, "..") {
		return fmt.Errorf("invalid GRAPHDB_BACKUP_S3_BUCKET")
	}
	if c.Prefix != strings.Trim(c.Prefix, "/") || strings.ContainsAny(c.Prefix, "\\\x00\r\n") {
		return fmt.Errorf("invalid GRAPHDB_BACKUP_S3_PREFIX")
	}
	if c.Prefix != "" {
		for _, part := range strings.Split(c.Prefix, "/") {
			if part == "" || part == "." || part == ".." {
				return fmt.Errorf("invalid GRAPHDB_BACKUP_S3_PREFIX")
			}
		}
	}
	if (c.AccessKeyID == "") != (c.SecretAccessKey == "") || (c.SessionToken != "" && c.AccessKeyID == "") {
		return fmt.Errorf("object backup static credentials require both access key ID and secret access key")
	}
	if c.Endpoint != "" {
		u, err := url.Parse(c.Endpoint)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Path != "" && u.Path != "/") {
			return fmt.Errorf("GRAPHDB_BACKUP_S3_ENDPOINT must be an HTTP(S) origin")
		}
	}
	return nil
}

// Repository only transfers immutable backups; it is not an online graph store.
type Repository struct {
	client         *s3.Client
	bucket, prefix string
	partSize       int64
	concurrency    int
	cleanupTimeout time.Duration
	mu             sync.Mutex
	readers        map[string]int
}

// Namespace identifies the permitted backup location without endpoint or credentials.
type Namespace struct {
	Bucket string `json:"bucket"`
	Prefix string `json:"prefix,omitempty"`
}

func (r *Repository) Namespace() Namespace {
	if r == nil {
		return Namespace{}
	}
	return Namespace{Bucket: r.bucket, Prefix: r.prefix}
}

func New(ctx context.Context, c Config) (*Repository, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	if c.Bucket == "" {
		return nil, nil
	}
	httpTimeout := c.HTTPTimeout
	if httpTimeout <= 0 {
		httpTimeout = 60 * time.Second
	}
	transport := &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   30 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          64,
		MaxIdleConnsPerHost:   32,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   15 * time.Second,
		ExpectContinueTimeout: 2 * time.Second,
		ResponseHeaderTimeout: httpTimeout,
	}
	opts := []func(*awsconfig.LoadOptions) error{
		awsconfig.WithHTTPClient(&http.Client{Transport: transport}),
	}
	if c.Region != "" {
		opts = append(opts, awsconfig.WithRegion(c.Region))
	}
	if c.AccessKeyID != "" {
		opts = append(opts, awsconfig.WithCredentialsProvider(credentials.NewStaticCredentialsProvider(c.AccessKeyID, c.SecretAccessKey, c.SessionToken)))
	}
	config, err := awsconfig.LoadDefaultConfig(ctx, opts...)
	if err != nil {
		return nil, err
	}
	if config.Region == "" {
		config.Region = "us-east-1"
	}
	client := s3.NewFromConfig(config, func(o *s3.Options) {
		o.UsePathStyle = c.PathStyle
		if c.Endpoint != "" {
			o.BaseEndpoint = aws.String(c.Endpoint)
		}
		// The manifest supplies an end-to-end SHA-256, including on S3-compatible
		// services that do not implement the SDK's optional checksum extensions.
		o.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
		o.ResponseChecksumValidation = aws.ResponseChecksumValidationWhenRequired
	})
	partSize := c.PartSize
	if partSize <= 0 {
		partSize = 16 << 20
	}
	concurrency := c.Concurrency
	if concurrency <= 0 {
		concurrency = 2
	}
	cleanupTimeout := c.CleanupTimeout
	if cleanupTimeout <= 0 {
		cleanupTimeout = 10 * time.Second
	}
	return &Repository{
		client:         client,
		bucket:         c.Bucket,
		prefix:         c.Prefix,
		partSize:       partSize,
		concurrency:    concurrency,
		cleanupTimeout: cleanupTimeout,
	}, nil
}

func isAPIError(err error, codes ...string) bool {
	var api smithy.APIError
	if !errors.As(err, &api) {
		return false
	}
	for _, code := range codes {
		if api.ErrorCode() == code {
			return true
		}
	}
	return false
}
