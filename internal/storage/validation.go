package storage

import "gitlab.jiagouyun.com/guance/graphdb/internal/storage/ingest"

// ErrInvalidArgument distinguishes rejected client input from storage failures.
var ErrInvalidArgument = ingest.ErrInvalidArgument
