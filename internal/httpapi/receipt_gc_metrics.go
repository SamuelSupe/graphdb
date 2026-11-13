package httpapi

import (
	"fmt"
	"io"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/storage"
)

func (s *Server) writeReceiptGCPolicyMetrics(w io.Writer) {
	enabled := 1
	if s.IngestReceiptGCEnabled != nil && !*s.IngestReceiptGCEnabled {
		enabled = 0
	}
	age := s.IngestReceiptMaxAge
	if age <= 0 {
		age = storage.DefaultIngestReceiptMaxAge
	}
	fmt.Fprintf(w, "# HELP graphdb_ingest_receipt_gc_enabled Global automatic successful-ingest-receipt cleanup switch; tenant opt-outs and GC scheduling still apply.\n# TYPE graphdb_ingest_receipt_gc_enabled gauge\ngraphdb_ingest_receipt_gc_enabled %d\n", enabled)
	fmt.Fprintf(w, "# HELP graphdb_ingest_receipt_gc_retention_seconds Global default successful receipt retention; explicit tenant overrides take precedence.\n# TYPE graphdb_ingest_receipt_gc_retention_seconds gauge\ngraphdb_ingest_receipt_gc_retention_seconds %d\n", int64(age/time.Second))
}
