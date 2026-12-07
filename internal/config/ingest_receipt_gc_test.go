package config

import (
	"strings"
	"testing"
	"time"
)

func TestLoadGlobalIngestReceiptGC(t *testing.T) {
	setLocalConfigEnv(t)
	cfg, err := Load()
	if err != nil || !cfg.IngestReceiptGCEnabled || cfg.IngestReceiptMaxAge != 12*time.Hour {
		t.Fatalf("receipt GC defaults: enabled=%t age=%v %v", cfg.IngestReceiptGCEnabled, cfg.IngestReceiptMaxAge, err)
	}
	t.Setenv("GRAPHDB_INGEST_RECEIPT_GC_ENABLED", "false")
	t.Setenv("GRAPHDB_INGEST_RECEIPT_MAX_AGE", "72h")
	cfg, err = Load()
	if err != nil || cfg.IngestReceiptGCEnabled || cfg.IngestReceiptMaxAge != 72*time.Hour {
		t.Fatalf("receipt GC overrides: %+v %v", cfg, err)
	}
	for _, value := range []string{"0", "0s", "-1s", "500ms", "1.5s", "9223372037s", "invalid"} {
		t.Run(value, func(t *testing.T) {
			t.Setenv("GRAPHDB_INGEST_RECEIPT_MAX_AGE", value)
			if _, err := Load(); err == nil || !strings.Contains(err.Error(), "GRAPHDB_INGEST_RECEIPT_MAX_AGE") {
				t.Fatalf("invalid retention %s accepted: %v", value, err)
			}
		})
	}
	t.Setenv("GRAPHDB_INGEST_RECEIPT_GC_ENABLED", "invalid")
	if _, err := Load(); err == nil || !strings.Contains(err.Error(), "GRAPHDB_INGEST_RECEIPT_GC_ENABLED") {
		t.Fatalf("invalid switch accepted: %v", err)
	}
}
