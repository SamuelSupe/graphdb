package config

import (
	"strings"
	"testing"
	"time"
)

func TestLoadCoordinatorModesAndAutoDisableS3CAS(t *testing.T) {
	// Default mode is s3cas with DisableConditionalWrites = false.
	setMemoryConfigEnv(t)
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load default: %v", err)
	}
	if cfg.CoordMode != "s3cas" || cfg.S3.DisableConditionalWrites {
		t.Fatalf("default CoordMode=%q DisableCAS=%v, want s3cas/false", cfg.CoordMode, cfg.S3.DisableConditionalWrites)
	}

	// Embedded mode automatically sets S3.DisableConditionalWrites = true.
	setMemoryConfigEnv(t)
	t.Setenv("GRAPHDB_COORD_MODE", "embedded")
	t.Setenv("GRAPHDB_COORD_STORAGE", "local")
	t.Setenv("GRAPHDB_COORD_DATA_DIR", "/tmp/test-coord")
	t.Setenv("GRAPHDB_COORD_FSYNC_INTERVAL", "0s")
	t.Setenv("GRAPHDB_COORD_SNAPSHOT_INTERVAL", "15s")
	cfg, err = Load()
	if err != nil {
		t.Fatalf("Load embedded: %v", err)
	}
	if cfg.CoordMode != "embedded" || cfg.CoordStorage != "local" || cfg.CoordDataDir != "/tmp/test-coord" {
		t.Fatalf("unexpected embedded config: %+v", cfg)
	}
	if !cfg.S3.DisableConditionalWrites || !cfg.CoordFsyncIntervalSet || cfg.CoordFsyncInterval != 0 || cfg.CoordSnapshotInterval != 15*time.Second {
		t.Fatalf("unexpected embedded flags: disableCAS=%v fsyncSet=%v fsync=%s snap=%s",
			cfg.S3.DisableConditionalWrites, cfg.CoordFsyncIntervalSet, cfg.CoordFsyncInterval, cfg.CoordSnapshotInterval)
	}

	// Remote mode requires GRAPHDB_COORD_ENDPOINTS.
	setMemoryConfigEnv(t)
	t.Setenv("GRAPHDB_COORD_MODE", "remote")
	if _, err := Load(); err == nil || !strings.Contains(err.Error(), "GRAPHDB_COORD_ENDPOINTS") {
		t.Fatalf("remote without endpoints err = %v, want missing endpoints error", err)
	}

	t.Setenv("GRAPHDB_COORD_ENDPOINTS", "http://coord-1:9090, http://coord-2:9090")
	t.Setenv("GRAPHDB_COORD_AUTH_TOKEN", "tok-123")
	cfg, err = Load()
	if err != nil {
		t.Fatalf("Load remote: %v", err)
	}
	if cfg.CoordMode != "remote" || len(cfg.CoordEndpoints) != 2 || cfg.CoordAuthToken != "tok-123" || !cfg.S3.DisableConditionalWrites {
		t.Fatalf("unexpected remote config: mode=%q endpoints=%v token=%q disableCAS=%v",
			cfg.CoordMode, cfg.CoordEndpoints, cfg.CoordAuthToken, cfg.S3.DisableConditionalWrites)
	}

	// Invalid mode rejected.
	setMemoryConfigEnv(t)
	t.Setenv("GRAPHDB_COORD_MODE", "raft")
	if _, err := Load(); err == nil || !strings.Contains(err.Error(), "GRAPHDB_COORD_MODE") {
		t.Fatalf("invalid CoordMode err = %v", err)
	}

	// TLS / mTLS and snapshot retention flags load cleanly and reject half-configured keypairs.
	setMemoryConfigEnv(t)
	t.Setenv("GRAPHDB_COORD_MODE", "remote")
	t.Setenv("GRAPHDB_COORD_ENDPOINTS", "https://coord-1:9090")
	t.Setenv("GRAPHDB_COORD_TLS_CA_FILE", "/etc/ssl/ca.pem")
	t.Setenv("GRAPHDB_COORD_TLS_CERT_FILE", "/etc/ssl/client.pem")
	if _, err := Load(); err == nil || !strings.Contains(err.Error(), "GRAPHDB_COORD_TLS_KEY_FILE") {
		t.Fatalf("expected error for missing TLS key file, got %v", err)
	}
	t.Setenv("GRAPHDB_COORD_TLS_KEY_FILE", "/etc/ssl/client.key")
	t.Setenv("GRAPHDB_COORD_TLS_SERVER_NAME", "coord.internal")
	t.Setenv("GRAPHDB_COORD_SNAPSHOT_RETENTION", "24")
	cfg, err = Load()
	if err != nil {
		t.Fatalf("Load remote mTLS: %v", err)
	}
	if cfg.CoordTLSCAFile != "/etc/ssl/ca.pem" || cfg.CoordTLSCertFile != "/etc/ssl/client.pem" ||
		cfg.CoordTLSKeyFile != "/etc/ssl/client.key" || cfg.CoordTLSServerName != "coord.internal" ||
		cfg.CoordSnapshotRetention != 24 {
		t.Fatalf("unexpected TLS/retention config: %+v", cfg)
	}

	// P0-B3 validation guards:
	// 1. GRAPHDB_S3_DISABLE_CAS=true MUST be rejected in s3cas mode (would silently disable writer fencing).
	setMemoryConfigEnv(t)
	t.Setenv("GRAPHDB_COORD_MODE", "s3cas")
	t.Setenv("GRAPHDB_S3_DISABLE_CAS", "true")
	if _, err := Load(); err == nil || !strings.Contains(err.Error(), "GRAPHDB_S3_DISABLE_CAS") {
		t.Fatalf("expected error for DisableCAS in s3cas mode, got %v", err)
	}

	// 2. GRAPHDB_MODE=reader MUST be rejected in embedded mode.
	setMemoryConfigEnv(t)
	t.Setenv("GRAPHDB_MODE", "reader")
	t.Setenv("GRAPHDB_COORD_MODE", "embedded")
	t.Setenv("GRAPHDB_COORD_STORAGE", "memory")
	if _, err := Load(); err == nil || !strings.Contains(err.Error(), "reader") {
		t.Fatalf("expected error for reader + embedded coord mode, got %v", err)
	}

	// 3. Plaintext http:// endpoint MUST be rejected when Coord TLS is configured.
	setMemoryConfigEnv(t)
	t.Setenv("GRAPHDB_COORD_MODE", "remote")
	t.Setenv("GRAPHDB_COORD_ENDPOINTS", "http://coord-1:9090")
	t.Setenv("GRAPHDB_COORD_TLS_CA_FILE", "/etc/ssl/ca.pem")
	if _, err := Load(); err == nil || !strings.Contains(err.Error(), "https://") {
		t.Fatalf("expected https:// requirement when Coord TLS is configured, got %v", err)
	}
}
