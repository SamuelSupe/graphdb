package profiling

import (
	"os"
	"testing"
)

func clearEnv(t *testing.T) {
	t.Helper()
	for _, key := range []string{"DD_SERVICE", "DD_AGENT_HOST", "DD_AGENT_TRACE_PORT", "DD_TRACE_AGENT_PORT", "DD_PROFILING_ENABLED"} {
		t.Setenv(key, "")
	}
}

func TestConfigDefaultsAndOverrides(t *testing.T) {
	for _, tt := range []struct {
		name, fallback string
		env            map[string]string
		service, addr  string
	}{
		{"defaults", "", nil, "graphdb", "datakit-service.datakit:9529"},
		{"GraphDB service", "graphdb-reader", nil, "graphdb-reader", "datakit-service.datakit:9529"},
		{"DD service", "graphdb-reader", map[string]string{"DD_SERVICE": " query "}, "query", "datakit-service.datakit:9529"},
		{"host only", "graphdb", map[string]string{"DD_AGENT_HOST": "datakit.local"}, "graphdb", "datakit.local:9529"},
		{"port only", "graphdb", map[string]string{"DD_TRACE_AGENT_PORT": "19529"}, "graphdb", "datakit-service.datakit:19529"},
		{"IPv6", "graphdb", map[string]string{"DD_AGENT_HOST": "::1", "DD_TRACE_AGENT_PORT": "9528"}, "graphdb", "[::1]:9528"},
		{"old port name ignored", "graphdb", map[string]string{"DD_AGENT_TRACE_PORT": "8126"}, "graphdb", "datakit-service.datakit:9529"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			clearEnv(t)
			for key, value := range tt.env {
				t.Setenv(key, value)
			}
			cfg, err := configFromEnv(tt.fallback)
			if err != nil || !cfg.enabled || cfg.service != tt.service || cfg.agentAddr != tt.addr {
				t.Fatalf("config = %+v, %v; want service %q addr %q", cfg, err, tt.service, tt.addr)
			}
		})
	}
}

func TestConfigValidationAndDisable(t *testing.T) {
	clearEnv(t)
	for _, port := range []string{"0", "65536", "bad", "-1"} {
		t.Setenv("DD_TRACE_AGENT_PORT", port)
		if _, err := configFromEnv("graphdb"); err == nil {
			t.Fatalf("accepted port %q", port)
		}
	}
	t.Setenv("DD_PROFILING_ENABLED", "false")
	if cfg, err := configFromEnv("graphdb"); err != nil || cfg.enabled {
		t.Fatalf("disabled config = %+v, %v", cfg, err)
	}
	t.Setenv("DD_PROFILING_ENABLED", "bad")
	if _, err := configFromEnv("graphdb"); err == nil {
		t.Fatal("accepted invalid enabled flag")
	}
}

func TestSDKDefaults(t *testing.T) {
	for _, key := range []string{"DD_PROFILING_EXECUTION_TRACE_ENABLED", "DD_INSTRUMENTATION_TELEMETRY_ENABLED"} {
		t.Setenv(key, "")
	}
	if err := setSDKDefaults(); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"DD_PROFILING_EXECUTION_TRACE_ENABLED", "DD_INSTRUMENTATION_TELEMETRY_ENABLED"} {
		if os.Getenv(key) != "false" {
			t.Fatalf("%s default = %q", key, os.Getenv(key))
		}
		t.Setenv(key, "true")
	}
	if err := setSDKDefaults(); err != nil {
		t.Fatal(err)
	}
	if os.Getenv("DD_PROFILING_EXECUTION_TRACE_ENABLED") != "true" {
		t.Fatal("explicit SDK setting overwritten")
	}
}
