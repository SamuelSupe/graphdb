package profiling

import (
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"time"
)

const (
	cycleInterval   = 15 * time.Minute
	profilePeriod   = time.Minute
	batchesPerCycle = 2
	// Allow both batches' bounded HTTP attempts and SDK retry backoff to finish.
	windowTimeout = 5 * time.Minute
	uploadTimeout = 10 * time.Second
)

type config struct {
	enabled   bool
	service   string
	agentAddr string
}

func configFromEnv(service string) (config, error) {
	cfg := config{enabled: true, service: strings.TrimSpace(service)}
	if cfg.service == "" {
		cfg.service = "graphdb"
	}
	cfg.service = envOr("DD_SERVICE", cfg.service)
	if value := strings.TrimSpace(os.Getenv("DD_PROFILING_ENABLED")); value != "" {
		var err error
		cfg.enabled, err = strconv.ParseBool(value)
		if err != nil {
			return cfg, fmt.Errorf("DD_PROFILING_ENABLED must be a boolean")
		}
	}
	if !cfg.enabled {
		return cfg, nil
	}
	host := envOr("DD_AGENT_HOST", "datakit-service.datakit")
	port := envOr("DD_TRACE_AGENT_PORT", "9529")
	n, err := strconv.Atoi(port)
	if err != nil || n < 1 || n > 65535 {
		return cfg, fmt.Errorf("DD_TRACE_AGENT_PORT must be between 1 and 65535")
	}
	// JoinHostPort handles an unbracketed IPv6 address as well as DNS names.
	cfg.agentAddr = net.JoinHostPort(host, port)
	return cfg, nil
}

func envOr(key, fallback string) string {
	if value := strings.TrimSpace(os.Getenv(key)); value != "" {
		return value
	}
	return fallback
}

func setSDKDefaults() error {
	// These SDK features have no public Option. Keep the requested CPU/heap/
	// goroutine collection lightweight, without extra execution traces or SDK
	// telemetry. Explicit operator settings still take precedence.
	for _, key := range []string{
		"DD_PROFILING_EXECUTION_TRACE_ENABLED",
		"DD_INSTRUMENTATION_TELEMETRY_ENABLED",
	} {
		if os.Getenv(key) == "" {
			if err := os.Setenv(key, "false"); err != nil {
				return err
			}
		}
	}
	return nil
}
