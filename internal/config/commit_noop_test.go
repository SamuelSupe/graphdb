package config

import "testing"

func TestCommitNoopDoesNotUseRemovedAsyncAlias(t *testing.T) {
	setLocalConfigEnv(t)
	t.Setenv("GRAPHDB_ASYNC_COMMIT_NOOP", "true")
	for _, value := range []string{"", "false", "true"} {
		t.Run(value, func(t *testing.T) {
			t.Setenv("GRAPHDB_COMMIT_NOOP", value)
			cfg, err := Load()
			if err != nil {
				t.Fatal(err)
			}
			if cfg.CommitNoop != (value == "true") {
				t.Fatalf("CommitNoop=%v for %q", cfg.CommitNoop, value)
			}
		})
	}
}
