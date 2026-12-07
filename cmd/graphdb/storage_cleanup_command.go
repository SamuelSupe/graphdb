package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/SamuelSupe/graphdb/v2/internal/config"
	"github.com/SamuelSupe/graphdb/v2/internal/observability"
	"github.com/SamuelSupe/graphdb/v2/internal/storage"
)

func cleanupStorage(args []string, cfg config.Config) error {
	if len(args) != 0 {
		return fmt.Errorf("usage: graphdb cleanup-storage")
	}
	if err := cfg.ValidateObjectStore(); err != nil {
		return err
	}
	if err := cfg.ValidateCoordination(); err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return storage.CleanupFileStore(ctx, cfg.DataDir, observability.NewLogger(os.Stderr))
}
