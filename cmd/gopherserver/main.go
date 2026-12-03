// Command gopherserver runs the gopherserver core process.
package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/goforgames/gopherserver/internal/store"
)

func main() {
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	if err := runUntilSignal(logger); err != nil {
		logger.Error("gopherserver stopped", "err", err)
		os.Exit(1)
	}
}

// runUntilSignal runs the server until SIGINT or SIGTERM.
func runUntilSignal(logger *slog.Logger) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return run(ctx, os.Getenv, logger)
}

// run connects to the stores and serves until ctx is done. A clean stop
// returns nil.
func run(ctx context.Context, getenv func(string) string, logger *slog.Logger) error {
	cfg, err := loadConfig(getenv)
	if err != nil {
		return err
	}

	pg, err := store.OpenPostgres(ctx, cfg.postgresURL)
	if err != nil {
		return err
	}
	defer pg.Close()

	rdb, err := store.OpenRedis(ctx, cfg.redisURL)
	if err != nil {
		return err
	}
	defer func() {
		if err := rdb.Close(); err != nil {
			logger.Warn("closing redis", "err", err)
		}
	}()

	logger.Info("gopherserver started")
	<-ctx.Done()
	logger.Info("gopherserver stopping")
	return nil
}
