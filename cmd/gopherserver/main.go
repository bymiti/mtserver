// Command gopherserver runs the gopherserver core process.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"

	"github.com/goforgames/gopherserver/internal/bus"
	"github.com/goforgames/gopherserver/internal/gateway"
	"github.com/goforgames/gopherserver/internal/store"
	"github.com/goforgames/gopherserver/internal/storeapi"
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

// run connects to the stores, brings the Postgres schema up to date, and
// serves clients, and games when a store socket is set, until ctx is done.
// It then shuts both down gracefully. A clean stop returns nil.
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
	if err := store.Migrate(ctx, pg); err != nil {
		return err
	}

	rdb, err := store.OpenRedis(ctx, cfg.redisURL)
	if err != nil {
		return err
	}
	defer func() {
		if err := rdb.Close(); err != nil {
			logger.Warn("closing redis", "err", err)
		}
	}()

	gw, err := gateway.New(gateway.Config{
		Bus:              bus.NewLocal(),
		Sessions:         gateway.NewSessionStore(rdb, ""),
		Logger:           logger,
		WebSocketOrigins: cfg.wsOrigins,
	})
	if err != nil {
		return err
	}
	var lc net.ListenConfig
	tcp, err := lc.Listen(ctx, "tcp", cfg.tcpAddr)
	if err != nil {
		return fmt.Errorf("tcp listener: %w", err)
	}
	ws, err := lc.Listen(ctx, "tcp", cfg.wsAddr)
	if err != nil {
		_ = tcp.Close()
		return fmt.Errorf("websocket listener: %w", err)
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	storeDone := make(chan error, 1)
	storeSocket := ""
	if cfg.storeSocket != "" {
		ln, err := storeapi.Listen(ctx, cfg.storeSocket)
		if err != nil {
			_ = tcp.Close()
			_ = ws.Close()
			return err
		}
		storeSocket = ln.Addr().String()
		srv := storeapi.NewServer(store.New(pg), logger)
		go func() {
			err := srv.Serve(ctx, ln)
			if err != nil {
				cancel() // stop the gateway too
			}
			storeDone <- err
		}()
	} else {
		storeDone <- nil
	}

	logger.Info("gopherserver started", "tcp", tcp.Addr().String(), "websocket", ws.Addr().String(),
		"store_socket", storeSocket)
	err = gw.Serve(ctx, tcp, ws)
	cancel()
	if serr := <-storeDone; serr != nil {
		err = errors.Join(err, fmt.Errorf("store api: %w", serr))
	}
	logger.Info("gopherserver stopped")
	return err
}
