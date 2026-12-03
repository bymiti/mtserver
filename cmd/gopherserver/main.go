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
	"sync"
	"syscall"

	"github.com/goforgames/gopherserver/internal/bus"
	"github.com/goforgames/gopherserver/internal/gateway"
	"github.com/goforgames/gopherserver/internal/registry"
	"github.com/goforgames/gopherserver/internal/runtime"
	"github.com/goforgames/gopherserver/internal/store"
	"github.com/goforgames/gopherserver/internal/storeapi"
	"github.com/goforgames/gopherserver/internal/unixsock"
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
	return run(ctx, os.Getenv, logger, nil)
}

// listening says where a started server listens.
type listening struct {
	tcp, ws     string // client listen addresses
	udp         string // client datagram address
	storeSocket string // store API socket path, or empty
}

// run connects to the stores, brings the Postgres schema up to date, and
// serves clients, the store API when its socket is set, and the configured
// games, until ctx is done. ready, when set, learns where the server
// listens once it has started. At the end it stops the gateway and the
// games, then the store API, so games can save while their rooms close. A
// clean stop returns nil.
func run(ctx context.Context, getenv func(string) string, logger *slog.Logger, ready func(listening)) error {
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
	pc, err := lc.ListenPacket(ctx, "udp", cfg.udpAddr)
	if err != nil {
		_ = tcp.Close()
		_ = ws.Close()
		return fmt.Errorf("udp listener: %w", err)
	}
	clients := gateway.Listeners{TCP: tcp, WebSocket: ws, UDP: pc.(*net.UDPConn)}
	var storeLn net.Listener
	if cfg.storeSocket != "" {
		if storeLn, err = unixsock.Listen(ctx, cfg.storeSocket); err != nil {
			closeListeners(clients)
			return err
		}
	}

	b := bus.NewLocal()
	var rt *runtime.Runtime // set below; no session ends before the gateway serves
	gw, err := gateway.New(gateway.Config{
		Bus:              b,
		Sessions:         gateway.NewSessionStore(rdb, ""),
		Logger:           logger,
		WebSocketOrigins: cfg.wsOrigins,
		SessionEnded:     func(id string) { rt.SessionEnded(id) },
	})
	reg := registry.New(store.NewRoomDirectory(rdb, ""), 0, logger)
	storeAPI := storeapi.NewServer(store.New(pg), logger)
	if err == nil {
		// The runtime comes last: it starts answering at the games' addresses,
		// which only serve stops.
		rt, err = runtime.New(runtime.Config{
			Bus: b, Registry: reg, Logger: logger, StoreSocket: cfg.storeSocket,
			Store: storeAPI, SessionLive: gw.SessionLive, Sessions: gw.Sessions,
			AdminToken: cfg.adminToken,
		}, cfg.games)
	}
	if err != nil {
		closeListeners(clients)
		if storeLn != nil {
			_ = storeLn.Close()
		}
		return err
	}
	return serve(ctx, logger, gw, rt, reg, storeAPI, clients, storeLn, ready)
}

// closeListeners closes client listeners that will not be served.
func closeListeners(l gateway.Listeners) {
	_ = l.TCP.Close()
	_ = l.WebSocket.Close()
	_ = l.UDP.Close()
}

// serve runs the started parts until ctx is done or the store API fails,
// then stops them in order.
func serve(ctx context.Context, logger *slog.Logger, gw *gateway.Server, rt *runtime.Runtime,
	reg *registry.Registry, storeAPI *storeapi.Server, clients gateway.Listeners, storeLn net.Listener,
	ready func(listening),
) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	// The store API outlives the games, so a game can still save while
	// its rooms close.
	storeCtx, stopStore := context.WithCancel(context.WithoutCancel(ctx))
	defer stopStore()

	l := listening{tcp: clients.TCP.Addr().String(), ws: clients.WebSocket.Addr().String(),
		udp: clients.UDP.LocalAddr().String()}
	storeDone := make(chan error, 1)
	if storeLn != nil {
		l.storeSocket = storeLn.Addr().String()
		go func() {
			err := storeAPI.Serve(storeCtx, storeLn)
			if err != nil {
				cancel() // stop the rest too
			}
			storeDone <- err
		}()
	} else {
		storeDone <- nil
	}

	// The registry outlives the games too, so the rooms they close leave
	// the room directory.
	regCtx, stopReg := context.WithCancel(context.WithoutCancel(ctx))
	defer stopReg()
	regDone := make(chan struct{})
	go func() {
		defer close(regDone)
		reg.Run(regCtx)
	}()
	var wg sync.WaitGroup
	wg.Go(func() { rt.Run(ctx) })

	logger.Info("gopherserver started", "tcp", l.tcp, "websocket", l.ws, "udp", l.udp, "store_socket", l.storeSocket)
	if ready != nil {
		ready(l)
	}
	err := gw.Serve(ctx, clients)
	cancel()
	wg.Wait()
	stopReg()
	<-regDone
	stopStore()
	if serr := <-storeDone; serr != nil {
		err = errors.Join(err, fmt.Errorf("store api: %w", serr))
	}
	logger.Info("gopherserver stopped")
	return err
}
