// Command gopherserver runs the gopherserver core process. Run as
// "gopherserver supervise", it runs a core and replaces it with a new one
// on SIGHUP, without ending client sessions or matches.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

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
	var err error
	if len(os.Args) > 1 && os.Args[1] == "supervise" {
		err = superviseUntilSignal(logger)
	} else {
		err = runUntilSignal(logger)
	}
	if err != nil {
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
	admin       string // admin API address, or empty
	handover    string // handover socket path, or empty
}

// run connects to the stores, brings the Postgres schema up to date, and
// serves clients, the store API when its socket is set, the admin API when
// its address is set, and the configured games, until ctx is done or a
// core takes over on the handover socket. With take-over set, it first
// takes over the sockets, sessions and rooms of the core on the handover
// socket. ready, when set, learns where the server listens each time it
// starts serving. At the end it stops the gateway and the games, then the
// store API, so games can save while their rooms close. A clean stop, and
// a handover, return nil. A handover that the next core does not see
// through leaves this core serving, as it takes back what it handed over.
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

	// The stores are up before taking over, and the core is built before
	// confirming, so nothing that can fail is left once the old core stops.
	var in *inherited
	var confirm func() error
	if cfg.takeOver {
		var conn *net.UnixConn
		if in, conn, err = takeOver(ctx, cfg.handoverSocket); err != nil {
			return err
		}
		defer func() { _ = conn.Close() }()
		confirm = func() error { return confirmHandover(ctx, conn) }
	}
	for {
		c, err := newCore(ctx, cfg, logger, pg, rdb, in)
		if err == nil && confirm != nil {
			if err = confirm(); err != nil {
				c.abandon()
			} else {
				logger.Info("took over from the previous core", "sessions", len(in.sessions))
			}
		}
		confirm = nil
		if err != nil {
			return err
		}
		if in != nil {
			// The sessions come back first, so what the adopted rooms send
			// their players waits for them.
			c.gw.Restore(in.sessions)
			if err := c.rt.Adopt(ctx, in.runtime); err != nil {
				// CheckHandover passed, so only the bus can fail here.
				logger.Error("taking the rooms back", "err", err)
			}
		}
		next, err := c.serve(ctx, ready)
		if next == nil {
			return err
		}
		// The next core failed after this one froze: this core takes
		// over from itself.
		in = next
		logger.Warn("the next core did not take over; carrying on", "err", err)
	}
}

// newCore opens the sockets that in, when set, did not pass on and builds
// the gateway, the runtime and the rest, ready to take over in. On error
// it closes the sockets, leaving the files of inherited Unix sockets for
// the core that still serves on them.
func newCore(ctx context.Context, cfg config, logger *slog.Logger, pg *pgxpool.Pool, rdb *redis.Client, in *inherited) (*core, error) {
	var socks sockets
	closeSockets := func() {
		if in != nil {
			socks.release()
		} else {
			socks.close()
		}
	}
	if in != nil {
		socks = in.socks
		if err := runtime.CheckHandover(cfg.games, in.runtime); err != nil {
			closeSockets()
			return nil, err
		}
	}
	if err := openSockets(ctx, cfg, &socks); err != nil {
		closeSockets()
		return nil, err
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
		closeSockets()
		return nil, err
	}
	return &core{cfg: cfg, logger: logger, gw: gw, rt: rt, reg: reg, storeAPI: storeAPI, socks: socks}, nil
}

// abandon releases a core that will not take over after all, closing its
// sockets but leaving the files of the Unix sockets it inherited.
func (c *core) abandon() {
	c.rt.Close()
	c.socks.release()
}

// openSockets opens each socket cfg asks for that socks lacks: all of
// them for a core that starts afresh, and any a core that takes over did
// not inherit.
func openSockets(ctx context.Context, cfg config, socks *sockets) error {
	var lc net.ListenConfig
	var err error
	if socks.tcp == nil {
		if socks.tcp, err = lc.Listen(ctx, "tcp", cfg.tcpAddr); err != nil {
			return fmt.Errorf("tcp listener: %w", err)
		}
	}
	if socks.ws == nil {
		if socks.ws, err = lc.Listen(ctx, "tcp", cfg.wsAddr); err != nil {
			return fmt.Errorf("websocket listener: %w", err)
		}
	}
	if socks.udp == nil {
		pc, err := lc.ListenPacket(ctx, "udp", cfg.udpAddr)
		if err != nil {
			return fmt.Errorf("udp listener: %w", err)
		}
		socks.udp = pc.(*net.UDPConn)
	}
	if socks.store == nil && cfg.storeSocket != "" {
		if socks.store, err = unixsock.Listen(ctx, cfg.storeSocket); err != nil {
			return err
		}
	}
	if socks.admin == nil && cfg.adminAddr != "" {
		if socks.admin, err = lc.Listen(ctx, "tcp", cfg.adminAddr); err != nil {
			return fmt.Errorf("admin listener: %w", err)
		}
	}
	if socks.handover == nil && cfg.handoverSocket != "" {
		ln, err := unixsock.Listen(ctx, cfg.handoverSocket)
		if err != nil {
			return err
		}
		socks.handover = ln.(*net.UnixListener)
	}
	return nil
}

// core is a started server.
type core struct {
	cfg      config
	logger   *slog.Logger
	gw       *gateway.Server
	rt       *runtime.Runtime
	reg      *registry.Registry
	storeAPI *storeapi.Server
	socks    sockets
}

// serve runs the started parts until ctx is done, the gateway or the
// store API fails, or a core takes over, then stops them in order. When a
// handover froze this core but the next core did not take over, it
// returns what was handed over, for this core to take back.
func (c *core) serve(ctx context.Context, ready func(listening)) (*inherited, error) {
	logger, socks := c.logger, c.socks
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	// The store API outlives the games, so a game can still save while
	// its rooms close.
	storeCtx, stopStore := context.WithCancel(context.WithoutCancel(ctx))
	defer stopStore()

	l := listening{tcp: socks.tcp.Addr().String(), ws: socks.ws.Addr().String(),
		udp: socks.udp.LocalAddr().String()}
	storeDone := make(chan error, 1)
	if socks.store != nil {
		l.storeSocket = socks.store.Addr().String()
		go func() {
			err := c.storeAPI.Serve(storeCtx, socks.store)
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
		c.reg.Run(regCtx)
	}()
	var wg sync.WaitGroup
	wg.Go(func() { c.rt.Run(ctx) })

	// The gateway stops before the runtime, which a handover freezes
	// in between.
	gwCtx, stopGW := context.WithCancel(ctx)
	defer stopGW()
	gwDone := make(chan error, 1)
	go func() {
		gwDone <- c.gw.Serve(gwCtx, gateway.Listeners{TCP: socks.tcp, WebSocket: socks.ws, UDP: socks.udp})
	}()

	var admin *http.Server
	if socks.admin != nil {
		l.admin = socks.admin.Addr().String()
		admin = &http.Server{Handler: adminHandler(c.rt, c.cfg.adminToken, logger), ReadHeaderTimeout: 10 * time.Second}
		wg.Go(func() {
			if err := admin.Serve(socks.admin); !errors.Is(err, http.ErrServerClosed) {
				logger.Error("admin api stopped", "err", err)
			}
		})
	}
	reqs := make(chan *net.UnixConn)
	if socks.handover != nil {
		l.handover = socks.handover.Addr().String()
		wg.Go(func() { acceptHandovers(ctx, socks.handover, reqs, logger) })
	}

	logger.Info("gopherserver started", "tcp", l.tcp, "websocket", l.ws, "udp", l.udp,
		"store_socket", l.storeSocket, "admin", l.admin, "handover", l.handover)
	if ready != nil {
		ready(l)
	}

	var err error
	var next *inherited
	handedOver := false
loop:
	for {
		select {
		case <-ctx.Done():
			break loop
		case err = <-gwDone:
			gwDone = nil
			break loop
		case conn := <-reqs:
			var frozen bool
			if frozen, next, err = c.handOver(conn, stopGW, gwDone, admin); frozen {
				gwDone, handedOver = nil, next == nil
				break loop
			}
		}
	}
	stopGW()
	if gwDone != nil {
		err = errors.Join(err, <-gwDone)
	}
	if admin != nil {
		_ = admin.Close()
	}
	if socks.handover != nil {
		_ = socks.handover.Close()
	}
	cancel()
	wg.Wait()
	stopReg()
	<-regDone
	stopStore()
	if serr := <-storeDone; serr != nil {
		err = errors.Join(err, fmt.Errorf("store api: %w", serr))
	}
	switch {
	case handedOver:
		logger.Info("gopherserver handed over")
	case next == nil:
		logger.Info("gopherserver stopped")
	}
	return next, err
}

// handOver hands everything to the core on conn. When the sockets cannot
// be handed over it refuses, and the core carries on (frozen false).
// Otherwise the core stops taking client messages, freezes its rooms and
// stops the gateway, which saves the sessions and sends each client a bye
// asking it to resume (frozen true), and sends the rest to the next core.
// Once that core confirms it is ready, this one tells it to serve and
// stops. When it does not, it has not served, so this core takes back
// what it handed over: handOver returns that as next, for run to serve
// again on the same sockets.
func (c *core) handOver(conn *net.UnixConn, stopGW context.CancelFunc, gwDone <-chan error, admin *http.Server) (frozen bool, next *inherited, err error) {
	defer func() { _ = conn.Close() }()
	names, files, err := c.socks.files()
	if err != nil {
		c.logger.Error("refusing a handover", "err", err)
		_, _ = conn.Write([]byte{0})
		return false, nil, nil
	}
	defer closeFiles(files)
	c.logger.Info("handing over to the next core")
	c.gw.Hold()
	h := c.rt.Freeze()
	stopGW()
	gwErr := <-gwDone
	sessions := c.gw.SavedSessions()
	// The next core serves on these sockets: the store socket stays, as
	// the games reach it there, and nothing more arrives here on the
	// admin and handover sockets.
	c.socks.keepUnixPaths()
	if admin != nil {
		_ = admin.Close()
	}
	if c.socks.handover != nil {
		_ = c.socks.handover.Close()
	}
	herr := sendHandover(conn, names, files, sessions, h)
	if herr == nil {
		return true, nil, gwErr
	}
	c.logger.Error("the next core did not take over", "err", herr)
	in := &inherited{sessions: sessions, runtime: h}
	if in.socks, err = socketsFrom(names, files); err != nil {
		return true, nil, errors.Join(gwErr, herr, err)
	}
	return true, in, errors.Join(gwErr, herr)
}
