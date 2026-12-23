package main

import (
	"errors"
	"fmt"
	"log/slog"
	"net"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/bymiti/mtserver/internal/gateway"
	"github.com/bymiti/mtserver/internal/runtime"
)

// Environment variables that configure the server.
const (
	envPostgresURL = "MTSERVER_POSTGRES_URL"
	envRedisURL    = "MTSERVER_REDIS_URL"
	envTCPAddr     = "MTSERVER_TCP_ADDR"
	envWSAddr      = "MTSERVER_WS_ADDR"
	envUDPAddr     = "MTSERVER_UDP_ADDR"
	envWSOrigins   = "MTSERVER_WS_ORIGINS"
	envStoreSocket = "MTSERVER_STORE_SOCKET"
	envGames       = "MTSERVER_GAMES"
	envAdminToken  = "MTSERVER_ADMIN_TOKEN"
	envAdminAddr   = "MTSERVER_ADMIN_ADDR"
	// envHandoverSocket is the Unix socket a core listens on for the core
	// that takes over from it.
	envHandoverSocket = "MTSERVER_HANDOVER_SOCKET"
	// envTakeOver, when true, makes a core take over from the one
	// listening on the handover socket instead of opening its own
	// sockets.
	envTakeOver = "MTSERVER_TAKE_OVER"
	// envCoreCommand is the core program the supervisor runs; it defaults
	// to the supervisor's own executable.
	envCoreCommand = "MTSERVER_CORE_COMMAND"
	// envLogLevel is the least severe level the core and the supervisor
	// log.
	envLogLevel = "MTSERVER_LOG_LEVEL"
)

// Default listen addresses for client connections.
const (
	defaultTCPAddr = ":7300"
	defaultWSAddr  = ":7301"
	defaultUDPAddr = ":7302"
)

type config struct {
	postgresURL string
	redisURL    string
	tcpAddr     string // client TCP listen address
	wsAddr      string // client WebSocket listen address
	udpAddr     string // client datagram listen address
	// wsOrigins lists the host patterns of the browser origins allowed to
	// open WebSocket connections besides the server's own host.
	wsOrigins []string
	// storeSocket is the path of the Unix socket that serves the store API
	// to games; empty means the store API is not served.
	storeSocket string
	// games lists the games the core runs: game processes it starts or
	// attaches to, and WASM modules.
	games []runtime.Spec
	// adminToken is the token clients log in as an admin with, and the
	// admin HTTP API's bearer token; empty means neither is open.
	adminToken string
	// adminAddr is the loopback address of the admin HTTP API; empty
	// means it is not served.
	adminAddr string
	// handoverSocket is where the core listens for a core that takes over
	// from it, or, with takeOver, where it finds the core to take over
	// from; empty means neither.
	handoverSocket string
	takeOver       bool
}

// loadConfig reads the server configuration through getenv and reports every
// missing required variable at once.
func loadConfig(getenv func(string) string) (config, error) {
	cfg := config{
		postgresURL: getenv(envPostgresURL),
		redisURL:    getenv(envRedisURL),
		tcpAddr:     getenv(envTCPAddr),
		wsAddr:      getenv(envWSAddr),
		udpAddr:     getenv(envUDPAddr),
		storeSocket: getenv(envStoreSocket),
		adminToken:  getenv(envAdminToken),
		adminAddr:   getenv(envAdminAddr),

		handoverSocket: getenv(envHandoverSocket),
	}
	if cfg.tcpAddr == "" {
		cfg.tcpAddr = defaultTCPAddr
	}
	if cfg.wsAddr == "" {
		cfg.wsAddr = defaultWSAddr
	}
	if cfg.udpAddr == "" {
		cfg.udpAddr = defaultUDPAddr
	}
	for o := range strings.SplitSeq(getenv(envWSOrigins), ",") {
		if o = strings.TrimSpace(o); o != "" {
			cfg.wsOrigins = append(cfg.wsOrigins, o)
		}
	}
	var errs []error
	if v := getenv(envGames); v != "" {
		games, err := parseGames(v, cfg.storeSocket)
		if err != nil {
			errs = append(errs, err)
		}
		cfg.games = games
	}
	if cfg.postgresURL == "" {
		errs = append(errs, fmt.Errorf("%s is required", envPostgresURL))
	}
	if cfg.redisURL == "" {
		errs = append(errs, fmt.Errorf("%s is required", envRedisURL))
	}
	if cfg.adminToken != "" && len(cfg.adminToken) < runtime.MinAdminTokenLen {
		errs = append(errs, fmt.Errorf("%s must be at least %d bytes long", envAdminToken, runtime.MinAdminTokenLen))
	}
	if cfg.adminAddr != "" {
		if cfg.adminToken == "" {
			errs = append(errs, fmt.Errorf("%s needs %s, the API's bearer token", envAdminAddr, envAdminToken))
		}
		if err := checkLoopback(cfg.adminAddr); err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", envAdminAddr, err))
		}
	}
	if v := getenv(envTakeOver); v != "" {
		takeOver, err := strconv.ParseBool(v)
		if err != nil {
			errs = append(errs, fmt.Errorf("%s: %q is not a boolean", envTakeOver, v))
		}
		cfg.takeOver = takeOver
		if takeOver && cfg.handoverSocket == "" {
			errs = append(errs, fmt.Errorf("%s needs %s", envTakeOver, envHandoverSocket))
		}
	}
	return cfg, errors.Join(errs...)
}

// gatewayConfig returns the gateway's settings. The caller adds what the
// gateway works with, such as the bus and the session store.
func (c config) gatewayConfig() gateway.Config {
	return gateway.Config{WebSocketOrigins: c.wsOrigins}
}

// runtimeConfig returns the runtime's settings. The caller adds what the
// runtime works with, such as the bus and the store.
func (c config) runtimeConfig() runtime.Config {
	return runtime.Config{StoreSocket: c.storeSocket, AdminToken: c.adminToken}
}

// logLevel reads the log level through getenv. It is apart from
// loadConfig because the logger that reports a bad configuration needs it
// first. An unset level, and one it does not know, give slog.LevelInfo.
func logLevel(getenv func(string) string) (slog.Level, error) {
	switch v := getenv(envLogLevel); v {
	case "debug":
		return slog.LevelDebug, nil
	case "", "info":
		return slog.LevelInfo, nil
	case "warn":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	default:
		return slog.LevelInfo, fmt.Errorf("%s: %q is not debug, info, warn or error", envLogLevel, v)
	}
}

// checkLoopback checks that addr, host:port, names a loopback host, so
// the admin API is reachable from this machine only.
func checkLoopback(addr string) error {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return err
	}
	if host == "localhost" {
		return nil
	}
	if ip := net.ParseIP(host); ip == nil || !ip.IsLoopback() {
		return fmt.Errorf("%q is not a loopback address", host)
	}
	return nil
}

// parseGames reads the game list: comma-separated entries of the form
// id:name:spawn:command, which starts command and listens for it at
// game-<id>.sock beside the store socket, id:name:attach:socket, which
// connects to a game process already listening at socket, or
// id:name:wasm:path, which runs the WASM module at path. Game processes
// need the store socket, through which they save their data; WASM games
// reach the store through the core.
func parseGames(v, storeSocket string) ([]runtime.Spec, error) {
	var specs []runtime.Spec
	for entry := range strings.SplitSeq(v, ",") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		parts := strings.SplitN(entry, ":", 4)
		if len(parts) != 4 || parts[1] == "" || parts[3] == "" {
			return nil, fmt.Errorf("%s: %q is not id:name:spawn:command, id:name:attach:socket or id:name:wasm:path", envGames, entry)
		}
		id, err := strconv.ParseUint(parts[0], 10, 64)
		if err != nil || id == 0 {
			return nil, fmt.Errorf("%s: %q needs a game ID of at least 1", envGames, entry)
		}
		spec := runtime.Spec{ID: id, Name: parts[1]}
		if (parts[2] == "spawn" || parts[2] == "attach") && storeSocket == "" {
			return nil, fmt.Errorf("%s: %q needs %s, for the game to reach the store", envGames, entry, envStoreSocket)
		}
		switch parts[2] {
		case "spawn":
			spec.Command = parts[3]
			spec.Socket = filepath.Join(filepath.Dir(storeSocket), "game-"+parts[0]+".sock")
		case "attach":
			spec.Socket = parts[3]
		case "wasm":
			spec.WASM = parts[3]
		default:
			return nil, fmt.Errorf("%s: %q: the mode is %q, not spawn, attach or wasm", envGames, entry, parts[2])
		}
		specs = append(specs, spec)
	}
	return specs, nil
}
