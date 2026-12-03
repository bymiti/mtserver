package main

import (
	"errors"
	"fmt"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/goforgames/gopherserver/internal/runtime"
)

// Environment variables that configure the server.
const (
	envPostgresURL = "GOPHERSERVER_POSTGRES_URL"
	envRedisURL    = "GOPHERSERVER_REDIS_URL"
	envTCPAddr     = "GOPHERSERVER_TCP_ADDR"
	envWSAddr      = "GOPHERSERVER_WS_ADDR"
	envUDPAddr     = "GOPHERSERVER_UDP_ADDR"
	envWSOrigins   = "GOPHERSERVER_WS_ORIGINS"
	envStoreSocket = "GOPHERSERVER_STORE_SOCKET"
	envGames       = "GOPHERSERVER_GAMES"
	envAdminToken  = "GOPHERSERVER_ADMIN_TOKEN"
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
	// adminToken is the token clients log in as an admin with; empty
	// means none can.
	adminToken string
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
	return cfg, errors.Join(errs...)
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
