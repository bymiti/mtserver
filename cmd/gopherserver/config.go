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
	envWSOrigins   = "GOPHERSERVER_WS_ORIGINS"
	envStoreSocket = "GOPHERSERVER_STORE_SOCKET"
	envGames       = "GOPHERSERVER_GAMES"
)

// Default listen addresses for client connections.
const (
	defaultTCPAddr = ":7300"
	defaultWSAddr  = ":7301"
)

type config struct {
	postgresURL string
	redisURL    string
	tcpAddr     string // client TCP listen address
	wsAddr      string // client WebSocket listen address
	// wsOrigins lists the host patterns of the browser origins allowed to
	// open WebSocket connections besides the server's own host.
	wsOrigins []string
	// storeSocket is the path of the Unix socket that serves the store API
	// to games; empty means the store API is not served.
	storeSocket string
	// games lists the game processes the core runs or attaches to.
	games []runtime.Spec
}

// loadConfig reads the server configuration through getenv and reports every
// missing required variable at once.
func loadConfig(getenv func(string) string) (config, error) {
	cfg := config{
		postgresURL: getenv(envPostgresURL),
		redisURL:    getenv(envRedisURL),
		tcpAddr:     getenv(envTCPAddr),
		wsAddr:      getenv(envWSAddr),
		storeSocket: getenv(envStoreSocket),
	}
	if cfg.tcpAddr == "" {
		cfg.tcpAddr = defaultTCPAddr
	}
	if cfg.wsAddr == "" {
		cfg.wsAddr = defaultWSAddr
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
	return cfg, errors.Join(errs...)
}

// parseGames reads the game list: comma-separated entries of the form
// id:name:spawn:command, which starts command and listens for it at
// game-<id>.sock beside the store socket, or id:name:attach:socket, which
// connects to a game process already listening at socket. Games need the
// store socket, through which they save their data.
func parseGames(v, storeSocket string) ([]runtime.Spec, error) {
	if storeSocket == "" {
		return nil, fmt.Errorf("%s needs %s, for the games to reach the store", envGames, envStoreSocket)
	}
	var specs []runtime.Spec
	for entry := range strings.SplitSeq(v, ",") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		parts := strings.SplitN(entry, ":", 4)
		if len(parts) != 4 || parts[1] == "" || parts[3] == "" {
			return nil, fmt.Errorf("%s: %q is not id:name:spawn:command or id:name:attach:socket", envGames, entry)
		}
		id, err := strconv.ParseUint(parts[0], 10, 64)
		if err != nil || id == 0 {
			return nil, fmt.Errorf("%s: %q needs a game ID of at least 1", envGames, entry)
		}
		spec := runtime.Spec{ID: id, Name: parts[1]}
		switch parts[2] {
		case "spawn":
			spec.Command = parts[3]
			spec.Socket = filepath.Join(filepath.Dir(storeSocket), "game-"+parts[0]+".sock")
		case "attach":
			spec.Socket = parts[3]
		default:
			return nil, fmt.Errorf("%s: %q: the mode is %q, not spawn or attach", envGames, entry, parts[2])
		}
		specs = append(specs, spec)
	}
	return specs, nil
}
