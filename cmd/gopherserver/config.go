package main

import (
	"errors"
	"fmt"
	"strings"
)

// Environment variables that configure the server.
const (
	envPostgresURL = "GOPHERSERVER_POSTGRES_URL"
	envRedisURL    = "GOPHERSERVER_REDIS_URL"
	envTCPAddr     = "GOPHERSERVER_TCP_ADDR"
	envWSAddr      = "GOPHERSERVER_WS_ADDR"
	envWSOrigins   = "GOPHERSERVER_WS_ORIGINS"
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
}

// loadConfig reads the server configuration through getenv and reports every
// missing required variable at once.
func loadConfig(getenv func(string) string) (config, error) {
	cfg := config{
		postgresURL: getenv(envPostgresURL),
		redisURL:    getenv(envRedisURL),
		tcpAddr:     getenv(envTCPAddr),
		wsAddr:      getenv(envWSAddr),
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
	if cfg.postgresURL == "" {
		errs = append(errs, fmt.Errorf("%s is required", envPostgresURL))
	}
	if cfg.redisURL == "" {
		errs = append(errs, fmt.Errorf("%s is required", envRedisURL))
	}
	return cfg, errors.Join(errs...)
}
