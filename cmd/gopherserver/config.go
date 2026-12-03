package main

import (
	"errors"
	"fmt"
)

// Environment variables that configure the server.
const (
	envPostgresURL = "GOPHERSERVER_POSTGRES_URL"
	envRedisURL    = "GOPHERSERVER_REDIS_URL"
	envTCPAddr     = "GOPHERSERVER_TCP_ADDR"
	envWSAddr      = "GOPHERSERVER_WS_ADDR"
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
	var errs []error
	if cfg.postgresURL == "" {
		errs = append(errs, fmt.Errorf("%s is required", envPostgresURL))
	}
	if cfg.redisURL == "" {
		errs = append(errs, fmt.Errorf("%s is required", envRedisURL))
	}
	return cfg, errors.Join(errs...)
}
