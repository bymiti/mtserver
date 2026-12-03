package main

import (
	"errors"
	"fmt"
)

// Environment variables that configure the server.
const (
	envPostgresURL = "GOPHERSERVER_POSTGRES_URL"
	envRedisURL    = "GOPHERSERVER_REDIS_URL"
)

type config struct {
	postgresURL string
	redisURL    string
}

// loadConfig reads the server configuration through getenv and reports every
// missing required variable at once.
func loadConfig(getenv func(string) string) (config, error) {
	cfg := config{
		postgresURL: getenv(envPostgresURL),
		redisURL:    getenv(envRedisURL),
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
