package main

import (
	"context"
	"io"
	"log/slog"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"go.uber.org/goleak"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func envMap(m map[string]string) func(string) string {
	return func(k string) string { return m[k] }
}

func TestLoadConfig(t *testing.T) {
	cfg, err := loadConfig(envMap(map[string]string{
		envPostgresURL: "postgres://pg",
		envRedisURL:    "redis://rd",
	}))
	if err != nil {
		t.Fatalf("loadConfig: %v", err)
	}
	if cfg.postgresURL != "postgres://pg" || cfg.redisURL != "redis://rd" {
		t.Fatalf("loadConfig returned %+v", cfg)
	}
	if cfg.tcpAddr != defaultTCPAddr || cfg.wsAddr != defaultWSAddr || cfg.storeSocket != "" {
		t.Fatalf("default listen addresses: %+v", cfg)
	}
}

func TestLoadConfigListsWebSocketOrigins(t *testing.T) {
	cfg, err := loadConfig(envMap(map[string]string{
		envPostgresURL: "postgres://pg",
		envRedisURL:    "redis://rd",
		envWSOrigins:   " game.example.com, *.example.org ,,",
	}))
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"game.example.com", "*.example.org"}
	if !slices.Equal(cfg.wsOrigins, want) {
		t.Fatalf("wsOrigins = %q, want %q", cfg.wsOrigins, want)
	}
}

func TestLoadConfigReportsAllMissing(t *testing.T) {
	_, err := loadConfig(envMap(nil))
	if err == nil {
		t.Fatal("loadConfig accepted an empty environment")
	}
	for _, key := range []string{envPostgresURL, envRedisURL} {
		if !strings.Contains(err.Error(), key) {
			t.Errorf("error %q does not name %s", err, key)
		}
	}
}

// TestRunStopsOnCancel starts the server against the test stores and checks
// that it returns cleanly once its context ends.
func TestRunStopsOnCancel(t *testing.T) {
	pgURL := os.Getenv("GOPHERSERVER_TEST_POSTGRES_URL")
	redisURL := os.Getenv("GOPHERSERVER_TEST_REDIS_URL")
	if pgURL == "" || redisURL == "" {
		t.Skip("GOPHERSERVER_TEST_POSTGRES_URL and GOPHERSERVER_TEST_REDIS_URL must both be set")
	}

	ctx, cancel := context.WithCancel(t.Context())
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	done := make(chan error, 1)
	go func() {
		done <- run(ctx, envMap(map[string]string{
			envPostgresURL: pgURL,
			envRedisURL:    redisURL,
			envTCPAddr:     "127.0.0.1:0",
			envWSAddr:      "127.0.0.1:0",
		}), logger)
	}()

	// Give run time to connect before stopping it.
	select {
	case err := <-done:
		t.Fatalf("run returned before cancel: %v", err)
	case <-time.After(500 * time.Millisecond):
	}
	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("run: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("run did not return after cancel")
	}
}
