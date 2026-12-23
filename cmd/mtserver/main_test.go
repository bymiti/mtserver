package main

import (
	"bytes"
	"context"
	"log/slog"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/bymiti/mtserver/internal/runtime"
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
	if cfg.tcpAddr != defaultTCPAddr || cfg.wsAddr != defaultWSAddr || cfg.udpAddr != defaultUDPAddr || cfg.storeSocket != "" {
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
// that it logs its version and returns cleanly once its context ends.
func TestRunStopsOnCancel(t *testing.T) {
	pgURL := os.Getenv("MTSERVER_TEST_POSTGRES_URL")
	redisURL := os.Getenv("MTSERVER_TEST_REDIS_URL")
	if pgURL == "" || redisURL == "" {
		t.Skip("MTSERVER_TEST_POSTGRES_URL and MTSERVER_TEST_REDIS_URL must both be set")
	}

	ctx, cancel := context.WithCancel(t.Context())
	var logged bytes.Buffer // read once run has returned
	logger := newLogger(&logged, slog.LevelInfo)
	done := make(chan error, 1)
	go func() {
		done <- run(ctx, envMap(map[string]string{
			envPostgresURL: pgURL,
			envRedisURL:    redisURL,
			envTCPAddr:     "127.0.0.1:0",
			envWSAddr:      "127.0.0.1:0",
			envUDPAddr:     "127.0.0.1:0",
		}), logger, nil)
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
	_, started, _ := strings.Cut(logged.String(), `msg="mtserver started"`)
	started, _, _ = strings.Cut(started, "\n")
	if !strings.HasSuffix(started, " version="+buildVersion()) {
		t.Fatalf("the start line does not end with the version %s:\n%s", buildVersion(), logged.String())
	}
}

func TestLoadConfigGames(t *testing.T) {
	cfg, err := loadConfig(envMap(map[string]string{
		envPostgresURL: "postgres://pg",
		envRedisURL:    "redis://rd",
		envStoreSocket: "/run/gs/store.sock",
		envGames:       "1:tictactoe:spawn:/opt/games/tictactoe, 2:chess:attach:/run/chess.sock,3:go:wasm:/opt/games/go.wasm",
	}))
	if err != nil {
		t.Fatal(err)
	}
	want := []runtime.Spec{
		{ID: 1, Name: "tictactoe", Command: "/opt/games/tictactoe", Socket: "/run/gs/game-1.sock"},
		{ID: 2, Name: "chess", Socket: "/run/chess.sock"},
		{ID: 3, Name: "go", WASM: "/opt/games/go.wasm"},
	}
	if !reflect.DeepEqual(cfg.games, want) {
		t.Fatalf("games = %+v, want %+v", cfg.games, want)
	}
}

// TestLoadConfigWASMGamesNeedNoStoreSocket loads WASM games without a store
// socket: they reach the store through the core.
func TestLoadConfigWASMGamesNeedNoStoreSocket(t *testing.T) {
	cfg, err := loadConfig(envMap(map[string]string{
		envPostgresURL: "postgres://pg",
		envRedisURL:    "redis://rd",
		envGames:       "4:go:wasm:/opt/games/go.wasm",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if want := []runtime.Spec{{ID: 4, Name: "go", WASM: "/opt/games/go.wasm"}}; !reflect.DeepEqual(cfg.games, want) {
		t.Fatalf("games = %+v, want %+v", cfg.games, want)
	}
}

func TestLoadConfigRejectsBadGames(t *testing.T) {
	for _, tc := range []struct{ games, storeSocket string }{
		{"1:tictactoe:spawn:/bin/game", ""},
		{"1:tictactoe:attach:/run/t.sock", ""},
		{"1:tictactoe:wasm:", "/s.sock"},
		{"0:tictactoe:spawn:/bin/game", "/s.sock"},
		{"x:tictactoe:spawn:/bin/game", "/s.sock"},
		{"1::spawn:/bin/game", "/s.sock"},
		{"1:tictactoe:run:/bin/game", "/s.sock"},
		{"1:tictactoe:spawn:", "/s.sock"},
		{"1:tictactoe", "/s.sock"},
	} {
		_, err := loadConfig(envMap(map[string]string{
			envPostgresURL: "postgres://pg",
			envRedisURL:    "redis://rd",
			envStoreSocket: tc.storeSocket,
			envGames:       tc.games,
		}))
		if err == nil || !strings.Contains(err.Error(), envGames) {
			t.Errorf("games %q with store socket %q: got %v, want an error naming %s", tc.games, tc.storeSocket, err, envGames)
		}
	}
}

func TestLoadConfigAdminToken(t *testing.T) {
	env := map[string]string{envPostgresURL: "postgres://pg", envRedisURL: "redis://rd", envAdminToken: "0123456789abcdef"}
	cfg, err := loadConfig(envMap(env))
	if err != nil || cfg.adminToken != "0123456789abcdef" {
		t.Fatalf("loadConfig = %+v, %v", cfg, err)
	}
	env[envAdminToken] = "short"
	if _, err := loadConfig(envMap(env)); err == nil || !strings.Contains(err.Error(), envAdminToken) {
		t.Fatalf("a short admin token got %v", err)
	}
}

func TestLoadConfigAdminAddr(t *testing.T) {
	env := map[string]string{envPostgresURL: "postgres://pg", envRedisURL: "redis://rd",
		envAdminToken: "0123456789abcdef", envAdminAddr: "127.0.0.1:7310"}
	cfg, err := loadConfig(envMap(env))
	if err != nil || cfg.adminAddr != "127.0.0.1:7310" {
		t.Fatalf("loadConfig = %+v, %v", cfg, err)
	}
	for _, addr := range []string{"localhost:7310", "[::1]:7310"} {
		env[envAdminAddr] = addr
		if _, err := loadConfig(envMap(env)); err != nil {
			t.Errorf("admin address %s: %v", addr, err)
		}
	}
	for _, addr := range []string{":7310", "0.0.0.0:7310", "192.0.2.1:7310", "example.com:7310", "127.0.0.1"} {
		env[envAdminAddr] = addr
		if _, err := loadConfig(envMap(env)); err == nil || !strings.Contains(err.Error(), envAdminAddr) {
			t.Errorf("admin address %s got %v", addr, err)
		}
	}
	env[envAdminAddr] = "127.0.0.1:7310"
	delete(env, envAdminToken)
	if _, err := loadConfig(envMap(env)); err == nil || !strings.Contains(err.Error(), envAdminToken) {
		t.Fatalf("an admin address without a token got %v", err)
	}
}

func TestLoadConfigTakeOver(t *testing.T) {
	env := map[string]string{envPostgresURL: "postgres://pg", envRedisURL: "redis://rd",
		envHandoverSocket: "/run/gs/handover.sock", envTakeOver: "true"}
	cfg, err := loadConfig(envMap(env))
	if err != nil || !cfg.takeOver || cfg.handoverSocket != "/run/gs/handover.sock" {
		t.Fatalf("loadConfig = %+v, %v", cfg, err)
	}
	env[envTakeOver] = "maybe"
	if _, err := loadConfig(envMap(env)); err == nil || !strings.Contains(err.Error(), envTakeOver) {
		t.Fatalf("a take-over that is not a boolean got %v", err)
	}
	env[envTakeOver] = "1"
	delete(env, envHandoverSocket)
	if _, err := loadConfig(envMap(env)); err == nil || !strings.Contains(err.Error(), envHandoverSocket) {
		t.Fatalf("a take-over without a handover socket got %v", err)
	}
}
