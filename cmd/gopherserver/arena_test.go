package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/goforgames/gopherserver/examples/arena/load"
	"github.com/goforgames/gopherserver/internal/testclient"
)

// The arena example as a game process and as a WASM module.
const (
	arenaProcessGame = 21
	arenaWASMGame    = 22
	arenaPackage     = "github.com/goforgames/gopherserver/examples/arena/cmd/arena"
)

// goBuild builds pkg into out, as a WASM module when wasm is set.
func goBuild(t *testing.T, out, pkg string, wasm bool) {
	t.Helper()
	goTool, err := exec.LookPath("go")
	if err != nil {
		t.Fatalf("go tool: %v", err)
	}
	args := []string{"build", "-o", out}
	env := append(os.Environ(), "CGO_ENABLED=0")
	if wasm {
		args = append(args, "-buildmode=c-shared")
		env = append(env, "GOOS=wasip1", "GOARCH=wasm")
	}
	cmd := exec.CommandContext(t.Context(), goTool, append(args, pkg)...)
	cmd.Env = env
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("go build %s: %v\n%s", pkg, err, output)
	}
}

// TestArenaUnderLoad runs the server with the arena as a game process and
// as a WASM module, and drives each with simulated players that steer
// and read the state over UDP. Every room keeps ticking at about its
// rate, and the players get the state of most ticks. The full-size load
// test, with its numbers, is in docs/real-time.md; this one is small and
// its bounds loose, so a busy machine does not fail it.
func TestArenaUnderLoad(t *testing.T) {
	pgURL := os.Getenv("GOPHERSERVER_TEST_POSTGRES_URL")
	redisURL := os.Getenv("GOPHERSERVER_TEST_REDIS_URL")
	if pgURL == "" || redisURL == "" {
		t.Skip("GOPHERSERVER_TEST_POSTGRES_URL and GOPHERSERVER_TEST_REDIS_URL must both be set")
	}
	// Unix socket paths are limited to about 100 bytes, so use a short
	// directory rather than t.TempDir.
	dir, err := os.MkdirTemp("", "gs")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	bin, module := filepath.Join(dir, "arena"), filepath.Join(dir, "arena.wasm")
	goBuild(t, bin, arenaPackage, false)
	goBuild(t, module, arenaPackage, true)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ready := make(chan listening, 1)
	done := make(chan error, 1)
	go func() {
		done <- run(ctx, envMap(map[string]string{
			envPostgresURL: pgURL,
			envRedisURL:    redisURL,
			envTCPAddr:     "127.0.0.1:0",
			envWSAddr:      "127.0.0.1:0",
			envUDPAddr:     "127.0.0.1:0",
			envStoreSocket: filepath.Join(dir, "store.sock"),
			envGames:       "21:arena:spawn:" + bin + ",22:arena-wasm:wasm:" + module,
		}), slog.New(slog.NewTextHandler(io.Discard, nil)), func(l listening) { ready <- l })
	}()
	var addrs listening
	select {
	case addrs = <-ready:
	case err := <-done:
		t.Fatalf("run: %v", err)
	case <-time.After(30 * time.Second):
		t.Fatal("the server did not start")
	}
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("run: %v", err)
		}
	}()

	for name, game := range map[string]uint64{"process": arenaProcessGame, "wasm": arenaWASMGame} {
		t.Run(name, func(t *testing.T) {
			var r load.Report
			deadline := time.Now().Add(20 * time.Second)
			for {
				r, err = load.Run(t.Context(), load.Config{
					Addr: addrs.tcp, Game: game, Players: 40, RoomSize: 20,
					Duration: 2 * time.Second, InputRate: 20,
				})
				// A spawned game takes a moment to come up; anything else fails.
				var se *testclient.ServerError
				if !errors.As(err, &se) || se.Text != "the game is not running" || time.Now().After(deadline) {
					break
				}
				time.Sleep(200 * time.Millisecond)
			}
			if err != nil {
				t.Fatalf("load: %v", err)
			}
			var out strings.Builder
			if err := r.Write(&out); err != nil {
				t.Fatal(err)
			}
			t.Log("\n" + out.String())
			if r.Rooms != 2 || r.TickMS != 50 {
				t.Fatalf("rooms %d, tick %v ms", r.Rooms, r.TickMS)
			}
			if r.TickRate < 15 || r.TickRate > 25 {
				t.Errorf("tick rate %.2f Hz, want about 20", r.TickRate)
			}
			if r.Delivery < 0.8 {
				t.Errorf("state delivery %.2f, want most ticks", r.Delivery)
			}
			if r.Moves == 0 || r.Errors != 0 {
				t.Errorf("moves %d, errors %d", r.Moves, r.Errors)
			}
		})
	}
}
