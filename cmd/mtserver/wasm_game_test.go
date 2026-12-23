package main

import (
	"context"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/bymiti/mtserver/internal/protocol"
	"github.com/bymiti/mtserver/internal/testclient"
)

// Tic-tac-toe as a WASM module, under a name of its own, which the module
// takes from MTSERVER_GAME_NAME.
const (
	wasmGame = 9
	wasmName = "tictactoe-wasm"
)

// buildTicTacToeWASM builds the tic-tac-toe example, the same command as
// the game process, as a WASM module into dir.
func buildTicTacToeWASM(t *testing.T, dir string) string {
	t.Helper()
	goTool, err := exec.LookPath("go")
	if err != nil {
		t.Fatalf("go tool: %v", err)
	}
	module := filepath.Join(dir, "tictactoe.wasm")
	cmd := exec.CommandContext(t.Context(), goTool, "build", "-buildmode=c-shared", "-o", module,
		"github.com/bymiti/mtserver/examples/tictactoe/cmd/tictactoe")
	cmd.Env = append(os.Environ(), "GOOS=wasip1", "GOARCH=wasm", "CGO_ENABLED=0")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("go build: %v\n%s", err, out)
	}
	return module
}

// TestTicTacToeWASMEndToEnd runs the server with tic-tac-toe built as a
// WASM module. Two clients play the same full match as against the game
// process, and the result is stored through the core. Then two matches run
// at once, each room in its own instance: one ends with a line, the other
// by forfeit when a player's session ends.
func TestTicTacToeWASMEndToEnd(t *testing.T) {
	pgURL := os.Getenv("MTSERVER_TEST_POSTGRES_URL")
	redisURL := os.Getenv("MTSERVER_TEST_REDIS_URL")
	if pgURL == "" || redisURL == "" {
		t.Skip("MTSERVER_TEST_POSTGRES_URL and MTSERVER_TEST_REDIS_URL must both be set")
	}
	// Unix socket paths are limited to about 100 bytes, so use a short
	// directory rather than t.TempDir.
	dir, err := os.MkdirTemp("", "gs")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	module := buildTicTacToeWASM(t, dir)
	storeSock := filepath.Join(dir, "store.sock")
	matches := deleteMatchesAtEnd(t, pgURL)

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
			envAdminToken:  testAdminToken,
			envAdminAddr:   "127.0.0.1:0",
			envStoreSocket: storeSock,
			envGames:       strconv.Itoa(wasmGame) + ":" + wasmName + ":wasm:" + module,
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
	stopped := false
	defer func() {
		if !stopped {
			cancel()
			if err := <-done; err != nil {
				t.Errorf("run: %v", err)
			}
		}
	}()

	waitGamesRunning(t, addrs.admin)

	tcp := testclient.TCP(addrs.tcp)
	ws := testclient.WebSocket("ws://" + addrs.ws + "/")
	ada, bob := connectPlayer(t, tcp), connectPlayer(t, ws)
	*matches = append(*matches, playStoredMatch(t, wasmGame, wasmName, addrs.storeSocket, ada, bob))

	// Two matches at once, in two instances.
	cy, dan := connectPlayer(t, ws), connectPlayer(t, tcp)
	first := startMatch(t, wasmGame, ada, bob)
	second := startMatch(t, wasmGame, cy, dan)
	play(t, first, ada, bob, 0, 3)
	play(t, second, cy, dan, 4)
	play(t, first, ada, bob, 1, 4)
	if m := ada.move(first, 2); m.Kind != protocol.KindReply {
		t.Fatalf("move: %v", m.Body)
	}
	for _, p := range []*ticTacToePlayer{ada, bob} {
		p.expect(first, "moved")
	}
	*matches = append(*matches, expectOver(t, first, ada.id(), "line", ada, bob))
	if err := dan.c.Bye(testContext(t)); err != nil {
		t.Fatalf("bye: %v", err)
	}
	*matches = append(*matches, expectOver(t, second, cy.id(), "forfeit", cy))

	cancel()
	select {
	case err := <-done:
		stopped = true
		if err != nil {
			t.Fatalf("run: %v", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("the server did not stop")
	}
}
