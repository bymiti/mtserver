package main

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/goforgames/gopherserver/examples/tictactoe"
	"github.com/goforgames/gopherserver/internal/contract"
	"github.com/goforgames/gopherserver/internal/protocol"
	"github.com/goforgames/gopherserver/internal/store"
	"github.com/goforgames/gopherserver/internal/storeapi"
	"github.com/goforgames/gopherserver/internal/testclient"
	"github.com/goforgames/gopherserver/internal/unixsock"
	sdk "github.com/goforgames/gopherserver/sdk/go"
)

// Game IDs in the end-to-end test.
const (
	spawnedGame  = 1 // tic-tac-toe as a process the server starts
	attachedGame = 2 // tic-tac-toe served by the test, which the server attaches to
	secondGame   = 3 // tic-tac-toe under another name, as a second process the server starts
)

// secondName is the name of the second started game.
const secondName = "tictactoe-two"

// buildTicTacToe builds the tic-tac-toe game process into dir.
func buildTicTacToe(t *testing.T, dir string) string {
	t.Helper()
	goTool, err := exec.LookPath("go")
	if err != nil {
		t.Fatalf("go tool: %v", err)
	}
	bin := filepath.Join(dir, "tictactoe")
	cmd := exec.CommandContext(t.Context(), goTool, "build", "-o", bin,
		"github.com/goforgames/gopherserver/examples/tictactoe/cmd/tictactoe")
	cmd.Env = append(os.Environ(), "CGO_ENABLED=0")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("go build: %v\n%s", err, out)
	}
	return bin
}

// processesOf returns the IDs of the running processes whose command line
// is exactly args.
func processesOf(t *testing.T, args ...string) []int {
	t.Helper()
	entries, err := os.ReadDir("/proc")
	if err != nil {
		t.Fatal(err)
	}
	var pids []int
	for _, e := range entries {
		pid, err := strconv.Atoi(e.Name())
		if err != nil {
			continue
		}
		cmdline, err := os.ReadFile(filepath.Join("/proc", e.Name(), "cmdline"))
		if err != nil {
			continue
		}
		if string(bytes.TrimSuffix(cmdline, []byte{0})) != strings.Join(args, "\x00") {
			continue
		}
		// A killed child stays a zombie until the server reaps it.
		stat, err := os.ReadFile(filepath.Join("/proc", e.Name(), "stat"))
		if _, after, ok := bytes.Cut(stat, []byte(") ")); err == nil && ok && !bytes.HasPrefix(after, []byte("Z")) {
			pids = append(pids, pid)
		}
	}
	return pids
}

// deleteMatchesAtEnd returns a list for the IDs of the matches a test
// stores, which are deleted from pgURL when the test ends.
func deleteMatchesAtEnd(t *testing.T, pgURL string) *[]uint64 {
	t.Helper()
	var matches []uint64
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		pool, err := store.OpenPostgres(ctx, pgURL)
		if err != nil {
			t.Errorf("cleanup: %v", err)
			return
		}
		defer pool.Close()
		for _, id := range matches {
			if _, err := pool.Exec(ctx, "DELETE FROM match_results WHERE id = $1", int64(id)); err != nil {
				t.Errorf("cleanup: %v", err)
			}
		}
	})
	return &matches
}

// ticTacToePlayer is a client in a tic-tac-toe match.
type ticTacToePlayer struct {
	t *testing.T
	c *testclient.Client
}

func connectPlayer(t *testing.T, dial testclient.Dial) *ticTacToePlayer {
	t.Helper()
	c, err := testclient.Connect(testContext(t), dial)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() { _ = c.Drop() })
	return &ticTacToePlayer{t: t, c: c}
}

func testContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func (p *ticTacToePlayer) id() string { return p.c.Session() }

func (p *ticTacToePlayer) call(target protocol.Target, name string, body any) protocol.Message {
	p.t.Helper()
	m, err := p.c.Call(testContext(p.t), target, name, body)
	if err != nil {
		p.t.Fatalf("%s: %v", name, err)
	}
	return m
}

// create creates a room of game, waiting for the game to be running, and
// returns the room target.
func (p *ticTacToePlayer) create(game uint64) protocol.Target {
	p.t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for {
		m := p.call(protocol.Target{Type: protocol.TargetGame, ID: game}, contract.ClientCreateRoom, nil)
		if m.Kind == protocol.KindReply {
			body := m.Body.(map[string]any)
			if want := map[string]any{"mark": "X"}; !reflect.DeepEqual(body["joined"], want) {
				p.t.Fatalf("creator joined with %v", body["joined"])
			}
			return protocol.Target{Type: protocol.TargetRoom, ID: body["room"].(uint64)}
		}
		if time.Now().After(deadline) {
			p.t.Fatalf("create: %v", m.Body)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func (p *ticTacToePlayer) join(room protocol.Target) {
	p.t.Helper()
	m := p.call(room, contract.ClientJoinRoom, nil)
	if m.Kind != protocol.KindReply || !reflect.DeepEqual(m.Body, map[string]any{"mark": "O"}) {
		p.t.Fatalf("join: %s %v", m.Kind, m.Body)
	}
}

func (p *ticTacToePlayer) move(room protocol.Target, cell uint64) protocol.Message {
	p.t.Helper()
	return p.call(room, "move", map[string]any{"cell": cell})
}

// expect returns the body of the next session message, which must come
// from room and be named name.
func (p *ticTacToePlayer) expect(room protocol.Target, name string) map[string]any {
	p.t.Helper()
	m, err := p.c.NextSession(testContext(p.t))
	if err != nil {
		p.t.Fatalf("waiting for %s: %v", name, err)
	}
	if m.Kind != protocol.KindMessage || m.Name != name || m.Target != room {
		p.t.Fatalf("got %s %q from %+v: %v; want %q from %+v", m.Kind, m.Name, m.Target, m.Body, name, room)
	}
	body, _ := m.Body.(map[string]any)
	return body
}

// startMatch seats x and o in a new room of game and checks the start.
func startMatch(t *testing.T, game uint64, x, o *ticTacToePlayer) protocol.Target {
	t.Helper()
	room := x.create(game)
	o.join(room)
	want := map[string]any{"x": x.id(), "o": o.id(), "turn": x.id()}
	for _, p := range []*ticTacToePlayer{x, o} {
		if got := p.expect(room, "start"); !reflect.DeepEqual(got, want) {
			t.Fatalf("start %v, want %v", got, want)
		}
	}
	return room
}

// play makes the moves in order, X first, and checks that both players see
// each one.
func play(t *testing.T, room protocol.Target, x, o *ticTacToePlayer, cells ...uint64) {
	t.Helper()
	players := [2]*ticTacToePlayer{x, o}
	for i, cell := range cells {
		mover, next := players[i%2], players[(i+1)%2]
		if m := mover.move(room, cell); m.Kind != protocol.KindReply {
			t.Fatalf("move %d: %s %v", cell, m.Kind, m.Body)
		}
		want := map[string]any{"player": mover.id(), "mark": []string{"X", "O"}[i%2], "cell": cell, "turn": next.id()}
		for _, p := range players {
			if got := p.expect(room, "moved"); !reflect.DeepEqual(got, want) {
				t.Fatalf("moved %v, want %v", got, want)
			}
		}
	}
}

// expectOver checks that both players hear the match is over and the room
// closed, and returns the stored match ID.
func expectOver(t *testing.T, room protocol.Target, winner, how string, players ...*ticTacToePlayer) uint64 {
	t.Helper()
	var id uint64
	for _, p := range players {
		over := p.expect(room, "over")
		if over["winner"] != winner || over["how"] != how {
			t.Fatalf("over %v, want winner %s by %s", over, winner, how)
		}
		id, _ = over["match"].(uint64)
		if id == 0 {
			t.Fatalf("over without a match ID: %v", over)
		}
		if closed := p.expect(room, contract.ClientRoomClosed); closed["reason"] != "over" {
			t.Fatalf("room closed %v", closed)
		}
	}
	return id
}

// playStoredMatch plays a full match of game between ada at X and bob at
// O, X taking the middle column, with a move out of turn and a move to a
// taken cell refused on the way. It checks that the result is stored under
// gameName, reading it through the store socket, and returns its ID.
func playStoredMatch(t *testing.T, game uint64, gameName, storeSocket string, ada, bob *ticTacToePlayer) uint64 {
	t.Helper()
	room := startMatch(t, game, ada, bob)
	play(t, room, ada, bob, 4, 0)
	if m := ada.move(room, 1); m.Kind != protocol.KindReply {
		t.Fatalf("move: %v", m.Body)
	}
	for _, p := range []*ticTacToePlayer{ada, bob} {
		p.expect(room, "moved")
	}
	wrongTurn := ada.move(room, 2)
	if e, err := protocol.ParseError(wrongTurn); err != nil || e.Code != protocol.CodeForbidden {
		t.Fatalf("a move out of turn got %s %v", wrongTurn.Kind, wrongTurn.Body)
	}
	taken := bob.move(room, 4)
	if e, err := protocol.ParseError(taken); err != nil || e.Code != protocol.CodeBadRequest {
		t.Fatalf("a move to a taken cell got %s %v", taken.Kind, taken.Body)
	}
	// Board so far: X at 4 and 1, O at 0; O to move.
	if m := bob.move(room, 2); m.Kind != protocol.KindReply {
		t.Fatalf("move: %v", m.Body)
	}
	for _, p := range []*ticTacToePlayer{ada, bob} {
		p.expect(room, "moved")
	}
	if m := ada.move(room, 7); m.Kind != protocol.KindReply {
		t.Fatalf("move: %v", m.Body)
	}
	for _, p := range []*ticTacToePlayer{ada, bob} {
		p.expect(room, "moved")
	}
	matchID := expectOver(t, room, ada.id(), "line", ada, bob)

	// The result is in the store.
	sc, err := storeapi.Dial(testContext(t), storeSocket)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sc.Close() }()
	got, err := sc.Call(testContext(t), storeapi.CallGetMatch, map[string]any{"id": matchID})
	if err != nil {
		t.Fatalf("match.get: %v", err)
	}
	stored := got.(map[string]any)
	wantResult := map[string]any{"winner": ada.id(), "how": "line", "board": "OXO-X--X-"}
	if stored["game"] != gameName || stored["room"] != room.ID ||
		!reflect.DeepEqual(stored["players"], []any{ada.id(), bob.id()}) ||
		!reflect.DeepEqual(stored["result"], wantResult) {
		t.Fatalf("stored match %v, want result %v", stored, wantResult)
	}
	return matchID
}

// TestTicTacToeEndToEnd runs the server with three tic-tac-toe games: two
// started by the server as separate processes under different names, and
// one the test serves itself. Two clients play a full match through the
// gateway, and the result is stored. Then, with a match under way on each
// game, the first started game's process is killed: only its room closes,
// the other matches, one in the second started process, play to the end
// on the same server and connections, and the killed game comes back for
// new rooms while the second process runs on untouched.
func TestTicTacToeEndToEnd(t *testing.T) {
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
	bin := buildTicTacToe(t, dir)
	// The server starts a command without arguments, so the second game
	// runs through a script that names it.
	secondCmd := filepath.Join(dir, "second.sh")
	script := "#!/bin/sh\nexec " + strconv.Quote(bin) + " -name " + secondName + "\n"
	if err := os.WriteFile(secondCmd, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	secondArgs := []string{bin, "-name", secondName}
	storeSock := filepath.Join(dir, "store.sock")
	sideSock := filepath.Join(dir, "side.sock")

	matches := deleteMatchesAtEnd(t, pgURL)

	// The attached game, served by the test as its own process would.
	sideLn, err := unixsock.Listen(t.Context(), sideSock)
	if err != nil {
		t.Fatal(err)
	}
	sideCtx, stopSide := context.WithCancel(context.Background())
	sideDone := make(chan error, 1)
	side := &sdk.Server{Game: &tictactoe.Game{Name: "tictactoe-side"}, StoreSocket: storeSock}
	go func() { sideDone <- side.Serve(sideCtx, sideLn) }()
	defer func() {
		stopSide()
		if err := <-sideDone; err != nil {
			t.Errorf("side game: %v", err)
		}
	}()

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
			envStoreSocket: storeSock,
			envGames: "1:tictactoe:spawn:" + bin + "," +
				"2:tictactoe-side:attach:" + sideSock + "," +
				"3:" + secondName + ":spawn:" + secondCmd,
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

	tcp := testclient.TCP(addrs.tcp)
	ws := testclient.WebSocket("ws://" + addrs.ws + "/")
	ada, bob := connectPlayer(t, tcp), connectPlayer(t, ws)

	// A full match on the started game, stored.
	*matches = append(*matches, playStoredMatch(t, spawnedGame, "tictactoe", addrs.storeSocket, ada, bob))

	// One match under way on each game.
	cy, dan := connectPlayer(t, tcp), connectPlayer(t, ws)
	eve, fay := connectPlayer(t, ws), connectPlayer(t, tcp)
	sideRoom := startMatch(t, attachedGame, ada, bob)
	play(t, sideRoom, ada, bob, 0, 3)
	doomedRoom := startMatch(t, spawnedGame, cy, dan)
	play(t, doomedRoom, cy, dan, 4)
	secondRoom := startMatch(t, secondGame, eve, fay)
	play(t, secondRoom, eve, fay, 0, 3)

	pids := processesOf(t, bin)
	if len(pids) != 1 {
		t.Fatalf("found game processes %v, want one", pids)
	}
	secondPIDs := processesOf(t, secondArgs...)
	if len(secondPIDs) != 1 || secondPIDs[0] == pids[0] {
		t.Fatalf("found second game processes %v beside %v, want one other", secondPIDs, pids)
	}
	if err := syscall.Kill(pids[0], syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	for _, p := range []*ticTacToePlayer{cy, dan} {
		if closed := p.expect(doomedRoom, contract.ClientRoomClosed); closed["reason"] != contract.ReasonGameLost {
			t.Fatalf("room closed %v", closed)
		}
	}
	gone := cy.move(doomedRoom, 0)
	if e, err := protocol.ParseError(gone); err != nil || e.Code != protocol.CodeNotFound {
		t.Fatalf("a move in the lost room got %s %v", gone.Kind, gone.Body)
	}

	// The other games' matches play on to the end, the second one in its
	// own process, which the kill left alone.
	for _, m := range []struct {
		room protocol.Target
		x, o *ticTacToePlayer
	}{{sideRoom, ada, bob}, {secondRoom, eve, fay}} {
		play(t, m.room, m.x, m.o, 1, 4)
		if mv := m.x.move(m.room, 2); mv.Kind != protocol.KindReply {
			t.Fatalf("move: %v", mv.Body)
		}
		for _, p := range []*ticTacToePlayer{m.x, m.o} {
			p.expect(m.room, "moved")
		}
		*matches = append(*matches, expectOver(t, m.room, m.x.id(), "line", m.x, m.o))
	}
	if got := processesOf(t, secondArgs...); !reflect.DeepEqual(got, secondPIDs) {
		t.Fatalf("second game processes %v after the kill, want %v", got, secondPIDs)
	}

	// The killed game is started again and takes new rooms; a player whose
	// session ends forfeits.
	again := startMatch(t, spawnedGame, cy, dan)
	if got := processesOf(t, bin); len(got) != 1 || got[0] == pids[0] {
		t.Fatalf("found game processes %v after the restart, want one new one", got)
	}
	if got := processesOf(t, secondArgs...); !reflect.DeepEqual(got, secondPIDs) {
		t.Fatalf("second game processes %v after the restart, want %v", got, secondPIDs)
	}
	if err := dan.c.Bye(testContext(t)); err != nil {
		t.Fatalf("bye: %v", err)
	}
	*matches = append(*matches, expectOver(t, again, cy.id(), "forfeit", cy))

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
	if pids := append(processesOf(t, bin), processesOf(t, secondArgs...)...); len(pids) != 0 {
		t.Fatalf("game processes %v still run after the server stopped", pids)
	}
	var d net.Dialer
	if c, err := d.DialContext(testContext(t), "unix", storeSock); err == nil {
		_ = c.Close()
		t.Fatal("the store socket still answers")
	}
}
