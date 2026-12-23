package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"

	"github.com/bymiti/mtserver/internal/protocol"
	"github.com/bymiti/mtserver/internal/runtime"
	"github.com/bymiti/mtserver/internal/testclient"
	"github.com/bymiti/mtserver/internal/transport"
	"github.com/bymiti/mtserver/pkg/wire"
)

// wantServerError checks that err is a server error with code and, when
// reason is set, with details that hold only that reason.
func wantServerError(t *testing.T, what string, err error, code protocol.Code, reason string) {
	t.Helper()
	var se *testclient.ServerError
	if !errors.As(err, &se) || se.Code != code {
		t.Fatalf("%s: %v, want %s", what, err, code)
	}
	if reason != "" && !reflect.DeepEqual(se.Details, map[string]any{"reason": reason}) {
		t.Fatalf("%s: details %v, want the reason %q", what, se.Details, reason)
	}
}

// TestPublicLimits runs the real server with low limits set through its
// environment and has clients reach each one: rooms per session, WASM rooms
// and rooms in total, variables, the frame limit, connections and sessions.
// The server goes on serving throughout.
func TestPublicLimits(t *testing.T) {
	pgURL := os.Getenv("MTSERVER_TEST_POSTGRES_URL")
	redisURL := os.Getenv("MTSERVER_TEST_REDIS_URL")
	if pgURL == "" || redisURL == "" {
		t.Skip("MTSERVER_TEST_POSTGRES_URL and MTSERVER_TEST_REDIS_URL must both be set")
	}
	dir, err := os.MkdirTemp("", "gs")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	const (
		wasm, process = 1, 2 // game IDs
		maxConns      = 4
		maxSessions   = 7
	)
	srv := startServer(t, buildServer(t, dir), filepath.Join(dir, "store.sock"), pgURL, redisURL,
		envGames+"=1:"+wasmName+":wasm:"+buildTicTacToeWASM(t, dir)+",2:tictactoe:spawn:"+buildTicTacToe(t, dir),
		envAdminToken+"="+testAdminToken, envAdminAddr+"=127.0.0.1:0",
		envMaxConns+"="+strconv.Itoa(maxConns), envMaxSessions+"="+strconv.Itoa(maxSessions),
		envMaxRooms+"=5", envMaxWASMRooms+"=3", envMaxRoomsPerSession+"=2")
	addr, admin := srv.addrs(t)
	waitGamesRunning(t, admin)

	dial := testclient.TCP(addr)
	ada, bob, cy := connectLobby(t, dial), connectLobby(t, dial), connectLobby(t, dial)
	createOf := func(c *lobbyClient, game uint64, vars map[string]any) error {
		_, _, err := c.CreateRoom(c.ctx(), game, nil, &testclient.RoomSettings{Vars: vars})
		return err
	}

	// Rooms.
	ada.ok("first WASM room", createOf(ada, wasm, nil))
	ada.ok("second WASM room", createOf(ada, wasm, nil))
	wantServerError(t, "a third room of one session", createOf(ada, process, nil), protocol.CodeRateLimited, "max_rooms_per_session")
	bob.ok("third WASM room", createOf(bob, wasm, nil))
	wantServerError(t, "a fourth WASM room", createOf(bob, wasm, nil), protocol.CodeRateLimited, "max_rooms")
	bob.ok("a room of the game process", createOf(bob, process, nil))

	// Variables. None of these makes a room, and rooms still list.
	var deep any = "core"
	for range 40 {
		deep = []any{deep}
	}
	for what, v := range map[string]any{
		"nested": deep, "many": make([]any, 5000), "long": strings.Repeat("x", 50_000),
	} {
		wantServerError(t, what+" variables", createOf(cy, process, map[string]any{"v": v}), protocol.CodeBadRequest, "")
	}
	for game, want := range map[uint64]int{wasm: 3, process: 1} {
		rooms, err := cy.ListRooms(cy.ctx(), game, testclient.ListQuery{})
		if err != nil || len(rooms) != want {
			t.Fatalf("game %d lists %v, %v; want %d rooms", game, rooms, err, want)
		}
	}
	cy.ok("the last room", createOf(cy, process, nil))
	wantServerError(t, "a room past the total", createOf(cy, process, nil), protocol.CodeRateLimited, "max_rooms")

	// Frames. The client keeps to the limit it was told, so the test lifts
	// the client's own check to send more.
	if got := ada.Welcome().MaxFrame; got != 64<<10 {
		t.Fatalf("the server announces frames of %d bytes, want 64 KiB", got)
	}
	var raw transport.Conn
	dan, err := testclient.Connect(testContext(t), func(ctx context.Context) (transport.Conn, error) {
		var err error
		raw, err = dial(ctx)
		return raw, err
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = dan.Drop() })
	raw.SetLimits(wire.DefaultMaxFrame, wire.DefaultMaxFrame)
	const unknown = "no.such.request"
	_, err = dan.Do(testContext(t), testclient.Server, unknown, strings.Repeat("x", 60<<10))
	wantServerError(t, "a frame below the limit", err, protocol.CodeNotFound, "")
	if _, err := dan.Message(testContext(t), testclient.Server, unknown, strings.Repeat("x", 64<<10)); err != nil {
		t.Fatal(err)
	}
	m, err := dan.NextSession(testContext(t))
	if err != nil {
		t.Fatalf("after a frame over the limit: %v", err)
	}
	if eb, err := protocol.ParseError(m); err != nil || eb.Code != protocol.CodeFrameTooLarge {
		t.Fatalf("a frame over the limit got %s %v, want %s", m.Kind, m.Body, protocol.CodeFrameTooLarge)
	}

	// Connections: ada, bob and cy hold three, and the one the server closed
	// gives its place back shortly after.
	var eve *testclient.Client
	reconnect := func() bool {
		var err error
		eve, err = testclient.Connect(testContext(t), dial)
		return err == nil
	}
	waitFor(t, "a place for a connection", reconnect)
	if c, err := testclient.Connect(testContext(t), dial); err == nil {
		_ = c.Drop()
		t.Fatalf("connection %d was served", maxConns+1)
	}

	// Sessions: five so far, with dan's. Dropped ones go on counting, since
	// their clients may resume.
	for sessions := 5; sessions < maxSessions; sessions++ {
		ada.ok("drop", eve.Drop())
		waitFor(t, "the next session", reconnect)
	}
	ada.ok("drop", eve.Drop())
	waitFor(t, "the session limit", func() bool {
		c, err := testclient.Connect(testContext(t), dial)
		if err == nil {
			_ = c.Drop()
			t.Fatalf("session %d started", maxSessions+1)
		}
		// Until the dropped connection is gone, the connection is refused.
		var se *testclient.ServerError
		return errors.As(err, &se) && se.Code == protocol.CodeRateLimited
	})
	waitFor(t, "a resume at the session limit", func() bool {
		_, err := eve.Resume(testContext(t))
		return err == nil
	})
	ada.ok("bye", eve.Bye(testContext(t)))
	waitFor(t, "a place for a session", reconnect)
	ada.ok("drop", eve.Drop())

	// Those who were connected all along play on.
	for _, c := range []*lobbyClient{ada, bob, cy} {
		_, err := c.ListRooms(c.ctx(), wasm, testclient.ListQuery{})
		c.ok("listing rooms at the end", err)
	}
	srv.stop(t)
}

// TestRoomInfoOfALargeRoom asks for room.info in a room whose players have
// more variables than one message can hold: the client gets every player,
// and is told that some come without their variables.
func TestRoomInfoOfALargeRoom(t *testing.T) {
	const players = 520
	// The set and the array are two values, and what the array holds the rest.
	vars := map[string]any{"v": append(make([]any, runtime.MaxVarsValues-3), strings.Repeat("x", 1900))}
	dial := startLobbyServer(t)
	owner := connectLobby(t, dial)
	owner.ok("set vars", owner.SetUserVars(owner.ctx(), vars))
	room := owner.create(nil, nil)
	for range players - 1 {
		c := connectLobby(t, dial)
		c.ok("set vars", c.SetUserVars(c.ctx(), vars))
		c.join(room, "")
	}
	info, err := owner.RoomInfo(owner.ctx(), room)
	if err != nil {
		t.Fatalf("room.info: %v", err)
	}
	members, _ := info["members"].([]any)
	if len(members) != players || info["vars_omitted"] != true {
		t.Fatalf("%d members and vars_omitted %v, want %d and true", len(members), info["vars_omitted"], players)
	}
	first, last := members[0].(map[string]any), members[players-1].(map[string]any)
	if !reflect.DeepEqual(first, map[string]any{"player": owner.Session(), "vars": vars}) {
		t.Errorf("the first member is %v", first)
	}
	if _, has := last["vars"]; has || last["player"] == nil {
		t.Errorf("the last member is %v", last)
	}
}
