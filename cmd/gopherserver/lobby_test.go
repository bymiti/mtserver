package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/goforgames/gopherserver/internal/contract"
	"github.com/goforgames/gopherserver/internal/protocol"
	"github.com/goforgames/gopherserver/internal/testclient"
	"github.com/goforgames/gopherserver/internal/unixsock"
	sdk "github.com/goforgames/gopherserver/sdk/go"
)

// lobbyGameID is the ID of the lobby test game.
const lobbyGameID = 1

// testAdminToken is the admin token of the lobby test server.
const testAdminToken = "lobby-test-admin-token"

// lobbyGame is a game whose rooms take any number of players, unless the
// options cap them with "max", and do what their players ask: report the
// options they were created with, or set room variables.
type lobbyGame struct{}

func (lobbyGame) Info() sdk.Info { return sdk.Info{Name: "lobby", Version: "1.0.0"} }

func (lobbyGame) NewRoom(r *sdk.Room, options any) (sdk.RoomHandler, error) {
	return &lobbyRoom{r: r, options: options}, nil
}

type lobbyRoom struct {
	r       *sdk.Room
	options any
	players int
}

func (l *lobbyRoom) Join(string) (any, error) {
	if m, _ := l.options.(map[string]any); m != nil {
		if most, ok := m["max"].(uint64); ok && uint64(l.players) >= most {
			return nil, sdk.Errorf(sdk.CodeForbidden, "the game takes no more players")
		}
	}
	l.players++
	return map[string]any{"seat": uint64(l.players)}, nil
}

func (l *lobbyRoom) Leave(string) { l.players-- }

func (l *lobbyRoom) Message(_, name string, body any) (any, error) {
	switch name {
	case "options":
		return l.options, nil
	case "set_vars":
		vars, _ := body.(map[string]any)
		return nil, l.r.SetVars(vars)
	}
	return nil, sdk.Errorf(sdk.CodeNotFound, "unknown %q", name)
}

func (l *lobbyRoom) Closing(string) {}

// startLobbyServer runs the server with the lobby game, which the test
// serves itself, and an admin token, and returns its TCP address. Both
// stop when the test ends.
func startLobbyServer(t *testing.T) testclient.Dial {
	t.Helper()
	pgURL := os.Getenv("GOPHERSERVER_TEST_POSTGRES_URL")
	redisURL := os.Getenv("GOPHERSERVER_TEST_REDIS_URL")
	if pgURL == "" || redisURL == "" {
		t.Skip("GOPHERSERVER_TEST_POSTGRES_URL and GOPHERSERVER_TEST_REDIS_URL must both be set")
	}
	dir, err := os.MkdirTemp("", "gs")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	storeSock := filepath.Join(dir, "store.sock")
	gameSock := filepath.Join(dir, "lobby.sock")

	gameLn, err := unixsock.Listen(t.Context(), gameSock)
	if err != nil {
		t.Fatal(err)
	}
	gameCtx, stopGame := context.WithCancel(context.Background())
	gameDone := make(chan error, 1)
	go func() {
		gameDone <- (&sdk.Server{Game: lobbyGame{}, StoreSocket: storeSock}).Serve(gameCtx, gameLn)
	}()

	ctx, cancel := context.WithCancel(context.Background())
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
			envAdminToken:  testAdminToken,
			envGames:       "1:lobby:attach:" + gameSock,
		}), slog.New(slog.NewTextHandler(io.Discard, nil)), func(l listening) { ready <- l })
	}()
	// Cleanups run last first: the clients drop, then the server stops,
	// then the game.
	t.Cleanup(func() {
		stopGame()
		if err := <-gameDone; err != nil {
			t.Errorf("lobby game: %v", err)
		}
	})
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("run: %v", err)
			}
		case <-time.After(30 * time.Second):
			t.Error("the server did not stop")
		}
	})
	select {
	case l := <-ready:
		return testclient.TCP(l.tcp)
	case err := <-done:
		t.Fatalf("run: %v", err)
	case <-time.After(30 * time.Second):
		t.Fatal("the server did not start")
	}
	return nil
}

// lobbyClient is a test client in the lobby.
type lobbyClient struct {
	t *testing.T
	*testclient.Client
}

func connectLobby(t *testing.T, dial testclient.Dial) *lobbyClient {
	t.Helper()
	c, err := testclient.Connect(testContext(t), dial)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() { _ = c.Drop() })
	return &lobbyClient{t: t, Client: c}
}

func (c *lobbyClient) ctx() context.Context { return testContext(c.t) }

// create creates a lobby room with settings s, waiting for the game to be
// reachable, and returns its ID.
func (c *lobbyClient) create(options map[string]any, s *testclient.RoomSettings) uint64 {
	c.t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for {
		id, joined, err := c.CreateRoom(c.ctx(), lobbyGameID, options, s)
		if err == nil {
			if !reflect.DeepEqual(joined, map[string]any{"seat": uint64(1)}) {
				c.t.Fatalf("creator joined with %v", joined)
			}
			return id
		}
		if time.Now().After(deadline) {
			c.t.Fatalf("create: %v", err)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func (c *lobbyClient) join(room uint64, password string) {
	c.t.Helper()
	if _, err := c.JoinRoom(c.ctx(), room, password); err != nil {
		c.t.Fatalf("join %d: %v", room, err)
	}
}

func (c *lobbyClient) ok(what string, err error) {
	c.t.Helper()
	if err != nil {
		c.t.Fatalf("%s: %v", what, err)
	}
}

// expect returns the body of the next session message, which must come
// from from and be named name.
func (c *lobbyClient) expect(from protocol.Target, name string) any {
	c.t.Helper()
	m, err := c.NextSession(c.ctx())
	if err != nil {
		c.t.Fatalf("waiting for %s: %v", name, err)
	}
	if m.Kind != protocol.KindMessage || m.Name != name || m.Target != from {
		c.t.Fatalf("got %s %q from %+v: %v; want %q from %+v", m.Kind, m.Name, m.Target, m.Body, name, from)
	}
	return m.Body
}

// quiet checks that no session message arrives for a moment.
func (c *lobbyClient) quiet() {
	c.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	if m, err := c.NextSession(ctx); err == nil {
		c.t.Fatalf("got %s %q %v, want nothing", m.Kind, m.Name, m.Body)
	}
}

// wantCode checks that err is a server error with code and, when reason
// is not empty, that reason in its details.
func wantCode(t *testing.T, err error, code protocol.Code, reason string) {
	t.Helper()
	var se *testclient.ServerError
	if !errors.As(err, &se) || se.Code != code {
		t.Fatalf("got %v, want a %s error", err, code)
	}
	if reason != "" {
		if d, _ := se.Details.(map[string]any); d["reason"] != reason {
			t.Fatalf("got details %v, want reason %q", se.Details, reason)
		}
	}
}

// TestLobbyRooms creates a room with a capacity, a password and variables,
// joins and lists it, passes its ownership on and removes it when empty.
func TestLobbyRooms(t *testing.T) {
	dial := startLobbyServer(t)
	ada, bob, cy := connectLobby(t, dial), connectLobby(t, dial), connectLobby(t, dial)

	room := ada.create(map[string]any{"mode": "duel"}, &testclient.RoomSettings{
		Capacity: 2, Password: "sesame", Vars: map[string]any{"map": "forest"},
	})
	// The game gets its options without the core's settings.
	opts, err := ada.Do(ada.ctx(), testclient.Room(room), "options", nil)
	ada.ok("options", err)
	if !reflect.DeepEqual(opts, map[string]any{"mode": "duel"}) {
		t.Fatalf("the game got options %v", opts)
	}

	_, err = bob.JoinRoom(bob.ctx(), room, "")
	wantCode(t, err, protocol.CodeForbidden, "password")
	_, err = bob.JoinRoom(bob.ctx(), room, "wrong")
	wantCode(t, err, protocol.CodeForbidden, "password")
	joined, err := bob.JoinRoom(bob.ctx(), room, "sesame")
	bob.ok("join", err)
	if !reflect.DeepEqual(joined, map[string]any{"seat": uint64(2)}) {
		t.Fatalf("joined with %v", joined)
	}
	_, err = cy.JoinRoom(cy.ctx(), room, "sesame")
	wantCode(t, err, protocol.CodeForbidden, "full")
	_, err = bob.JoinRoom(bob.ctx(), room, "sesame")
	wantCode(t, err, protocol.CodeForbidden, "")

	other := cy.create(nil, nil)
	rooms, err := cy.ListRooms(cy.ctx(), lobbyGameID, testclient.ListQuery{})
	cy.ok("list", err)
	want := []map[string]any{
		{"room": room, "players": uint64(2), "capacity": uint64(2), "locked": true,
			"owner": ada.Session(), "vars": map[string]any{"map": "forest"}},
		{"room": other, "players": uint64(1), "capacity": uint64(0), "locked": false,
			"owner": cy.Session(), "vars": map[string]any{}},
	}
	if !reflect.DeepEqual(rooms, want) {
		t.Fatalf("rooms %v, want %v", rooms, want)
	}
	rooms, err = cy.ListRooms(cy.ctx(), lobbyGameID, testclient.ListQuery{Filters: map[string]any{"map": "forest"}})
	cy.ok("list", err)
	if len(rooms) != 1 || rooms[0]["room"] != room {
		t.Fatalf("filtered rooms %v", rooms)
	}
	rooms, err = cy.ListRooms(cy.ctx(), lobbyGameID, testclient.ListQuery{After: room, Limit: 1})
	cy.ok("list", err)
	if len(rooms) != 1 || rooms[0]["room"] != other {
		t.Fatalf("rooms after %d: %v", room, rooms)
	}
	_, err = cy.ListRooms(cy.ctx(), lobbyGameID, testclient.ListQuery{Limit: 1000})
	wantCode(t, err, protocol.CodeBadRequest, "")

	// Only the owner changes the room; the owner may open it up.
	err = bob.SetRoomSettings(bob.ctx(), room, nil, new(""))
	wantCode(t, err, protocol.CodeForbidden, "")
	ada.ok("settings", ada.SetRoomSettings(ada.ctx(), room, new(uint64(3)), new("")))
	cy.join(room, "")

	// Ownership passes to the player in the room longest.
	ada.ok("leave", ada.LeaveRoom(ada.ctx(), room))
	info, err := bob.RoomInfo(bob.ctx(), room)
	bob.ok("info", err)
	members := []any{
		map[string]any{"player": bob.Session(), "vars": map[string]any{}},
		map[string]any{"player": cy.Session(), "vars": map[string]any{}},
	}
	if info["owner"] != bob.Session() || info["game"] != uint64(lobbyGameID) || !reflect.DeepEqual(info["members"], members) {
		t.Fatalf("room info %v", info)
	}
	_, err = ada.RoomInfo(ada.ctx(), room)
	wantCode(t, err, protocol.CodeForbidden, "")
	_, err = bob.Do(bob.ctx(), testclient.Room(room), "room.unknown", nil)
	wantCode(t, err, protocol.CodeNotFound, "")

	// The last player out removes the room.
	bob.ok("leave", bob.LeaveRoom(bob.ctx(), room))
	cy.ok("leave", cy.LeaveRoom(cy.ctx(), room))
	cy.ok("leave", cy.LeaveRoom(cy.ctx(), other))
	deadline := time.Now().Add(10 * time.Second)
	for {
		rooms, err = ada.ListRooms(ada.ctx(), lobbyGameID, testclient.ListQuery{})
		ada.ok("list", err)
		if len(rooms) == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("rooms left: %v", rooms)
		}
		time.Sleep(20 * time.Millisecond)
	}
	_, err = ada.JoinRoom(ada.ctx(), room, "")
	wantCode(t, err, protocol.CodeNotFound, "")
}

// TestLobbyVariables changes room variables as the owner and as the game,
// and user variables, and checks who hears of each change.
func TestLobbyVariables(t *testing.T) {
	dial := startLobbyServer(t)
	ada, bob, cy := connectLobby(t, dial), connectLobby(t, dial), connectLobby(t, dial)
	room := ada.create(nil, &testclient.RoomSettings{Vars: map[string]any{"map": "forest", "mode": "ffa"}})
	bob.join(room, "")
	src := testclient.Room(room)

	ada.ok("room vars", ada.SetRoomVars(ada.ctx(), room, map[string]any{"map": "desert", "mode": nil}))
	change := map[string]any{"player": ada.Session(), "vars": map[string]any{"map": "desert", "mode": nil}}
	for _, c := range []*lobbyClient{ada, bob} {
		if got := c.expect(src, contract.ClientRoomVarsChanged); !reflect.DeepEqual(got, change) {
			t.Fatalf("room vars change %v, want %v", got, change)
		}
	}
	err := bob.SetRoomVars(bob.ctx(), room, map[string]any{"map": "sea"})
	wantCode(t, err, protocol.CodeForbidden, "")
	err = cy.SetRoomVars(cy.ctx(), room, map[string]any{"map": "sea"})
	wantCode(t, err, protocol.CodeForbidden, "")

	// The game changes them through its host call.
	_, err = bob.Do(bob.ctx(), src, "set_vars", map[string]any{"round": uint64(2)})
	bob.ok("set_vars", err)
	change = map[string]any{"vars": map[string]any{"round": uint64(2)}}
	for _, c := range []*lobbyClient{ada, bob} {
		if got := c.expect(src, contract.ClientRoomVarsChanged); !reflect.DeepEqual(got, change) {
			t.Fatalf("room vars change by the game %v, want %v", got, change)
		}
	}
	rooms, err := cy.ListRooms(cy.ctx(), lobbyGameID, testclient.ListQuery{Filters: map[string]any{"map": "desert", "mode": nil}})
	cy.ok("list", err)
	if len(rooms) != 1 || !reflect.DeepEqual(rooms[0]["vars"], map[string]any{"map": "desert", "round": uint64(2)}) {
		t.Fatalf("rooms %v", rooms)
	}

	// User variables reach the other players of the user's rooms only.
	bob.ok("user vars", bob.SetUserVars(bob.ctx(), map[string]any{"rank": uint64(7), "ready": true}))
	userChange := map[string]any{"player": bob.Session(), "vars": map[string]any{"rank": uint64(7), "ready": true}}
	if got := ada.expect(src, contract.ClientUserVarsChanged); !reflect.DeepEqual(got, userChange) {
		t.Fatalf("user vars change %v, want %v", got, userChange)
	}
	bob.quiet()
	cy.quiet()
	bob.ok("user vars", bob.SetUserVars(bob.ctx(), map[string]any{"ready": nil}))
	ada.expect(src, contract.ClientUserVarsChanged)
	info, err := ada.RoomInfo(ada.ctx(), room)
	ada.ok("info", err)
	members := []any{
		map[string]any{"player": ada.Session(), "vars": map[string]any{}},
		map[string]any{"player": bob.Session(), "vars": map[string]any{"rank": uint64(7)}},
	}
	if !reflect.DeepEqual(info["members"], members) {
		t.Fatalf("members %v, want %v", info["members"], members)
	}

	// Limits.
	tooMany := map[string]any{}
	for i := range 40 {
		tooMany[string(rune('a'+i%26))+string(rune('a'+i/26))] = true
	}
	wantCode(t, bob.SetUserVars(bob.ctx(), tooMany), protocol.CodeBadRequest, "")
	wantCode(t, ada.SetRoomVars(ada.ctx(), room, map[string]any{"big": string(make([]byte, 4096))}), protocol.CodeBadRequest, "")
	wantCode(t, ada.SetRoomVars(ada.ctx(), room, map[string]any{"": true}), protocol.CodeBadRequest, "")
}

// TestLobbyMessages sends public room messages, private messages and an
// admin broadcast.
func TestLobbyMessages(t *testing.T) {
	dial := startLobbyServer(t)
	ada, bob, cy := connectLobby(t, dial), connectLobby(t, dial), connectLobby(t, dial)
	room := ada.create(nil, nil)
	bob.join(room, "")
	src := testclient.Room(room)

	ada.ok("say", ada.SayInRoom(ada.ctx(), room, "hello"))
	said := map[string]any{"player": ada.Session(), "body": "hello"}
	for _, c := range []*lobbyClient{ada, bob} {
		if got := c.expect(src, contract.ClientRoomMessage); !reflect.DeepEqual(got, said) {
			t.Fatalf("room message %v, want %v", got, said)
		}
	}
	wantCode(t, cy.SayInRoom(cy.ctx(), room, "let me in"), protocol.CodeForbidden, "")
	cy.quiet()

	cy.ok("private", cy.SendPrivate(cy.ctx(), ada.Session(), map[string]any{"text": "psst"}))
	private := map[string]any{"player": cy.Session(), "body": map[string]any{"text": "psst"}}
	if got := ada.expect(testclient.Server, contract.ClientUserMessage); !reflect.DeepEqual(got, private) {
		t.Fatalf("private message %v, want %v", got, private)
	}
	bob.quiet()
	wantCode(t, cy.SendPrivate(cy.ctx(), "no-such-session", "hi"), protocol.CodeNotFound, "")

	_, err := cy.AdminBroadcast(cy.ctx(), "not yet")
	wantCode(t, err, protocol.CodeForbidden, "")
	wantCode(t, cy.AdminLogin(cy.ctx(), "not-the-token"), protocol.CodeForbidden, "")
	cy.ok("admin login", cy.AdminLogin(cy.ctx(), testAdminToken))
	sent, err := cy.AdminBroadcast(cy.ctx(), "maintenance at noon")
	cy.ok("broadcast", err)
	if sent != 3 {
		t.Fatalf("the broadcast reached %d sessions, want 3", sent)
	}
	for _, c := range []*lobbyClient{ada, bob, cy} {
		if got := c.expect(testclient.Server, contract.ClientAdminMessage); got != "maintenance at noon" {
			t.Fatalf("admin message %v", got)
		}
	}
	_, err = cy.Do(cy.ctx(), testclient.Server, "server.unknown", nil)
	wantCode(t, err, protocol.CodeNotFound, "")
}

// TestLobbyQuickJoin finds rooms by game and filters, skipping rooms that
// are locked, full or refuse the player, and creates one when none fits.
func TestLobbyQuickJoin(t *testing.T) {
	dial := startLobbyServer(t)
	ada, bob, cy, dan := connectLobby(t, dial), connectLobby(t, dial), connectLobby(t, dial), connectLobby(t, dial)

	forest := map[string]any{"map": "forest"}
	// Wait for the game, then quick join with nothing matching.
	ada.create(nil, nil)
	_, _, err := bob.QuickJoin(bob.ctx(), lobbyGameID, forest, nil)
	wantCode(t, err, protocol.CodeNotFound, "")

	// With nothing matching, a quick join creates a room that matches.
	created, joined, err := bob.QuickJoin(bob.ctx(), lobbyGameID, forest,
		testclient.CreateBody(nil, &testclient.RoomSettings{Capacity: 2}))
	bob.ok("quick join", err)
	if !reflect.DeepEqual(joined, map[string]any{"seat": uint64(1)}) {
		t.Fatalf("joined %v", joined)
	}
	rooms, err := bob.ListRooms(bob.ctx(), lobbyGameID, testclient.ListQuery{Filters: forest})
	bob.ok("list", err)
	if len(rooms) != 1 || rooms[0]["room"] != created || rooms[0]["owner"] != bob.Session() {
		t.Fatalf("rooms %v", rooms)
	}

	// A locked forest room and one whose game refuses more players are
	// skipped; the open one is joined, and once full, skipped too.
	locked := dan.create(nil, &testclient.RoomSettings{Password: "x", Vars: forest})
	refusing := dan.create(map[string]any{"max": uint64(1)}, &testclient.RoomSettings{Vars: forest})
	room, joined, err := cy.QuickJoin(cy.ctx(), lobbyGameID, forest, nil)
	cy.ok("quick join", err)
	if room != created || !reflect.DeepEqual(joined, map[string]any{"seat": uint64(2)}) {
		t.Fatalf("quick joined %d with %v, want %d", room, joined, created)
	}
	_, _, err = ada.QuickJoin(ada.ctx(), lobbyGameID, forest, nil)
	wantCode(t, err, protocol.CodeNotFound, "")
	if room == locked || room == refusing {
		t.Fatal("quick join picked a closed room")
	}

	// The fullest open room wins.
	sea := map[string]any{"map": "sea"}
	small := ada.create(nil, &testclient.RoomSettings{Vars: sea})
	big := bob.create(nil, &testclient.RoomSettings{Vars: sea})
	cy.join(big, "")
	room, _, err = dan.QuickJoin(dan.ctx(), lobbyGameID, sea, nil)
	dan.ok("quick join", err)
	if room != big {
		t.Fatalf("quick joined %d, want the fuller %d over %d", room, big, small)
	}
	// Without filters, any open room the player is not in will do.
	room, _, err = dan.QuickJoin(dan.ctx(), lobbyGameID, nil, nil)
	dan.ok("quick join", err)
	if room == big || room == locked {
		t.Fatalf("quick joined %d", room)
	}
	_, err = dan.Do(dan.ctx(), testclient.Game(lobbyGameID), contract.ClientQuickJoin, map[string]any{"filters": "forest"})
	wantCode(t, err, protocol.CodeBadRequest, "")
}
