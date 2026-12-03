package runtime

import (
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/goforgames/gopherserver/internal/bus"
	"github.com/goforgames/gopherserver/internal/contract"
	"github.com/goforgames/gopherserver/internal/protocol"
)

func TestParseCreate(t *testing.T) {
	for _, tc := range []struct {
		name    string
		body    any
		options any
		want    roomSettings
		bad     bool
	}{
		{name: "null", body: nil, options: nil},
		{name: "not a map", body: "slow", options: "slow"},
		{name: "map without settings", body: map[string]any{"a": true}, options: map[string]any{"a": true}},
		{name: "null settings", body: map[string]any{"room": nil, "a": true}, options: map[string]any{"a": true}},
		{
			name: "settings",
			body: map[string]any{"a": true, "room": map[string]any{
				"capacity": uint64(4), "password": "pw", "vars": map[string]any{"m": "x", "n": nil},
			}},
			options: map[string]any{"a": true},
			want:    roomSettings{capacity: 4, password: "pw", vars: map[string]any{"m": "x"}},
		},
		{name: "settings not a map", body: map[string]any{"room": "big"}, bad: true},
		{name: "capacity 0", body: map[string]any{"room": map[string]any{"capacity": uint64(0)}}, bad: true},
		{name: "negative capacity", body: map[string]any{"room": map[string]any{"capacity": int64(-1)}}, bad: true},
		{name: "long password", body: map[string]any{"room": map[string]any{"password": strings.Repeat("p", 256)}}, bad: true},
		{name: "vars not a map", body: map[string]any{"room": map[string]any{"vars": []any{}}}, bad: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			options, s, err := parseCreate(tc.body)
			if tc.bad {
				if err == nil {
					t.Fatal("accepted")
				}
				return
			}
			if err != nil || !reflect.DeepEqual(options, tc.options) || !reflect.DeepEqual(s, tc.want) {
				t.Fatalf("got %v, %+v, %v; want %v, %+v", options, s, err, tc.options, tc.want)
			}
		})
	}
}

func TestApplyVars(t *testing.T) {
	cur := map[string]any{"a": uint64(1), "b": "x"}
	next, change, err := applyVars(cur, map[string]any{"a": nil, "c": true})
	if err != nil || !reflect.DeepEqual(next, map[string]any{"b": "x", "c": true}) ||
		!reflect.DeepEqual(change, map[string]any{"a": nil, "c": true}) {
		t.Fatalf("got %v, %v, %v", next, change, err)
	}
	if !reflect.DeepEqual(cur, map[string]any{"a": uint64(1), "b": "x"}) {
		t.Fatalf("the set changed to %v", cur)
	}
	if next, _, err := applyVars(map[string]any{"a": true}, map[string]any{"a": nil}); err != nil || next != nil {
		t.Fatalf("emptying got %v, %v", next, err)
	}
	for _, bad := range []any{
		nil, "x",
		map[string]any{"": true},
		map[string]any{strings.Repeat("n", MaxVarNameLen+1): true},
		map[string]any{"big": strings.Repeat("v", MaxVarsBytes)},
	} {
		if _, _, err := applyVars(nil, bad); err == nil {
			t.Errorf("accepted %v", bad)
		}
	}
	many := map[string]any{}
	for i := range MaxVars + 1 {
		many[strings.Repeat("v", i+1)] = true
	}
	if _, _, err := applyVars(nil, many); err == nil {
		t.Error("accepted too many variables")
	}
}

func TestMatches(t *testing.T) {
	vars := map[string]any{"map": "forest", "level": uint64(3)}
	for _, tc := range []struct {
		filters map[string]any
		want    bool
	}{
		{nil, true},
		{map[string]any{"map": "forest"}, true},
		{map[string]any{"map": "forest", "level": uint64(3)}, true},
		{map[string]any{"level": int64(3)}, false}, // another type
		{map[string]any{"map": "sea"}, false},
		{map[string]any{"mode": "ffa"}, false},
		{map[string]any{"mode": nil}, true},
		{map[string]any{"map": nil}, false},
	} {
		if got := matches(vars, tc.filters); got != tc.want {
			t.Errorf("matches(%v) = %v, want %v", tc.filters, got, tc.want)
		}
	}
}

// TestCoreNamesNeverReachGame sends core-reserved names the core does not
// know, as requests and as one-way messages to a room with ticks, and
// checks the game never sees them.
func TestCoreNamesNeverReachGame(t *testing.T) {
	e := startRuntime(t, spawnSpec(socketDir(t), 1, "probe", 20*time.Millisecond))
	ada := e.player(t, "ada")
	room := bus.Room(ada.createRoom(1, nil))
	wantError(t, ada.request(room, "room.echo", nil), protocol.CodeNotFound)
	ada.tell(room, "room.echo", nil)
	for {
		m := ada.next()
		if m.Name == "ticked" {
			continue
		}
		wantError(t, m, protocol.CodeNotFound)
		break
	}
	ada.tell(room, "hop", nil)
	for {
		m := ada.expect("ticked")
		msgs, _ := m.Body.(map[string]any)["messages"].([]any)
		if len(msgs) == 0 {
			continue
		}
		if !reflect.DeepEqual(msgs, []any{"ada:hop"}) {
			t.Fatalf("tick carried %v", msgs)
		}
		break
	}
}

// TestQuickJoinPassesOverClosingRoom offers a quick join to a room that is
// closing, which passes it on so the player lands in a new room.
func TestQuickJoinPassesOverClosingRoom(t *testing.T) {
	e := startRuntime(t, spawnSpec(socketDir(t), 1, "probe", 0))
	ada, bob := e.player(t, "ada"), e.player(t, "bob")
	id := ada.createRoom(1, nil)
	g := e.rt.games[0]
	g.mu.Lock()
	r := g.rooms[id]
	g.mu.Unlock()

	bob.lastID++
	env := bus.Envelope{From: bus.Session("bob"), To: bus.Game(1), Message: protocol.Message{
		Kind: protocol.KindRequest, ID: bob.lastID, Target: protocol.Target{Type: protocol.TargetGame, ID: 1},
		Name: contract.ClientQuickJoin,
	}}
	create, err := quickCreate(map[string]any{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	r.requestClose("asked")
	g.quickJoin(quickJoin{e: env, session: "bob", create: create})

	var reply protocol.Message
	for reply.Kind == 0 {
		m := bob.next()
		if m.ReplyTo == env.Message.ID {
			reply = m
		}
	}
	body, _ := wantReply(t, reply).(map[string]any)
	if got, _ := body["room"].(uint64); got == 0 || got == id {
		t.Fatalf("quick joined %v, want a new room", body)
	}
	ada.expect(contract.ClientRoomClosed)
}

// TestUserVarsLeaveWithTheSession forgets the user variables of a session
// once it ends, and keeps none for a session that has already ended.
func TestUserVarsLeaveWithTheSession(t *testing.T) {
	e := startRuntimeWith(t, func(c *Config) { c.SessionLive = func(s string) bool { return s == "ada" } })
	ada, gone := e.player(t, "ada"), e.player(t, "gone")
	vars := map[string]any{"vars": map[string]any{"rank": uint64(1)}}
	wantReply(t, ada.request(bus.Server, contract.ClientSetUserVars, vars))
	if got := e.rt.userVars("ada"); !reflect.DeepEqual(got, map[string]any{"rank": uint64(1)}) {
		t.Fatalf("user vars %v", got)
	}
	wantReply(t, gone.request(bus.Server, contract.ClientSetUserVars, vars))
	if got := e.rt.userVars("gone"); got != nil {
		t.Fatalf("an ended session kept %v", got)
	}
	e.rt.SessionEnded("ada")
	if got := e.rt.userVars("ada"); got != nil {
		t.Fatalf("user vars after the end %v", got)
	}
}

// TestAdminNeedsToken refuses admin login when no token is configured,
// and refuses a token that is too short.
func TestAdminNeedsToken(t *testing.T) {
	e := startRuntime(t)
	ada := e.player(t, "ada")
	wantError(t, ada.request(bus.Server, contract.ClientAdminLogin, map[string]any{"token": ""}), protocol.CodeForbidden)
	wantError(t, ada.request(bus.Server, contract.ClientAdminBroadcast, map[string]any{"body": "x"}), protocol.CodeForbidden)
	if _, err := New(Config{Bus: bus.NewLocal(), Registry: e.reg, AdminToken: "short"}, nil); err == nil {
		t.Fatal("New accepted a short admin token")
	}
}
