package runtime

import (
	"math"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/bymiti/mtserver/internal/bus"
	"github.com/bymiti/mtserver/internal/contract"
	"github.com/bymiti/mtserver/internal/protocol"
	"github.com/bymiti/mtserver/pkg/wire"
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
		{map[string]any{"level": int64(3)}, true}, // the other integer type
		{map[string]any{"level": 3.0}, false},     // a float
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

// TestFiltersMatchAcrossIntegerTypes lists and quick joins rooms with
// filters whose integers have the other type than the variables'.
func TestFiltersMatchAcrossIntegerTypes(t *testing.T) {
	for _, tc := range []struct {
		name      string
		got, want any
		equal     bool
	}{
		{"int and uint", int64(1), uint64(1), true},
		{"another value", int64(1), uint64(2), false},
		{"negative", int64(-1), uint64(math.MaxUint64), false},
		{"past int", int64(math.MinInt64), uint64(1 << 63), false},
		{"int and float", int64(3), 3.0, false},
		{"uint and float", uint64(3), 3.0, false},
		{"float widths", float32(0.5), 0.5, false},
		{"floats", 0.5, 0.5, true},
		{"in an array", []any{int64(1), "a"}, []any{uint64(1), "a"}, true},
		{"longer array", []any{int64(1)}, []any{uint64(1), nil}, false},
		{"in a map", map[string]any{"a": []any{int64(1)}}, map[string]any{"a": []any{uint64(1)}}, true},
		{"another key", map[string]any{"a": int64(1)}, map[string]any{"b": uint64(1)}, false},
		{"null and a missing key", map[string]any{"a": nil}, map[string]any{"b": nil}, false},
		{"float in an array", []any{int64(1)}, []any{1.0}, false},
		{"bytes", []byte("ab"), []byte("ab"), true},
		{"bytes and a string", []byte("ab"), "ab", false},
		{"array and a map", []any{}, map[string]any{}, false},
		{"bools", true, false, false},
	} {
		if got := matches(map[string]any{"v": tc.got}, map[string]any{"v": tc.want}); got != tc.equal {
			t.Errorf("%s: %v matches %v = %v, want %v", tc.name, tc.want, tc.got, got, tc.equal)
		}
		if got := matches(map[string]any{"v": tc.want}, map[string]any{"v": tc.got}); got != tc.equal {
			t.Errorf("%s: %v matches %v = %v, want %v", tc.name, tc.got, tc.want, got, tc.equal)
		}
	}

	e := startRuntime(t, spawnSpec(socketDir(t), 1, "probe", 0))
	ada, bob := e.player(t, "ada"), e.player(t, "bob")
	id := ada.createRoom(1, map[string]any{"room": map[string]any{"vars": map[string]any{"phase": uint64(1)}}})
	filters := map[string]any{"filters": map[string]any{"phase": int64(1)}}
	list, _ := wantReply(t, bob.request(bus.Game(1), contract.ClientListRooms, filters)).(map[string]any)
	if rooms, _ := list["rooms"].([]any); len(rooms) != 1 {
		t.Fatalf("listed %v, want the room", list)
	}
	joined, _ := wantReply(t, bob.request(bus.Game(1), contract.ClientQuickJoin, filters)).(map[string]any)
	if joined["room"] != id {
		t.Fatalf("quick joined %v, want room %d", joined, id)
	}
}

// fullVars returns a variable set at the limits on depth and values.
func fullVars() map[string]any {
	// The rest is the set, the wide array itself, the arrays of the deep
	// value and what the innermost one holds.
	wide := make([]any, MaxVarsValues-MaxVarsDepth-2)
	return map[string]any{"wide": wide, "deep": nested(MaxVarsDepth - 1)}
}

// TestVariableLimits refuses variables past the limits on depth and values,
// for rooms and sessions, and lists a full page of rooms at the limits.
func TestVariableLimits(t *testing.T) {
	full := fullVars()
	if d, n := depthOf(full), countValues(full); d != MaxVarsDepth || n != MaxVarsValues {
		t.Fatalf("the full set has depth %d and %d values, want %d and %d", d, n, MaxVarsDepth, MaxVarsValues)
	}
	tooDeep := map[string]any{"deep": nested(MaxVarsDepth)}
	tooMany := map[string]any{"wide": make([]any, MaxVarsValues-1)}

	// One player fills a page of the room list, past the limit on its rooms.
	e := startRuntimeWith(t, func(c *Config) { c.MaxRoomsPerSession = -1 }, spawnSpec(socketDir(t), 1, "probe", 0))
	ada := e.player(t, "ada")
	room := bus.Room(ada.createRoom(1, nil))
	for _, vars := range []map[string]any{tooDeep, tooMany} {
		change := map[string]any{"vars": vars}
		wantError(t, ada.request(bus.Game(1), contract.ClientCreateRoom, map[string]any{"room": change}), protocol.CodeBadRequest)
		wantError(t, ada.request(room, contract.ClientSetRoomVars, change), protocol.CodeBadRequest)
		wantError(t, ada.request(bus.Server, contract.ClientSetUserVars, change), protocol.CodeBadRequest)
	}
	// Changes that are fine alone must not add up to a set past the limit.
	half := map[string]any{"a": make([]any, MaxVarsValues/2)}
	wantReply(t, ada.request(bus.Server, contract.ClientSetUserVars, map[string]any{"vars": half}))
	wantError(t, ada.request(bus.Server, contract.ClientSetUserVars,
		map[string]any{"vars": map[string]any{"b": half["a"]}}), protocol.CodeBadRequest)
	if got := e.rt.userVars("ada"); !reflect.DeepEqual(got, half) {
		t.Fatalf("a refused change left %v", got)
	}

	options := map[string]any{"room": map[string]any{"vars": full}}
	for range MaxListLimit {
		ada.createRoom(1, options)
	}
	reply := ada.request(bus.Game(1), contract.ClientListRooms, map[string]any{
		"limit": uint64(MaxListLimit), "filters": map[string]any{"deep": full["deep"]},
	})
	list, _ := wantReply(t, reply).(map[string]any)
	if rooms, _ := list["rooms"].([]any); len(rooms) != MaxListLimit {
		t.Fatalf("listed %d rooms, want %d", len(rooms), MaxListLimit)
	}
	// The test's bus carries values as they are; a client gets them encoded.
	reply.ID = 1
	if payload, err := reply.Marshal(); err != nil || len(payload) > wire.DefaultMaxFrame {
		t.Fatalf("a full page takes %d bytes, %v", len(payload), err)
	}
}

// TestRelayBodyLimit refuses private and room messages with a body over
// MaxRelayBody or too deep to relay, and delivers one at the limit.
func TestRelayBodyLimit(t *testing.T) {
	e := startRuntime(t, spawnSpec(socketDir(t), 1, "probe", 0))
	ada, bob := e.player(t, "ada"), e.player(t, "bob")
	room := bus.Room(ada.createRoom(1, nil))
	bob.join(room)

	// A string of this length takes one tag and two length bytes more.
	largest := strings.Repeat("x", MaxRelayBody-3)
	if b, err := wire.Marshal(largest); err != nil || len(b) != MaxRelayBody {
		t.Fatalf("the largest body takes %d bytes, %v", len(b), err)
	}
	private := func(body any) map[string]any { return map[string]any{"to": "bob", "body": body} }
	for _, body := range []any{largest + "x", nested(wire.MaxDepth)} {
		wantError(t, ada.request(bus.Server, contract.ClientUserMessage, private(body)), protocol.CodeBadRequest)
		wantError(t, ada.request(room, contract.ClientRoomMessage, body), protocol.CodeBadRequest)
		ada.tell(room, contract.ClientRoomMessage, body)
		wantError(t, ada.next(), protocol.CodeBadRequest)
	}
	bob.quiet(50 * time.Millisecond)

	for _, body := range []any{largest, nested(wire.MaxDepth - 1)} {
		want := map[string]any{"player": "ada", "body": body}
		wantReply(t, ada.request(bus.Server, contract.ClientUserMessage, private(body)))
		wantReply(t, ada.request(room, contract.ClientRoomMessage, body))
		for _, name := range []string{contract.ClientUserMessage, contract.ClientRoomMessage} {
			m := bob.expect(name)
			if !reflect.DeepEqual(m.Body, want) {
				t.Fatalf("%s arrived changed", name)
			}
			m.ID = 1
			if _, err := m.Marshal(); err != nil {
				t.Fatalf("%s does not encode for the client: %v", name, err)
			}
		}
		ada.expect(contract.ClientRoomMessage)
	}
}

// TestReservedMessageNames refuses messages a game sends its players under
// the core's names or invalid ones, in the SDK and in the core itself.
func TestReservedMessageNames(t *testing.T) {
	refused := []string{"", "room.closed", "room.x", "user.vars.changed", "user.x",
		strings.Repeat("n", protocol.MaxNameLen+1)}
	bothKinds(t, func(t *testing.T, spec specFunc) {
		e := startRuntime(t, spec(1, "probe", 0))
		ada := e.player(t, "ada")
		id := ada.createRoom(1, nil)
		for _, ask := range []string{"send named", "broadcast named"} {
			for _, name := range refused {
				wantError(t, ada.request(bus.Room(id), ask, name), protocol.CodeBadRequest)
			}
			wantReply(t, ada.request(bus.Room(id), ask, "admin.x"))
			ada.expect("admin.x")
		}

		// A game without the SDK reaches the core's own check.
		g := e.rt.games[0]
		g.mu.Lock()
		r := g.rooms[id]
		g.mu.Unlock()
		for _, call := range []string{contract.Send, contract.Broadcast} {
			for _, name := range append(refused, "bad\xff") {
				_, eb := g.hostCall(r, protocol.Message{Kind: protocol.KindRequest, Target: roomTarget(id), Name: call,
					Body: map[string]any{"player": "ada", "name": name, "body": nil}})
				if eb == nil || eb.Code != protocol.CodeBadRequest {
					t.Fatalf("%s of %q: %v, want bad_request", call, name, eb)
				}
			}
		}
		ada.quiet(50 * time.Millisecond)
	})
}

// TestFilterLimits sends filter maps past the limits of a variable set. Each
// is refused, since comparing it with every room would keep the game's
// address busy for everyone else.
func TestFilterLimits(t *testing.T) {
	e := startRuntime(t, spawnSpec(socketDir(t), 1, "probe", 0))
	ada := e.player(t, "ada")
	names := func(n int) map[string]any {
		m := make(map[string]any, n)
		for i := range n {
			m["v"+strconv.Itoa(i)] = nil
		}
		return m
	}
	for _, name := range []string{contract.ClientListRooms, contract.ClientQuickJoin} {
		for what, filters := range map[string]any{
			"too many names": names(MaxVars + 1),
			"too large":      map[string]any{"v": strings.Repeat("x", MaxVarsBytes)},
			"a long name":    map[string]any{strings.Repeat("x", MaxVarsBytes): nil},
		} {
			t.Run(name+" "+what, func(t *testing.T) {
				wantError(t, ada.request(bus.Game(1), name, map[string]any{"filters": filters}), protocol.CodeBadRequest)
			})
		}
	}
	wantReply(t, ada.request(bus.Game(1), contract.ClientListRooms, map[string]any{"filters": names(MaxVars)}))
}
