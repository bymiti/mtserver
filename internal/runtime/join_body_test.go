package runtime

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/bymiti/mtserver/internal/bus"
	"github.com/bymiti/mtserver/internal/contract"
	"github.com/bymiti/mtserver/internal/protocol"
	"github.com/bymiti/mtserver/internal/runtime/internal/probe"
	"github.com/bymiti/mtserver/pkg/wire"
)

// TestJoinBody checks what the game gets as the body of player.joined for
// every way into a room.
func TestJoinBody(t *testing.T) {
	bothKinds(t, func(t *testing.T, spec specFunc) {
		e := startRuntime(t, spec(1, "probe", 0))
		e.player(t, "first").createRoom(1, nil) // the game is up
		joinedWith := func(t *testing.T, p *player, room bus.Address, want any) {
			t.Helper()
			if got := wantReply(t, p.request(room, "joined with", nil)); !reflect.DeepEqual(got, want) {
				t.Fatalf("%s joined with %#v, want %#v", p.id, got, want)
			}
		}
		rooms := func() int { return len(e.reg.Rooms()) }

		t.Run("join", func(t *testing.T) {
			host := e.player(t, "join-host")
			room := bus.Room(host.createRoom(1, nil))
			for i, tc := range []struct{ body, want any }{
				{nil, nil},
				{"ticket", "ticket"},
				{[]any{uint64(1)}, []any{uint64(1)}},
				{map[string]any{"name": "bob"}, map[string]any{"name": "bob"}},
				{map[string]any{}, map[string]any{}},
			} {
				guest := e.player(t, "join-guest-"+string(rune('a'+i)))
				wantReply(t, guest.request(room, contract.ClientJoinRoom, tc.body))
				joinedWith(t, guest, room, tc.want)
				wantReply(t, guest.request(room, contract.ClientLeaveRoom, nil))
				host.expect("left")
			}
		})

		t.Run("password removed", func(t *testing.T) {
			host, guest := e.player(t, "pw-host"), e.player(t, "pw-guest")
			room := bus.Room(host.createRoom(1, map[string]any{"room": map[string]any{"password": "sesame"}}))
			// The bus hands the runtime this very map, which stays whole.
			body := map[string]any{"password": "sesame", "name": "bob"}
			wantReply(t, guest.request(room, contract.ClientJoinRoom, body))
			joinedWith(t, guest, room, map[string]any{"name": "bob"})
			if body["password"] != "sesame" {
				t.Fatalf("the client's message changed to %v", body)
			}
		})

		t.Run("create", func(t *testing.T) {
			ada := e.player(t, "create-ada")
			room := bus.Room(ada.createRoom(1, map[string]any{
				"mode": "ffa", "room": map[string]any{"capacity": uint64(2), "password": "pw"},
			}))
			joinedWith(t, ada, room, map[string]any{"mode": "ffa"})
			bob := e.player(t, "create-bob")
			joinedWith(t, bob, bus.Room(bob.createRoom(1, nil)), nil)
		})

		t.Run("quick join", func(t *testing.T) {
			for name, tc := range map[string]struct{ join, want any }{
				"with a body": {map[string]any{"name": "ada"}, map[string]any{"name": "ada"}},
				"without one": {nil, nil},
			} {
				t.Run(name, func(t *testing.T) {
					id := strings.ReplaceAll(name, " ", "-")
					args := map[string]any{
						"filters": map[string]any{"queue": id},
						"create":  map[string]any{"mode": "ffa"},
					}
					if tc.join != nil {
						args[contract.QuickJoinBody] = tc.join
					}
					maker, finder := e.player(t, id+"-maker"), e.player(t, id+"-finder")
					made, _ := wantReply(t, maker.request(bus.Game(1), contract.ClientQuickJoin, args)).(map[string]any)
					found, _ := wantReply(t, finder.request(bus.Game(1), contract.ClientQuickJoin, args)).(map[string]any)
					if made["room"] != found["room"] {
						t.Fatalf("created %v, then joined %v; want the same room", made, found)
					}
					roomID, _ := made["room"].(uint64)
					joinedWith(t, maker, bus.Room(roomID), tc.want)
					joinedWith(t, finder, bus.Room(roomID), tc.want)
				})
			}
		})

		t.Run("too large", func(t *testing.T) {
			host, guest := e.player(t, "big-host"), e.player(t, "big-guest")
			filters := map[string]any{"queue": "big"}
			room := bus.Room(host.createRoom(1, map[string]any{"room": map[string]any{"vars": filters}}))
			big := strings.Repeat("x", wire.DefaultMaxFrame-16)
			deep := nested(wire.MaxDepth)
			before := rooms()
			for _, body := range []any{big, deep} {
				wantError(t, guest.request(room, contract.ClientJoinRoom, body), protocol.CodeBadRequest)
				wantError(t, guest.request(bus.Game(1), contract.ClientQuickJoin,
					map[string]any{"filters": filters, "join": body}), protocol.CodeBadRequest)
				wantError(t, guest.request(bus.Game(1), contract.ClientQuickJoin,
					map[string]any{"filters": map[string]any{"queue": "none"}, "create": map[string]any{}, "join": body}),
					protocol.CodeBadRequest)
			}
			eventually(t, "the rooms of refused creators to close", func() bool { return rooms() == before })
			// The room and the game are unharmed.
			guest.join(room)
			joinedWith(t, guest, room, nil)
		})
	})
}

// slowGame starts a process game that has less time to answer than its slow
// answers take.
func slowGame(t *testing.T) *testEnv {
	t.Helper()
	return startRuntimeWith(t, func(c *Config) { c.CallTimeout = probe.SlowAnswer * 3 / 5 },
		spawnSpec(socketDir(t), 1, "probe", 0))
}

// TestTimedOutCreateLeavesNoRoom lets a room creation time out: the game,
// which opens the room after all, closes it again.
func TestTimedOutCreateLeavesNoRoom(t *testing.T) {
	e := slowGame(t)
	ada := e.player(t, "ada")
	open := ada.createRoom(1, nil)
	wantError(t, ada.request(bus.Game(1), contract.ClientCreateRoom, "slow"), protocol.CodeInternal)

	g := e.rt.games[0]
	g.mu.Lock()
	conn := g.current.conn
	g.mu.Unlock()
	// The game answers room.sync for a room it has, and not_found for any
	// other.
	hasRoom := func(id uint64) bool {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		_, err := conn.call(ctx, roomTarget(id), contract.RoomSync, nil)
		var eb protocol.ErrorBody
		if err != nil && (!errors.As(err, &eb) || eb.Code != protocol.CodeNotFound) {
			return true // still busy with the room
		}
		return err == nil
	}
	if !hasRoom(open) {
		t.Fatal("the game does not have the open room")
	}
	lost := open + 1
	eventually(t, "the game to close the room whose creation timed out", func() bool { return !hasRoom(lost) })
	// The lost room did have that ID: the next one follows it.
	if next := e.player(t, "bob").createRoom(1, nil); next != lost+1 {
		t.Fatalf("the next room is %d, want %d", next, lost+1)
	}
}

// TestTimedOutJoinLeavesNoPlayer lets joins time out: the game, which lets
// each player in after all, takes it out again, so its two seats stay free
// for players who are in the room.
func TestTimedOutJoinLeavesNoPlayer(t *testing.T) {
	e := slowGame(t)
	ada, bob, cy := e.player(t, "ada"), e.player(t, "bob"), e.player(t, "cy")
	id := ada.createRoom(1, nil)
	room := bus.Room(id)
	wantError(t, bob.request(room, contract.ClientJoinRoom, "slow"), protocol.CodeInternal)
	if left := ada.expect("left"); left.Body != "bob" {
		t.Fatalf("%v left, want bob", left.Body)
	}
	// The same through a quick join, which finds this room.
	wantError(t, bob.request(bus.Game(1), contract.ClientQuickJoin, map[string]any{"join": "slow"}), protocol.CodeInternal)
	if left := ada.expect("left"); left.Body != "bob" {
		t.Fatalf("%v left, want bob", left.Body)
	}
	if got := wantReply(t, cy.request(room, contract.ClientJoinRoom, nil)); !reflect.DeepEqual(got, map[string]any{"seat": uint64(2)}) {
		t.Fatalf("cy got %v, want seat 2", got)
	}

	// A creator whose join times out leaves no room behind either.
	wantError(t, bob.request(bus.Game(1), contract.ClientQuickJoin,
		map[string]any{"filters": map[string]any{"q": true}, "create": map[string]any{}, "join": "slow"}), protocol.CodeInternal)
	eventually(t, "the creator's room to close", func() bool { return len(e.reg.Rooms()) == 1 })
}
