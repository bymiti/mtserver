package runtime

import (
	"fmt"
	"math"
	"reflect"
	"strings"
	"testing"

	"github.com/bymiti/mtserver/internal/bus"
	"github.com/bymiti/mtserver/internal/contract"
	"github.com/bymiti/mtserver/internal/protocol"
	"github.com/bymiti/mtserver/pkg/wire"
)

// wantLimit checks that m is a rate_limited error whose details name the
// limit reason.
func wantLimit(t *testing.T, m protocol.Message, reason string) {
	t.Helper()
	wantError(t, m, protocol.CodeRateLimited)
	e, _ := protocol.ParseError(m)
	if want := map[string]any{"reason": reason}; !reflect.DeepEqual(e.Details, want) {
		t.Fatalf("%v with details %v, want %v", e, e.Details, want)
	}
}

// refusedCreate asks for a room of game, which the limit reason must
// refuse.
func (p *player) refusedCreate(game uint64, reason string) {
	p.t.Helper()
	wantLimit(p.t, p.request(bus.Game(game), contract.ClientCreateRoom, nil), reason)
}

// leave leaves room.
func (p *player) leave(room uint64) {
	p.t.Helper()
	wantReply(p.t, p.request(bus.Room(room), contract.ClientLeaveRoom, nil))
}

// TestRoomLimits reaches each limit on open rooms: a client past one gets
// rate_limited and the limit's name, and a room that closes or a player who
// leaves makes space again.
func TestRoomLimits(t *testing.T) {
	// start runs two probe games as processes, 1 and 2.
	start := func(t *testing.T, configure func(*Config)) *testEnv {
		t.Helper()
		dir := socketDir(t)
		return startRuntimeWith(t, configure, spawnSpec(dir, 1, "one", 0), spawnSpec(dir, 2, "two", 0))
	}

	t.Run("per session", func(t *testing.T) {
		e := start(t, func(c *Config) { c.MaxRoomsPerSession = 2 })
		ada, bob := e.player(t, "ada"), e.player(t, "bob")
		first, second := ada.createRoom(1, nil), ada.createRoom(2, nil)
		ada.refusedCreate(1, refusedMaxRoomsPerSession)
		ada.refusedCreate(2, refusedMaxRoomsPerSession)

		// Other sessions have a limit of their own, and joining has none.
		third := bob.createRoom(1, nil)
		ada.join(bus.Room(third))
		// Now in three rooms, ada has to leave two to create one.
		ada.leave(first)
		ada.refusedCreate(1, refusedMaxRoomsPerSession)
		ada.leave(second)
		ada.createRoom(1, nil)
		ada.refusedCreate(1, refusedMaxRoomsPerSession)
	})

	t.Run("in total", func(t *testing.T) {
		e := start(t, func(c *Config) { c.MaxRooms = 2 })
		ada, bob, cy := e.player(t, "ada"), e.player(t, "bob"), e.player(t, "cy")
		room := ada.createRoom(1, nil)
		bob.createRoom(2, nil)
		cy.refusedCreate(1, refusedMaxRooms)
		cy.refusedCreate(2, refusedMaxRooms)
		cy.join(bus.Room(room)) // joining goes on

		// The game closes the room, which gives its place back.
		wantReply(t, ada.request(bus.Room(room), "close", nil))
		cy.expect(contract.ClientRoomClosed)
		cy.createRoom(2, nil)
		cy.refusedCreate(1, refusedMaxRooms)
	})

	t.Run("of WASM games", func(t *testing.T) {
		module, dir := probeWASM(t), socketDir(t)
		e := startRuntimeWith(t, func(c *Config) { c.MaxWASMRooms, c.MaxRooms = 2, 3 },
			wasmSpec(module, 1, "one", 0), wasmSpec(module, 2, "two", 0), spawnSpec(dir, 3, "process", 0))
		ada := e.player(t, "ada")
		ada.createRoom(1, nil)
		room := ada.createRoom(2, nil)
		ada.refusedCreate(1, refusedMaxRooms)
		ada.refusedCreate(2, refusedMaxRooms)
		ada.createRoom(3, nil)
		ada.refusedCreate(3, refusedMaxRooms) // WASM rooms count in total too

		ada.leave(room) // empty, the room closes after the answer
		eventually(t, "the emptied room to give its place back", func() bool {
			return ada.request(bus.Game(1), contract.ClientCreateRoom, nil).Kind == protocol.KindReply
		})
	})

	t.Run("quick join", func(t *testing.T) {
		e := start(t, func(c *Config) { c.MaxRooms, c.MaxRoomsPerSession = 2, 1 })
		ada, bob, cy := e.player(t, "ada"), e.player(t, "bob"), e.player(t, "cy")
		quick := func(p *player, queue string) protocol.Message {
			t.Helper()
			return p.request(bus.Game(1), contract.ClientQuickJoin, map[string]any{
				"filters": map[string]any{"queue": queue}, "create": map[string]any{},
			})
		}
		ada.createRoom(1, map[string]any{"room": map[string]any{"vars": map[string]any{"queue": "a"}}})
		wantLimit(t, quick(ada, "b"), refusedMaxRoomsPerSession)
		wantReply(t, quick(bob, "b"))
		wantLimit(t, quick(cy, "c"), refusedMaxRooms)
		wantReply(t, quick(cy, "a")) // an open room is joined, not created
	})

	t.Run("creations at once", func(t *testing.T) {
		const total, perSession = 6, 2
		e := start(t, func(c *Config) { c.MaxRooms, c.MaxRoomsPerSession = total, perSession })
		first := e.player(t, "first")
		first.createRoom(1, nil)
		first.createRoom(2, nil) // both games are up, and two places taken

		// race sends tries slow creations from each player, before any is
		// answered, and returns how many created a room. The limit reason
		// must refuse the others.
		race := func(reason string, tries int, players ...*player) (created int) {
			t.Helper()
			ids := make(map[*player][]uint64)
			for i := range tries {
				for j, p := range players {
					id, err := p.publish(bus.Game(uint64(1+(i+j)%2)), protocol.KindRequest, contract.ClientCreateRoom, "slow")
					if err != nil {
						t.Fatal(err)
					}
					ids[p] = append(ids[p], id)
				}
			}
			for _, p := range players {
				for _, id := range ids[p] {
					m := p.answerTo(id)
					if m.Kind == protocol.KindReply {
						created++
						continue
					}
					wantLimit(t, m, reason)
				}
			}
			return created
		}
		if n := race(refusedMaxRoomsPerSession, 5, e.player(t, "ada")); n != perSession {
			t.Fatalf("one session created %d rooms at once, want %d", n, perSession)
		}
		var crowd []*player
		for i := range 5 {
			crowd = append(crowd, e.player(t, fmt.Sprintf("p%d", i)))
		}
		if n := race(refusedMaxRooms, 1, crowd...); n != total-2-perSession {
			t.Fatalf("five sessions created %d rooms at once, want %d", n, total-2-perSession)
		}
		if n := len(e.reg.Rooms()); n != total {
			t.Fatalf("%d rooms are open, want %d", n, total)
		}
	})

	t.Run("creator still joining", func(t *testing.T) {
		e := start(t, func(c *Config) { c.MaxRooms, c.MaxRoomsPerSession = 4, 2 })
		e.player(t, "first").createRoom(1, nil)
		e.player(t, "second").createRoom(2, nil)
		ada := e.player(t, "ada")
		slow, err := ada.publish(bus.Game(1), protocol.KindRequest, contract.ClientQuickJoin,
			map[string]any{"filters": map[string]any{"queue": "new"}, "create": map[string]any{}, "join": "slow"})
		if err != nil {
			t.Fatal(err)
		}
		eventually(t, "the room to open", func() bool { return len(e.reg.Rooms()) == 3 })
		// The room counts once, so one place is left in total and for ada.
		wantReply(t, ada.request(bus.Game(2), contract.ClientCreateRoom, nil))
		wantReply(t, ada.answerTo(slow))
		ada.refusedCreate(2, refusedMaxRooms)
	})

	t.Run("failed creations", func(t *testing.T) {
		e := start(t, func(c *Config) { c.MaxRooms, c.MaxRoomsPerSession = 2, 1 })
		e.player(t, "first").createRoom(1, nil)
		ada := e.player(t, "ada")
		for range 5 {
			// The place is given back just after the answer.
			eventually(t, "the game's refusal", func() bool {
				eb, _ := protocol.ParseError(ada.request(bus.Game(1), contract.ClientCreateRoom, "refuse"))
				return eb.Code == protocol.CodeForbidden
			})
		}
		eventually(t, "a room", func() bool {
			return ada.request(bus.Game(1), contract.ClientCreateRoom, nil).Kind == protocol.KindReply
		})
		e.rt.createMu.Lock()
		defer e.rt.createMu.Unlock()
		if n := len(e.rt.creations); n != 0 {
			t.Fatalf("%d creations still hold a place", n)
		}
	})

	t.Run("WASM room closing for a stalled player", func(t *testing.T) {
		e := startRuntimeWith(t, func(c *Config) { c.MaxWASMRooms = 1 }, wasmSpec(probeWASM(t), 1, "probe", 0))
		// The welcome and the answer fill ada's buffer, so ada never takes
		// the message that the room closed.
		sub, err := e.bus.Subscribe(bus.Session("ada"), 2)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(sub.Close)
		ada := &player{t: t, id: "ada", bus: e.bus, sub: sub}
		g := e.rt.games[0]
		eventually(t, "the module to load", func() bool {
			g.mu.Lock()
			defer g.mu.Unlock()
			return g.current.module != nil
		})
		if _, err := ada.publish(bus.Game(1), protocol.KindRequest, contract.ClientCreateRoom, nil); err != nil {
			t.Fatal(err)
		}
		eventually(t, "ada to stall", func() bool { return len(sub.C()) == 2 })
		rooms := g.sortedRooms()
		if len(rooms) != 1 {
			t.Fatalf("%d rooms are open, want 1", len(rooms))
		}
		ada.tell(bus.Room(rooms[0].id), "close", nil)
		eventually(t, "the room to give its place back", func() bool { return len(g.sortedRooms()) == 0 })
		// Another room may open now, so the memory of this one must be free.
		if !rooms[0].link.(*instance).mod.IsClosed() {
			t.Fatal("the room gave its place back before its instance stopped")
		}
	})

	t.Run("taken over", func(t *testing.T) {
		spec := spawnSpec(socketDir(t), 1, "probe", 0)
		old := startRuntime(t, spec)
		ada := old.player(t, "ada")
		ids := []uint64{ada.createRoom(1, nil), ada.createRoom(1, nil), ada.createRoom(1, nil)}
		h := old.rt.Freeze(t.Context())
		old.stop()

		// The new core allows fewer rooms than it takes over.
		next := adoptRuntimeWith(t, h, old.reg, func(c *Config) { c.MaxRooms, c.MaxRoomsPerSession = 3, 2 }, spec)
		ada = next.player(t, "ada")
		bob := next.player(t, "bob")
		next.run(t)
		for _, id := range ids {
			wantReply(t, ada.request(bus.Room(id), contract.ClientRoomInfo, nil))
		}
		bob.refusedCreate(1, refusedMaxRooms)
		ada.leave(ids[0])
		eventually(t, "a place in total", func() bool { return len(next.reg.Rooms()) == 2 })
		ada.refusedCreate(1, refusedMaxRoomsPerSession)
		bob.createRoom(1, nil)
	})

	t.Run("defaults and off", func(t *testing.T) {
		ada := start(t, nil).player(t, "ada")
		for range DefaultMaxRoomsPerSession {
			ada.createRoom(1, nil)
		}
		ada.refusedCreate(1, refusedMaxRoomsPerSession)

		off := start(t, func(c *Config) { c.MaxRooms, c.MaxWASMRooms, c.MaxRoomsPerSession = -1, -1, -1 })
		if c := off.rt.cfg; c.MaxRooms != math.MaxInt || c.MaxWASMRooms != math.MaxInt {
			t.Fatalf("limits turned off are %d and %d", c.MaxRooms, c.MaxWASMRooms)
		}
		bob := off.player(t, "bob")
		for range DefaultMaxRoomsPerSession + 1 {
			bob.createRoom(1, nil)
		}
	})
}

// TestRoomInfoFitsOneMessage describes rooms whose players all have full
// variable sets, past what one message holds: every player is listed, the
// variables of the last ones are left out, and the reply encodes within the
// frame limit clients have by default.
func TestRoomInfoFitsOneMessage(t *testing.T) {
	// One set full by its values and one by its bytes.
	many, _, err := applyVars(nil, map[string]any{"v": make([]any, MaxVarsValues-2)})
	if err != nil {
		t.Fatal(err)
	}
	// Two bytes for the map, two for the name and three for the string's
	// tag and length.
	long, _, err := applyVars(nil, map[string]any{"v": strings.Repeat("x", MaxVarsBytes-7)})
	if err != nil {
		t.Fatal(err)
	}
	const full = 256 // sets that fit
	for _, tc := range []struct {
		name          string
		vars          map[string]any
		players, with int
	}{
		{"no variables", nil, 1000, 1000},
		{"many values, all fit", many, full, full},
		{"many values", many, full + 1, full},
		{"many bytes, all fit", long, full, full},
		{"many bytes", long, full + 1, full},
		{"many values and players", many, 10_000, full},
		{"many bytes and players", long, 10_000, full},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rt := &Runtime{users: make(map[string]*user)}
			r := &room{g: &game{rt: rt, id: 1}, id: math.MaxUint64, members: make(map[string]struct{}),
				settings: roomSettings{vars: long}}
			for i := range tc.players {
				id := fmt.Sprintf("%022d", i) // as long as a session ID
				r.order = append(r.order, id)
				r.members[id] = struct{}{}
				rt.users[id] = &user{vars: tc.vars}
			}
			info := r.info()
			members := info["members"].([]any)
			if len(members) != tc.players {
				t.Fatalf("%d members, want %d", len(members), tc.players)
			}
			for i, m := range members {
				m := m.(map[string]any)
				if m["player"] != r.order[i] {
					t.Fatalf("member %d is %v, want %s", i, m["player"], r.order[i])
				}
				vars, has := m["vars"]
				if has != (i < tc.with) || has && !reflect.DeepEqual(vars, varsValue(tc.vars)) {
					t.Fatalf("member %d of %d has variables: %v, want them for the first %d", i, tc.players, has, tc.with)
				}
			}
			omitted, has := info["vars_omitted"]
			if want := tc.with < tc.players; has != want || has && omitted != true {
				t.Fatalf("vars_omitted is %v, want it only when some are left out", omitted)
			}
			reply := protocol.Message{Kind: protocol.KindReply, ID: 1, ReplyTo: 1, Target: r.target(), Body: info}
			b, err := reply.Marshal()
			if err != nil || len(b) > wire.DefaultMaxFrame {
				t.Fatalf("the reply takes %d bytes: %v", len(b), err)
			}
		})
	}
}
