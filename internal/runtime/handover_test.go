package runtime

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"reflect"
	"runtime"
	"slices"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/bymiti/mtserver/internal/bus"
	"github.com/bymiti/mtserver/internal/contract"
	"github.com/bymiti/mtserver/internal/protocol"
	"github.com/bymiti/mtserver/internal/registry"
	"github.com/bymiti/mtserver/pkg/wire"
)

// adoptRuntime returns a runtime on a bus of its own that takes over from
// the handover h when it runs. reg stands in for the room directory the
// cores share, which keeps room IDs unique.
func adoptRuntime(t *testing.T, h *Handover, reg *registry.Registry, specs ...Spec) *testEnv {
	t.Helper()
	return adoptRuntimeWith(t, h, reg, nil, specs...)
}

// adoptRuntimeWith is adoptRuntime with a config configure may change.
func adoptRuntimeWith(t *testing.T, h *Handover, reg *registry.Registry, configure func(*Config), specs ...Spec) *testEnv {
	t.Helper()
	b := bus.NewLocal()
	cfg := Config{
		Bus: b, Registry: reg,
		Logger:          slog.New(slog.NewTextHandler(io.Discard, nil)),
		CallTimeout:     5 * time.Second,
		RestartDelay:    50 * time.Millisecond,
		MaxRestartDelay: 200 * time.Millisecond,
		StopTimeout:     2 * time.Second,
		WASMCache:       testWASMCache,
	}
	if configure != nil {
		configure(&cfg)
	}
	rt, err := New(cfg, specs)
	if err != nil {
		t.Fatal(err)
	}
	e := &testEnv{rt: rt, bus: b, reg: reg}
	// The players subscribe before the rooms come back, as the gateway
	// restores their sessions first.
	return e.adopting(t, h)
}

func (e *testEnv) adopting(t *testing.T, h *Handover) *testEnv {
	t.Helper()
	e.pending = h
	return e
}

// run adopts the pending handover and runs the runtime.
func (e *testEnv) run(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := e.rt.Adopt(ctx, e.pending); err != nil {
		t.Fatalf("Adopt: %v", err)
	}
	runCtx, stop := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		e.rt.Run(runCtx)
		close(done)
	}()
	e.stop = sync.OnceFunc(func() {
		stop()
		<-done
	})
	t.Cleanup(e.stop)
}

// overTheWire returns h as the next core reads it.
func overTheWire(t *testing.T, h *Handover) *Handover {
	t.Helper()
	b, err := wire.Marshal(h.Value())
	if err != nil {
		t.Fatalf("encoding the handover: %v", err)
	}
	v, err := wire.Unmarshal(b)
	if err != nil {
		t.Fatalf("decoding the handover: %v", err)
	}
	if h, err = HandoverFromValue(v); err != nil {
		t.Fatal(err)
	}
	return h
}

// TestHandover freezes a runtime in the middle of a match on a game
// process and lets a second runtime, on a bus of its own as another core
// would have, take over: the process keeps running, and the room carries
// on with its players in order, its variables, a pending timer and the
// players' user variables.
func TestHandover(t *testing.T) {
	dir := socketDir(t)
	spec := spawnSpec(dir, 1, "probe", 0)
	old := startRuntime(t, spec)
	ada, bob := old.player(t, "ada"), old.player(t, "bob")

	id := ada.createRoom(1, nil)
	room := bus.Room(id)
	bob.join(room)
	pid := wantReply(t, ada.request(room, "pid", nil))
	wantReply(t, ada.request(bus.Server, contract.ClientSetUserVars, map[string]any{"vars": map[string]any{"rank": uint64(7)}}))
	bob.expect(contract.ClientUserVarsChanged)
	wantReply(t, ada.request(room, contract.ClientSetRoomVars, map[string]any{"vars": map[string]any{"map": "dune"}}))
	bob.expect(contract.ClientRoomVarsChanged)
	timer := wantReply(t, ada.request(room, "timer", map[string]any{"ms": uint64(600)})).(map[string]any)["timer"]
	// A message already sent is handled before the freeze.
	ada.tell(room, "say", "before")

	h := old.rt.Freeze(context.Background())
	if said := bob.expect("said"); !reflect.DeepEqual(said.Body, map[string]any{"player": "ada", "body": "before"}) {
		t.Fatalf("said %v", said.Body)
	}
	old.stop()
	if err := syscall.Kill(int(pid.(uint64)), 0); err != nil {
		t.Fatalf("the game process stopped with the old runtime: %v", err)
	}

	next := adoptRuntime(t, overTheWire(t, h), old.reg, spec)
	ada, bob = next.player(t, "ada"), next.player(t, "bob")
	next.run(t)

	if got, ok := next.reg.Get(id); !ok || got.Players != 2 {
		t.Fatalf("registry has %+v, %v", got, ok)
	}
	for _, p := range []*player{ada, bob} {
		fired := p.expect("fired")
		if want := map[string]any{"timer": timer, "name": "t"}; !reflect.DeepEqual(fired.Body, want) {
			t.Fatalf("fired %v, want %v", fired.Body, want)
		}
	}
	if got := wantReply(t, bob.request(room, "pid", nil)); got != pid {
		t.Fatalf("the room runs in process %v, want %v", got, pid)
	}
	info := wantReply(t, bob.request(room, contract.ClientRoomInfo, nil)).(map[string]any)
	wantMembers := []any{
		map[string]any{"player": "ada", "vars": map[string]any{"rank": uint64(7)}},
		map[string]any{"player": "bob", "vars": map[string]any{}},
	}
	if info["owner"] != "ada" || !reflect.DeepEqual(info["vars"], map[string]any{"map": "dune"}) ||
		!reflect.DeepEqual(info["members"], wantMembers) {
		t.Fatalf("room info %v", info)
	}
	if got := wantReply(t, ada.request(room, "timer", map[string]any{"ms": uint64(10)})).(map[string]any)["timer"]; got != timer.(uint64)+1 {
		t.Fatalf("next timer %v after %v", got, timer)
	}
	ada.expect("fired")
	bob.expect("fired")

	// The game takes new rooms on the same process.
	cy := next.player(t, "cy")
	fresh := cy.createRoom(1, nil)
	if got := wantReply(t, cy.request(bus.Room(fresh), "pid", nil)); got != pid {
		t.Fatalf("a new room runs in process %v, want %v", got, pid)
	}

	// The runtime that took over stops the process it adopted.
	next.stop()
	eventually(t, "the adopted process to stop", func() bool {
		return errors.Is(syscall.Kill(int(pid.(uint64)), 0), syscall.ESRCH)
	})
}

// TestHandoverDropsEndedSessions hands over rooms whose players include
// sessions that ended while the old runtime froze, so the new core did
// not take them back: they leave their rooms through the usual path, the
// game told and the owner passed on, and a room left with no one closes.
func TestHandoverDropsEndedSessions(t *testing.T) {
	dir := socketDir(t)
	spec := spawnSpec(dir, 1, "probe", 0)
	old := startRuntime(t, spec)
	ada, bob, cy := old.player(t, "ada"), old.player(t, "bob"), old.player(t, "cy")

	shared := bob.createRoom(1, nil)
	ada.join(bus.Room(shared))
	wantReply(t, bob.request(bus.Server, contract.ClientSetUserVars, map[string]any{"vars": map[string]any{"rank": uint64(3)}}))
	ada.expect(contract.ClientUserVarsChanged)
	alone := cy.createRoom(1, nil)

	h := old.rt.Freeze(context.Background())
	old.stop()

	ended := map[string]bool{"bob": true, "cy": true}
	next := adoptRuntimeWith(t, h, old.reg, func(c *Config) {
		c.SessionLive = func(s string) bool { return !ended[s] }
	}, spec)
	ada = next.player(t, "ada")
	next.run(t)

	if left := ada.expect("left"); left.Body != "bob" {
		t.Fatalf("left %v, want bob", left.Body)
	}
	info := wantReply(t, ada.request(bus.Room(shared), contract.ClientRoomInfo, nil)).(map[string]any)
	wantMembers := []any{map[string]any{"player": "ada", "vars": map[string]any{}}}
	if info["owner"] != "ada" || !reflect.DeepEqual(info["members"], wantMembers) {
		t.Fatalf("room info %v", info)
	}
	if got, ok := next.reg.Get(shared); !ok || got.Players != 1 {
		t.Fatalf("registry has %+v, %v", got, ok)
	}
	eventually(t, "the room left empty to close", func() bool {
		_, ok := next.reg.Get(alone)
		return !ok
	})
	next.rt.mu.Lock()
	users := len(next.rt.users)
	_, kept := next.rt.users["bob"]
	next.rt.mu.Unlock()
	if kept {
		t.Fatalf("the ended session's user variables were taken over (%d users)", users)
	}
}

// byID returns the rooms by their ID, in the form their encoding keeps:
// times in milliseconds, and no difference between empty and nil.
func byID(rooms []roomState) map[uint64]roomState {
	out := make(map[uint64]roomState, len(rooms))
	for _, r := range rooms {
		r.timers = slices.Clone(r.timers)
		for i := range r.timers {
			r.timers[i].remains = r.timers[i].remains.Truncate(time.Millisecond)
		}
		if len(r.waiting) == 0 {
			r.waiting = nil
		}
		out[r.id] = r
	}
	return out
}

// sameRooms checks that got holds the rooms of want. The timers of got may
// have less time left.
func sameRooms(t *testing.T, got, want map[uint64]roomState) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%d rooms, want %d", len(got), len(want))
	}
	for id, w := range want {
		g := got[id]
		for i := range min(len(g.timers), len(w.timers)) {
			if left := g.timers[i].remains; left <= 0 || left > w.timers[i].remains {
				t.Fatalf("room %d: a timer has %v left of %v", id, left, w.timers[i].remains)
			}
			g.timers[i].remains = w.timers[i].remains
		}
		if !reflect.DeepEqual(g, w) {
			t.Fatalf("room %d: %.500v, want %.500v", id, fmt.Sprint(g), fmt.Sprint(w))
		}
	}
}

// TestHandoverCarries hands over a busy core whose clients went to every
// limit: 10,000 rooms of two players and a timer, room and user variables
// as deep and as large as accepted, and a room with all the messages one
// tick can carry waiting. Everything comes through the encoding and is
// taken over. A room and a user that do not encode are lost alone, and the
// players of that room hear that it closed.
func TestHandoverCarries(t *testing.T) {
	const (
		rooms    = 10_000
		sessions = 40
	)
	dir := socketDir(t)
	spec := spawnSpec(dir, 1, "probe", time.Hour) // no tick comes while the test runs
	old := startRuntimeWith(t, func(c *Config) { c.MaxRooms, c.MaxRoomsPerSession = -1, -1 }, spec)
	vars := fullVars()

	players := make([]*player, sessions)
	for i := range players {
		players[i] = old.player(t, fmt.Sprintf("s%d", i))
		wantReply(t, players[i].request(bus.Server, contract.ClientSetUserVars, map[string]any{"vars": vars}))
	}
	busy := players[0].createRoom(1, map[string]any{"room": map[string]any{"vars": vars, "capacity": uint64(9), "password": "pw"}})
	for full := false; !full; {
		players[0].tell(bus.Room(busy), "fill", make([]any, 4000))
		// The answer to a request says the message before it was handled.
		wantReply(t, players[0].request(bus.Room(busy), "echo", nil))
		if len(players[0].queue) > 0 {
			wantError(t, players[0].next(), protocol.CodeRateLimited)
			full = true
		}
	}

	var wg sync.WaitGroup
	errs := make(chan error, sessions)
	for i := 0; i < sessions; i += 2 {
		a, b := players[i], players[i+1]
		wg.Go(func() {
			ask := func(p *player, to bus.Address, name string, body any) any {
				m, err := p.tryRequest(to, name, body)
				if err == nil && m.Kind != protocol.KindReply {
					err = fmt.Errorf("%s: %v", name, m.Body)
				}
				if err != nil {
					errs <- err
					runtime.Goexit()
				}
				return m.Body
			}
			options := map[string]any{"room": map[string]any{"vars": vars}}
			for range rooms / (sessions / 2) {
				created := ask(a, bus.Game(1), contract.ClientCreateRoom, options).(map[string]any)
				room := bus.Room(created["room"].(uint64))
				ask(b, room, contract.ClientJoinRoom, nil)
				ask(a, room, "timer", map[string]any{"ms": uint64(time.Hour.Milliseconds())})
			}
		})
	}
	wg.Wait()
	select {
	case err := <-errs:
		t.Fatal(err)
	default:
	}

	h := old.rt.Freeze(context.Background())
	old.stop()
	want := byID(h.games[0].rooms)
	if len(want) != rooms+1 {
		t.Fatalf("froze %d rooms, want %d", len(want), rooms+1)
	}
	if n := countValues(want[busy].waiting); n < wire.MaxValues-5000 {
		t.Fatalf("only %d values wait for the tick", n)
	}
	// Neither of these can come from a client; they stand for a defect.
	unsendable := map[string]any{"bad": make(chan int)}
	bad := &h.games[0].rooms[0]
	if bad.id == busy {
		bad = &h.games[0].rooms[1]
	}
	bad.settings.vars = unsendable
	delete(want, bad.id)
	h.users["broken"] = &user{vars: unsendable}

	got := overTheWire(t, h)
	sameRooms(t, byID(got.games[0].rooms), want)
	if lost := []lostRoom{{id: bad.id, members: bad.members}}; !reflect.DeepEqual(got.games[0].lost, lost) {
		t.Fatalf("lost %v, want %v", got.games[0].lost, lost)
	}
	if len(got.users) != sessions || got.users["broken"] != nil {
		t.Fatalf("%d users handed over, want %d", len(got.users), sessions)
	}
	for id, u := range got.users {
		if !reflect.DeepEqual(u.vars, vars) {
			t.Fatalf("user %s has %v", id, u.vars)
		}
	}

	next := adoptRuntime(t, got, old.reg, spec)
	first, second := next.player(t, bad.members[0]), next.player(t, bad.members[1])
	next.run(t)
	for _, p := range []*player{first, second} {
		closed := p.expect(contract.ClientRoomClosed)
		if !reflect.DeepEqual(closed.Body, map[string]any{"reason": contract.ReasonGameLost}) || closed.Target.ID != bad.id {
			t.Fatalf("room %d closed: %v, want room %d lost", closed.Target.ID, closed.Body, bad.id)
		}
	}
	// What the next core then hands over is what it took over.
	again := next.rt.Freeze(context.Background())
	pid := again.games[0].versions[0].pid
	t.Cleanup(func() { _ = syscall.Kill(pid, syscall.SIGKILL) })
	sameRooms(t, byID(again.games[0].rooms), want)
	next.stop()
}

// TestHandoverRecords checks the packing of records and that a damaged
// packing is refused.
func TestHandoverRecords(t *testing.T) {
	records := [][]byte{[]byte("a"), {}, bytes.Repeat([]byte{0xff}, 300)}
	b := PackRecords(records)
	got, err := UnpackRecords(b)
	if err != nil || !slices.EqualFunc(got, records, bytes.Equal) {
		t.Fatalf("unpacked %v, %v", got, err)
	}
	if got, err := UnpackRecords(PackRecords(nil)); err != nil || len(got) != 0 {
		t.Fatalf("unpacked %v, %v from nothing", got, err)
	}
	for _, bad := range [][]byte{b[:len(b)-1], {5, 'a'}, {0x80}, bytes.Repeat([]byte{0xff}, 9)} {
		if got, err := UnpackRecords(bad); err == nil {
			t.Errorf("unpacked %v from %.10x", got, bad)
		}
	}
}

// ask sends request name to room without waiting for the answer.
func (p *player) ask(room bus.Address, name string, body any) uint64 {
	p.t.Helper()
	id, err := p.publish(room, protocol.KindRequest, name, body)
	if err != nil {
		p.t.Fatal(err)
	}
	return id
}

// wantUnanswered checks that the player is told that the game answered none
// of the requests in ids, in order, and then that the room was lost.
func (p *player) wantUnanswered(ids []uint64) {
	p.t.Helper()
	for _, id := range ids {
		m := p.next()
		e, err := protocol.ParseError(m)
		if err != nil || m.ReplyTo != id || e.Code != protocol.CodeInternal || e.Text != silentText {
			p.t.Fatalf("request %d got %s to %d: %v", id, m.Kind, m.ReplyTo, m.Body)
		}
	}
	if closed := p.expect(contract.ClientRoomClosed); !reflect.DeepEqual(closed.Body, map[string]any{"reason": contract.ReasonGameLost}) {
		p.t.Fatalf("room closed: %v", closed.Body)
	}
}

// TestFreezeEndsOnABudget freezes a runtime while the process of one of
// its two games hangs with 20 requests waiting. The freeze ends when its
// time runs out, or once a call has timed out when that comes first. The
// clients get their answers, the hung room is lost and its process stopped,
// and the next runtime starts that game afresh, while the other game's
// room carries on in its process.
func TestFreezeEndsOnABudget(t *testing.T) {
	for _, tc := range []struct {
		name                string
		callTimeout, budget time.Duration
		atMost              time.Duration
	}{
		{"out of time", 30 * time.Second, time.Second, 8 * time.Second},
		{"after one call", 500 * time.Millisecond, time.Minute, 8 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := socketDir(t)
			healthy, hung := spawnSpec(dir, 1, "healthy", 0), spawnSpec(dir, 2, "hung", 0)
			old := startRuntimeWith(t, func(c *Config) { c.CallTimeout = tc.callTimeout }, healthy, hung)
			ada, bob, cy := old.player(t, "ada"), old.player(t, "bob"), old.player(t, "cy")
			good := bus.Room(ada.createRoom(1, nil))
			bob.join(good)
			goodPID := wantReply(t, ada.request(good, "pid", nil)).(uint64)
			stuck := bus.Room(cy.createRoom(2, nil))
			stuckPID := int(wantReply(t, cy.request(stuck, "pid", nil)).(uint64))
			t.Cleanup(func() {
				_ = syscall.Kill(stuckPID, syscall.SIGKILL)
				_ = syscall.Kill(int(goodPID), syscall.SIGKILL)
			})
			if err := syscall.Kill(stuckPID, syscall.SIGSTOP); err != nil {
				t.Fatal(err)
			}
			ids := make([]uint64, 20)
			for i := range ids {
				ids[i] = cy.ask(stuck, "echo", nil)
			}

			ctx, cancel := context.WithTimeout(context.Background(), tc.budget)
			defer cancel()
			start := time.Now()
			h := old.rt.Freeze(ctx)
			if took := time.Since(start); took > tc.atMost {
				t.Fatalf("Freeze took %v", took)
			}
			cy.wantUnanswered(ids)
			if err := syscall.Kill(stuckPID, 0); !errors.Is(err, syscall.ESRCH) {
				t.Fatalf("the hung process still runs: %v", err)
			}
			old.stop()
			if pid := h.games[1].versions[0].pid; pid != 0 || len(h.games[1].rooms) != 0 {
				t.Fatalf("the hung game was handed over with process %d and rooms %v", pid, h.games[1].rooms)
			}

			next := adoptRuntime(t, overTheWire(t, h), old.reg, healthy, hung)
			ada, bob, cy = next.player(t, "ada"), next.player(t, "bob"), next.player(t, "cy")
			next.run(t)
			if got := wantReply(t, bob.request(good, "pid", nil)); got != goodPID {
				t.Fatalf("the healthy room runs in process %v, want %v", got, goodPID)
			}
			ada.tell(good, "say", "still here")
			bob.expect("said")
			fresh := bus.Room(cy.createRoom(2, nil))
			if got := wantReply(t, cy.request(fresh, "pid", nil)); got == uint64(stuckPID) {
				t.Fatalf("a new room runs in the stopped process %v", got)
			}
		})
	}
}

// TestFreezeKeepsTheOtherRooms freezes a game one of whose rooms hangs
// until the freeze runs out of time. The game still answers for its other
// room, so only the room that hangs is lost.
func TestFreezeKeepsTheOtherRooms(t *testing.T) {
	spec := spawnSpec(socketDir(t), 1, "probe", 0)
	old := startRuntimeWith(t, func(c *Config) { c.CallTimeout = time.Minute }, spec)
	ada, cy := old.player(t, "ada"), old.player(t, "cy")
	good, stuck := bus.Room(ada.createRoom(1, nil)), bus.Room(cy.createRoom(1, nil))
	pid := wantReply(t, ada.request(good, "pid", nil)).(uint64)
	t.Cleanup(func() { _ = syscall.Kill(int(pid), syscall.SIGKILL) })
	slow := cy.ask(stuck, "sleep", map[string]any{"ms": uint64(time.Minute.Milliseconds())})

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	h := old.rt.Freeze(ctx)
	cy.wantUnanswered([]uint64{slow})
	old.stop()

	next := adoptRuntime(t, overTheWire(t, h), old.reg, spec)
	ada = next.player(t, "ada")
	next.run(t)
	if got := wantReply(t, ada.request(good, "pid", nil)); got != pid {
		t.Fatalf("the room runs in process %v, want %v", got, pid)
	}
}

// TestFreezeEndsAWASMEvent freezes a runtime while a WASM room spins on a
// one-way message, which nobody waits for an answer to. The freeze running
// out of time stops the room, long before the call timeout would.
func TestFreezeEndsAWASMEvent(t *testing.T) {
	old := startRuntimeWith(t, func(c *Config) { c.CallTimeout = time.Minute }, wasmSpec(probeWASM(t), 1, "probe", 0))
	ada := old.player(t, "ada")
	id := ada.createRoom(1, nil)
	g := old.rt.games[0]
	g.mu.Lock()
	r := g.rooms[id]
	g.mu.Unlock()
	ada.tell(bus.Room(id), "spin", nil)
	eventually(t, "the room to take the message", func() bool { return len(r.sub.C()) == 0 })

	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	start := time.Now()
	h := old.rt.Freeze(ctx)
	if took := time.Since(start); took > 10*time.Second {
		t.Fatalf("Freeze took %v", took)
	}
	if n := len(h.games[0].rooms); n != 0 {
		t.Fatalf("%d rooms handed over, want none", n)
	}
	if closed := ada.expect(contract.ClientRoomClosed); !reflect.DeepEqual(closed.Body, map[string]any{"reason": contract.ReasonGameLost}) {
		t.Fatalf("room closed: %v", closed.Body)
	}
}

// TestFreezeWhileARoomCloses freezes a runtime while a room is asked to
// close, just before the freeze reaches it or just after. The room closes
// as it was asked to, is not handed over, and does not keep the freeze
// waiting.
func TestFreezeWhileARoomCloses(t *testing.T) {
	for _, tc := range []struct {
		name  string
		first bool // the close comes before the freeze
		lost  bool
	}{
		{"close first", true, false},
		{"freeze first", false, false},
		{"lost after the freeze", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := startRuntime(t, spawnSpec(socketDir(t), 1, "probe", 0))
			ada := e.player(t, "ada")
			id := ada.createRoom(1, nil)
			pid := int(wantReply(t, ada.request(bus.Room(id), "pid", nil)).(uint64))
			t.Cleanup(func() { _ = syscall.Kill(pid, syscall.SIGKILL) })
			g := e.rt.games[0]
			g.mu.Lock()
			r := g.rooms[id]
			g.mu.Unlock()
			closeIt, reason := func() { r.requestClose("over") }, "over"
			if tc.lost {
				closeIt, reason = r.lose, contract.ReasonGameLost
			}

			// The room's loop is busy while both events arrive, so it takes
			// them together.
			ada.ask(bus.Room(id), "sleep", map[string]any{"ms": uint64(500)})
			eventually(t, "the room to be busy", func() bool { return len(r.sub.C()) == 0 })
			if tc.first {
				closeIt()
			}
			frozen := make(chan *Handover, 1)
			go func() { frozen <- e.rt.Freeze(context.Background()) }()
			if !tc.first {
				eventually(t, "the freeze to reach the room", func() bool { return r.events.len() == 1 })
				closeIt()
			}
			select {
			case h := <-frozen:
				if n := len(h.games[0].rooms); n != 0 {
					t.Fatalf("%d rooms handed over, want none", n)
				}
			case <-time.After(10 * time.Second):
				t.Fatal("Freeze did not return")
			}
			ada.next() // the answer to the request
			if closed := ada.expect(contract.ClientRoomClosed); !reflect.DeepEqual(closed.Body, map[string]any{"reason": reason}) {
				t.Fatalf("room closed: %v, want %q", closed.Body, reason)
			}
		})
	}
}
