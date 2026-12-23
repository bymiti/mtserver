package runtime

import (
	"context"
	"path/filepath"
	"reflect"
	"syscall"
	"testing"
	"time"

	"github.com/bymiti/mtserver/internal/bus"
	"github.com/bymiti/mtserver/internal/contract"
	"github.com/bymiti/mtserver/internal/protocol"
	"github.com/bymiti/mtserver/internal/runtime/internal/probe"
	"github.com/bymiti/mtserver/internal/unixsock"
	sdk "github.com/bymiti/mtserver/sdk/go"
)

// TestRoomLifecycle plays a room of a spawned game: create, join, requests
// and errors from the game, one-way messages, host calls and leaving until
// the room is empty and closes.
func TestRoomLifecycle(t *testing.T) {
	bothKinds(t, func(t *testing.T, spec specFunc) {
		e := startRuntime(t, spec(1, "probe", 0))
		ada, bob := e.player(t, "ada"), e.player(t, "bob")

		body := ada.createRoomReply(1, nil)
		id := body["room"].(uint64)
		if want := map[string]any{"seat": uint64(1)}; !reflect.DeepEqual(body["joined"], want) {
			t.Fatalf("creator joined with %v, want %v", body["joined"], want)
		}
		room := bus.Room(id)
		if got, ok := e.reg.Get(id); !ok || got.Game != "probe" || got.Version != "0.1.0" || got.Players != 1 {
			t.Fatalf("registry has %+v, %v", got, ok)
		}

		if got := wantReply(t, bob.request(room, contract.ClientJoinRoom, nil)); !reflect.DeepEqual(got, map[string]any{"seat": uint64(2)}) {
			t.Fatalf("join answered %v", got)
		}
		// What the game sends a player while it joins arrives.
		bob.expect("welcome")
		if got := wantReply(t, ada.request(room, "echo", "hi")); got != "hi" {
			t.Fatalf("echo answered %v", got)
		}
		wantError(t, ada.request(room, "fail", nil), protocol.CodeBadRequest)
		wantReply(t, ada.request(room, "log", nil))

		ada.tell(room, "say", "hello")
		said := bob.expect("said")
		if said.Target != (protocol.Target{Type: protocol.TargetRoom, ID: id}) {
			t.Fatalf("broadcast came from %+v", said.Target)
		}
		if want := map[string]any{"player": "ada", "body": "hello"}; !reflect.DeepEqual(said.Body, want) {
			t.Fatalf("said %v, want %v", said.Body, want)
		}

		wantReply(t, ada.request(room, "send", map[string]any{"to": "bob", "text": "psst"}))
		if note := bob.expect("note"); note.Body != "psst" {
			t.Fatalf("note %v", note.Body)
		}

		wantReply(t, ada.request(room, contract.ClientLeaveRoom, nil))
		if left := bob.expect("left"); left.Body != "ada" {
			t.Fatalf("left %v", left.Body)
		}
		wantError(t, ada.request(room, "echo", nil), protocol.CodeForbidden)
		wantReply(t, bob.request(room, contract.ClientLeaveRoom, nil))
		eventually(t, "the empty room to close", func() bool {
			_, ok := e.reg.Get(id)
			return !ok
		})
		ada.quiet(50 * time.Millisecond)
	})
}

// TestRefusals checks that the game's refusals reach the client: a room it
// will not create, a full room, and messages from non-members.
func TestRefusals(t *testing.T) {
	bothKinds(t, func(t *testing.T, spec specFunc) {
		e := startRuntime(t, spec(1, "probe", 0))
		ada, bob, cy := e.player(t, "ada"), e.player(t, "bob"), e.player(t, "cy")
		id := ada.createRoom(1, nil)
		room := bus.Room(id)

		wantError(t, ada.request(bus.Game(1), contract.ClientCreateRoom, "refuse"), protocol.CodeForbidden)
		wantError(t, ada.request(bus.Game(1), "nonsense", nil), protocol.CodeNotFound)
		wantError(t, ada.request(room, contract.ClientJoinRoom, nil), protocol.CodeForbidden) // already in
		wantError(t, cy.request(room, "echo", nil), protocol.CodeForbidden)
		cy.tell(room, "say", "x")
		wantError(t, cy.next(), protocol.CodeForbidden)

		bob.join(room)
		wantError(t, cy.request(room, contract.ClientJoinRoom, nil), protocol.CodeForbidden) // full
		if got, _ := e.reg.Get(id); got.Players != 2 {
			t.Fatalf("registry counts %d players, want 2", got.Players)
		}
	})
}

// TestTimers sets a timer that fires and one that is cancelled in time.
func TestTimers(t *testing.T) {
	bothKinds(t, func(t *testing.T, spec specFunc) {
		e := startRuntime(t, spec(1, "probe", 0))
		ada := e.player(t, "ada")
		room := bus.Room(ada.createRoom(1, nil))

		first := wantReply(t, ada.request(room, "timer", map[string]any{"ms": uint64(30)})).(map[string]any)["timer"]
		fired := ada.expect("fired")
		if want := map[string]any{"timer": first, "name": "t"}; !reflect.DeepEqual(fired.Body, want) {
			t.Fatalf("fired %v, want %v", fired.Body, want)
		}
		if got := wantReply(t, ada.request(room, "cancel", map[string]any{"timer": first})); got != false {
			t.Fatalf("cancelling a fired timer answered %v", got)
		}

		second := wantReply(t, ada.request(room, "timer", map[string]any{"ms": uint64(200)})).(map[string]any)["timer"]
		if got := wantReply(t, ada.request(room, "cancel", map[string]any{"timer": second})); got != true {
			t.Fatalf("cancel answered %v", got)
		}
		ada.quiet(300 * time.Millisecond)
	})
}

// TestGameClosesRoom checks that a room the game closes tells its players,
// stops answering and leaves the registry.
func TestGameClosesRoom(t *testing.T) {
	bothKinds(t, func(t *testing.T, spec specFunc) {
		e := startRuntime(t, spec(1, "probe", 0))
		ada, bob := e.player(t, "ada"), e.player(t, "bob")
		id := ada.createRoom(1, nil)
		room := bus.Room(id)
		bob.join(room)

		wantReply(t, ada.request(room, "close", nil))
		for _, p := range []*player{ada, bob} {
			if closed := p.expect(contract.ClientRoomClosed); !reflect.DeepEqual(closed.Body, map[string]any{"reason": "asked"}) {
				t.Fatalf("closed %v", closed.Body)
			}
		}
		if _, err := ada.publish(room, protocol.KindRequest, "echo", nil); err == nil {
			t.Fatal("the closed room still has an address")
		}
		if _, ok := e.reg.Get(id); ok {
			t.Fatal("the closed room is still registered")
		}
	})
}

// TestTicksBatchMessages checks that a game with ticks gets one tick event
// per interval carrying the one-way messages since the last tick, while
// requests still get answers at once.
func TestTicksBatchMessages(t *testing.T) {
	bothKinds(t, func(t *testing.T, spec specFunc) {
		e := startRuntime(t, spec(1, "ticker", 50*time.Millisecond))
		ada := e.player(t, "ada")
		room := bus.Room(ada.createRoom(1, nil))

		ada.tell(room, "a", nil)
		ada.tell(room, "b", nil)
		if got := wantReply(t, ada.request(room, "echo", "now")); got != "now" {
			t.Fatalf("echo answered %v", got)
		}
		var last uint64
		for {
			tick := ada.expect("ticked").Body.(map[string]any)
			n := tick["tick"].(uint64)
			if n <= last {
				t.Fatalf("tick %d after %d", n, last)
			}
			last = n
			msgs := tick["messages"].([]any)
			if len(msgs) == 0 {
				continue
			}
			if want := []any{"ada:a", "ada:b"}; !reflect.DeepEqual(msgs, want) {
				t.Fatalf("tick %d carried %v, want %v", n, msgs, want)
			}
			break
		}
	})
}

// TestUnreliableHostCalls checks that send and broadcast marked
// unreliable reach the players as unreliable envelopes, after which the
// game's answer arrives.
func TestUnreliableHostCalls(t *testing.T) {
	bothKinds(t, func(t *testing.T, spec specFunc) {
		e := startRuntime(t, spec(1, "probe", 0))
		ada := e.player(t, "ada")
		room := bus.Room(ada.createRoom(1, nil))
		id, err := ada.publish(room, protocol.KindRequest, "blast", nil)
		if err != nil {
			t.Fatal(err)
		}
		for _, want := range []string{"one", "all"} {
			select {
			case env := <-ada.sub.C():
				if !env.Unreliable || env.Message.Name != "blasted" || env.Message.Body != want {
					t.Fatalf("got %+v, unreliable %v; want unreliable %q", env.Message, env.Unreliable, want)
				}
			case <-time.After(10 * time.Second):
				t.Fatal("nothing arrived")
			}
		}
		select {
		case env := <-ada.sub.C():
			if env.Unreliable || env.Message.ReplyTo != id || env.Message.Kind != protocol.KindReply {
				t.Fatalf("got %+v, want the reply", env.Message)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("no reply")
		}
	})
}

// TestSessionEndedLeavesRooms checks that an ended session's player leaves
// its rooms.
func TestSessionEndedLeavesRooms(t *testing.T) {
	bothKinds(t, func(t *testing.T, spec specFunc) {
		e := startRuntime(t, spec(1, "probe", 0))
		ada, bob := e.player(t, "ada"), e.player(t, "bob")
		room := bus.Room(ada.createRoom(1, nil))
		bob.join(room)

		e.rt.SessionEnded("ada")
		if left := bob.expect("left"); left.Body != "ada" {
			t.Fatalf("left %v", left.Body)
		}
	})
}

// TestCrashClosesOnlyItsRooms kills one of two game processes: its rooms
// close with game_lost, the other game's room plays on, and the killed
// game comes back for new rooms.
func TestCrashClosesOnlyItsRooms(t *testing.T) {
	dir := socketDir(t)
	e := startRuntime(t, spawnSpec(dir, 1, "doomed", 0), spawnSpec(dir, 2, "steady", 0))
	ada, bob, cy := e.player(t, "ada"), e.player(t, "bob"), e.player(t, "cy")
	doomed1 := bus.Room(ada.createRoom(1, nil))
	doomed2 := bus.Room(bob.createRoom(1, nil))
	steady := bus.Room(cy.createRoom(2, nil))

	pid := wantReply(t, ada.request(doomed1, "pid", nil)).(uint64)
	if err := syscall.Kill(int(pid), syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	for _, p := range []*player{ada, bob} {
		if closed := p.expect(contract.ClientRoomClosed); !reflect.DeepEqual(closed.Body, map[string]any{"reason": contract.ReasonGameLost}) {
			t.Fatalf("closed %v", closed.Body)
		}
	}
	if got := wantReply(t, cy.request(steady, "echo", "still here")); got != "still here" {
		t.Fatalf("the other game answered %v", got)
	}
	cy.quiet(50 * time.Millisecond)
	if _, err := ada.publish(doomed2, protocol.KindRequest, "echo", nil); err == nil {
		t.Fatal("a lost room still has an address")
	}

	again := bus.Room(ada.createRoom(1, nil))
	newPID := wantReply(t, ada.request(again, "pid", nil)).(uint64)
	if newPID == pid {
		t.Fatal("the game was not restarted")
	}
}

// TestAttachReconnects attaches to a game served in this process, loses
// it, and reaches it again once it serves again.
func TestAttachReconnects(t *testing.T) {
	dir := socketDir(t)
	sock := filepath.Join(dir, "attached.sock")
	serve := func() (stop func()) {
		ln, err := unixsock.Listen(t.Context(), sock)
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		srv := &sdk.Server{Game: &probe.Game{Name: "attached"}}
		go func() { done <- srv.Serve(ctx, ln) }()
		return func() {
			cancel()
			if err := <-done; err != nil {
				t.Errorf("Serve: %v", err)
			}
		}
	}
	stopGame := serve()
	e := startRuntime(t, Spec{ID: 7, Name: "attached", Socket: sock})
	ada := e.player(t, "ada")
	room := bus.Room(ada.createRoom(7, nil))
	if got := wantReply(t, ada.request(room, "echo", 1)); got != int64(1) {
		t.Fatalf("echo answered %#v", got)
	}

	stopGame()
	ada.expect(contract.ClientRoomClosed)
	wantError(t, ada.request(bus.Game(7), contract.ClientCreateRoom, nil), protocol.CodeInternal)

	stopGame = serve()
	defer stopGame()
	room = bus.Room(ada.createRoom(7, nil))
	if got := wantReply(t, ada.request(room, "echo", 2)); got != int64(2) {
		t.Fatalf("echo answered %#v", got)
	}
	e.stop()
}

// TestShutdownClosesRooms stops the runtime: rooms close with reason
// shutdown and the spawned process exits.
func TestShutdownClosesRooms(t *testing.T) {
	e := startRuntime(t, spawnSpec(socketDir(t), 1, "probe", 0))
	ada := e.player(t, "ada")
	room := bus.Room(ada.createRoom(1, nil))
	pid := wantReply(t, ada.request(room, "pid", nil)).(uint64)

	e.stop()
	if closed := ada.expect(contract.ClientRoomClosed); !reflect.DeepEqual(closed.Body, map[string]any{"reason": contract.ReasonShutdown}) {
		t.Fatalf("closed %v", closed.Body)
	}
	if err := syscall.Kill(int(pid), 0); err == nil {
		t.Fatal("the game process still runs")
	}
}

// TestWrongGameIsRefused attaches to a game that declares another name;
// the runtime does not use it.
func TestWrongGameIsRefused(t *testing.T) {
	dir := socketDir(t)
	sock := filepath.Join(dir, "wrong.sock")
	ln, err := unixsock.Listen(t.Context(), sock)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- (&sdk.Server{Game: &probe.Game{Name: "impostor"}}).Serve(ctx, ln) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("Serve: %v", err)
		}
	}()

	e := startRuntime(t, Spec{ID: 3, Name: "expected", Socket: sock})
	ada := e.player(t, "ada")
	time.Sleep(200 * time.Millisecond) // several connection attempts
	wantError(t, ada.request(bus.Game(3), contract.ClientCreateRoom, nil), protocol.CodeInternal)
	e.stop()
}

// TestNewRejectsBadSpecs checks the spec checks.
func TestNewRejectsBadSpecs(t *testing.T) {
	cfg := Config{Bus: bus.NewLocal(), Registry: nil}
	if _, err := New(cfg, nil); err == nil {
		t.Fatal("New accepted a config without a registry")
	}
	e := startRuntime(t)
	cfg = Config{Bus: e.bus, Registry: e.reg}
	for _, specs := range [][]Spec{
		{{ID: 0, Name: "a", Socket: "/x"}},
		{{ID: 1, Name: "a", Socket: "/x"}, {ID: 1, Name: "b", Socket: "/y"}},
		{{ID: 1, Name: "a", Socket: "/x"}, {ID: 2, Name: "a", Socket: "/y"}},
	} {
		if _, err := New(cfg, specs); err == nil {
			t.Fatalf("New accepted %+v", specs)
		}
	}
	// A failed New leaves no address behind.
	sub, err := cfg.Bus.Subscribe(bus.Game(1), 1)
	if err != nil {
		t.Fatalf("game address still taken: %v", err)
	}
	sub.Close()
}

// TestStopWithAHungGame stops the runtime while a game process hangs with
// many requests waiting. The game gets the time of one call for all of
// them, and then its process is stopped.
func TestStopWithAHungGame(t *testing.T) {
	const callTimeout, stopTimeout = time.Second, 500 * time.Millisecond
	e := startRuntimeWith(t, func(c *Config) { c.CallTimeout, c.StopTimeout = callTimeout, stopTimeout },
		spawnSpec(socketDir(t), 1, "probe", 0))
	ada, bob := e.player(t, "ada"), e.player(t, "bob")
	room := bus.Room(ada.createRoom(1, nil))
	pid := int(wantReply(t, ada.request(room, "pid", nil)).(uint64))
	if err := syscall.Kill(pid, syscall.SIGSTOP); err != nil {
		t.Fatal(err)
	}
	for range 20 {
		ada.ask(room, "echo", nil)
		bob.ask(bus.Game(1), contract.ClientQuickJoin, nil)
	}
	time.Sleep(100 * time.Millisecond) // the quick joins reach the room
	start := time.Now()
	e.stop()
	if took := time.Since(start); took > callTimeout+stopTimeout+time.Second {
		t.Fatalf("the stop took %v, want about %v", took, callTimeout+stopTimeout)
	}
}
