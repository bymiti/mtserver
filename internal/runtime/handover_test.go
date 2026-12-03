package runtime

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"reflect"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/goforgames/gopherserver/internal/bus"
	"github.com/goforgames/gopherserver/internal/contract"
	"github.com/goforgames/gopherserver/internal/registry"
	"github.com/goforgames/gopherserver/pkg/wire"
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

	h := old.rt.Freeze()
	if said := bob.expect("said"); !reflect.DeepEqual(said.Body, map[string]any{"player": "ada", "body": "before"}) {
		t.Fatalf("said %v", said.Body)
	}
	old.stop()
	if err := syscall.Kill(int(pid.(uint64)), 0); err != nil {
		t.Fatalf("the game process stopped with the old runtime: %v", err)
	}

	// The handover goes through its encoding, as between two cores.
	b, err := wire.Marshal(h.Value())
	if err != nil {
		t.Fatal(err)
	}
	v, err := wire.Unmarshal(b)
	if err != nil {
		t.Fatal(err)
	}
	if h, err = HandoverFromValue(v); err != nil {
		t.Fatal(err)
	}

	next := adoptRuntime(t, h, old.reg, spec)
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

	h := old.rt.Freeze()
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
