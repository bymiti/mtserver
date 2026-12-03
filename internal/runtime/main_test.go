package runtime

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/tetratelabs/wazero"
	"go.uber.org/goleak"

	"github.com/goforgames/gopherserver/internal/bus"
	"github.com/goforgames/gopherserver/internal/contract"
	"github.com/goforgames/gopherserver/internal/protocol"
	"github.com/goforgames/gopherserver/internal/registry"
	"github.com/goforgames/gopherserver/internal/runtime/internal/probe"
	sdk "github.com/goforgames/gopherserver/sdk/go"
)

// Environment of a test binary started as a game process, and of the
// probe's WASM instances.
const (
	envTestGame = probe.EnvName // the game's name
	envTestTick = probe.EnvTick // its tick, in milliseconds
)

// TestMain runs the test game instead of the tests when the binary is
// started as a game process.
func TestMain(m *testing.M) {
	if name := os.Getenv(envTestGame); name != "" {
		tick, _ := strconv.Atoi(os.Getenv(envTestTick))
		if err := sdk.Run(&probe.Game{Name: name, Tick: time.Duration(tick) * time.Millisecond}); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		os.Exit(0)
	}
	dir, err := os.MkdirTemp("", "gswasmcache")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if testWASMCache, err = wazero.NewCompilationCacheWithDir(dir); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	goleak.VerifyTestMain(m, goleak.Cleanup(func(int) {
		_ = testWASMCache.Close(context.Background())
		_ = os.RemoveAll(dir)
		removeTestModules()
	}))
}

// testWASMCache is shared by the tests' runtimes, so each WASM module is
// compiled once per test binary rather than once per runtime. A test
// module is compiled into it when it is built (see warmTestWASMCache).
var testWASMCache wazero.CompilationCache

// testEnv is a running runtime on an in-process bus.
type testEnv struct {
	rt   *Runtime
	bus  *bus.Local
	reg  *registry.Registry
	stop func() // stops the runtime and waits for it; safe to repeat
	// pending is a handover the runtime adopts before it runs.
	pending *Handover
}

// socketDir returns a short new directory for sockets, as Unix socket paths
// are limited to about 100 bytes.
func socketDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "gs")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

// spawnSpec returns a spec that starts this test binary as the probe game
// called name, listening in dir.
func spawnSpec(dir string, id uint64, name string, tick time.Duration) Spec {
	return Spec{
		ID: id, Name: name, Socket: filepath.Join(dir, "g"+strconv.FormatUint(id, 10)+".sock"),
		Command: os.Args[0],
		Env:     []string{envTestGame + "=" + name, envTestTick + "=" + strconv.Itoa(int(tick.Milliseconds()))},
	}
}

func startRuntime(t *testing.T, specs ...Spec) *testEnv {
	t.Helper()
	return startRuntimeWith(t, nil, specs...)
}

// startRuntimeWith starts a runtime whose config configure may change.
func startRuntimeWith(t *testing.T, configure func(*Config), specs ...Spec) *testEnv {
	t.Helper()
	b := bus.NewLocal()
	reg := registry.New(nil, 0, nil)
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
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		rt.Run(ctx)
		close(done)
	}()
	e := &testEnv{rt: rt, bus: b, reg: reg, stop: sync.OnceFunc(func() {
		cancel()
		<-done
	})}
	t.Cleanup(e.stop)
	return e
}

// player is a client session seen from the bus: it sends to games and
// rooms and receives what they send it.
type player struct {
	t      *testing.T
	id     string
	bus    bus.Bus
	sub    bus.Subscription
	lastID uint64
	queue  []protocol.Message
}

func (e *testEnv) player(t *testing.T, id string) *player {
	t.Helper()
	sub, err := e.bus.Subscribe(bus.Session(id), 64)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(sub.Close)
	return &player{t: t, id: id, bus: e.bus, sub: sub}
}

func (p *player) publish(to bus.Address, kind protocol.Kind, name string, body any) (uint64, error) {
	p.lastID++
	target := protocol.Target{Type: protocol.TargetRoom}
	if id, ok := to.GameID(); ok {
		target = protocol.Target{Type: protocol.TargetGame, ID: id}
	} else if id, ok := to.RoomID(); ok {
		target.ID = id
	}
	m := protocol.Message{Kind: kind, ID: p.lastID, Target: target, Name: name, Body: body}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return m.ID, p.bus.Publish(ctx, bus.Envelope{From: bus.Session(p.id), To: to, Message: m})
}

// request sends a request and waits for its answer, keeping other
// messages for next.
func (p *player) request(to bus.Address, name string, body any) protocol.Message {
	p.t.Helper()
	m, err := p.tryRequest(to, name, body)
	if err != nil {
		p.t.Fatalf("%s %s: %v", to, name, err)
	}
	return m
}

func (p *player) tryRequest(to bus.Address, name string, body any) (protocol.Message, error) {
	id, err := p.publish(to, protocol.KindRequest, name, body)
	if err != nil {
		return protocol.Message{}, err
	}
	deadline := time.After(10 * time.Second)
	for {
		select {
		case e := <-p.sub.C():
			if e.Message.ReplyTo == id {
				return e.Message, nil
			}
			p.queue = append(p.queue, e.Message)
		case <-deadline:
			return protocol.Message{}, errors.New("no answer")
		}
	}
}

// tell sends a one-way message.
func (p *player) tell(to bus.Address, name string, body any) {
	p.t.Helper()
	if _, err := p.publish(to, protocol.KindMessage, name, body); err != nil {
		p.t.Fatal(err)
	}
}

// next returns the next message that answers no request of this player.
func (p *player) next() protocol.Message {
	p.t.Helper()
	if len(p.queue) > 0 {
		m := p.queue[0]
		p.queue = p.queue[1:]
		return m
	}
	select {
	case e := <-p.sub.C():
		return e.Message
	case <-time.After(10 * time.Second):
		p.t.Fatal("nothing arrived")
		return protocol.Message{}
	}
}

// expect returns the next message, which must be named name.
func (p *player) expect(name string) protocol.Message {
	p.t.Helper()
	m := p.next()
	if m.Name != name {
		p.t.Fatalf("%s got %s %q %v, want %q", p.id, m.Kind, m.Name, m.Body, name)
	}
	return m
}

// quiet checks that nothing arrives for d.
func (p *player) quiet(d time.Duration) {
	p.t.Helper()
	if len(p.queue) > 0 {
		p.t.Fatalf("%s got %+v, want nothing", p.id, p.queue[0])
	}
	select {
	case e := <-p.sub.C():
		p.t.Fatalf("%s got %+v, want nothing", p.id, e.Message)
	case <-time.After(d):
	}
}

// wantReply checks that m is a reply and returns its body.
func wantReply(t *testing.T, m protocol.Message) any {
	t.Helper()
	if m.Kind != protocol.KindReply {
		t.Fatalf("got %s %v, want a reply", m.Kind, m.Body)
	}
	return m.Body
}

// wantError checks that m is an error with code.
func wantError(t *testing.T, m protocol.Message, code protocol.Code) {
	t.Helper()
	e, err := protocol.ParseError(m)
	if m.Kind != protocol.KindError || err != nil || e.Code != code {
		t.Fatalf("got %s %v, want a %s error", m.Kind, m.Body, code)
	}
}

// createRoom creates a room of game, waiting for the game to come up, and
// returns its ID.
func (p *player) createRoom(game uint64, options any) uint64 {
	p.t.Helper()
	id, _ := p.createRoomReply(game, options)["room"].(uint64)
	if id == 0 {
		p.t.Fatal("create answered no room ID")
	}
	return id
}

// createRoomReply creates a room of game, waiting for the game to come up,
// and returns the answer.
func (p *player) createRoomReply(game uint64, options any) map[string]any {
	p.t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for {
		m := p.request(bus.Game(game), contract.ClientCreateRoom, options)
		if m.Kind == protocol.KindReply {
			body, _ := m.Body.(map[string]any)
			p.expect("welcome")
			return body
		}
		e, _ := protocol.ParseError(m)
		if e.Text != "the game is not running" || time.Now().After(deadline) {
			p.t.Fatalf("create: %v", e)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// join joins room, which welcomes the player.
func (p *player) join(room bus.Address) {
	p.t.Helper()
	wantReply(p.t, p.request(room, contract.ClientJoinRoom, nil))
	p.expect("welcome")
}

// eventually waits for cond to hold.
func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}
