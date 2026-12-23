package runtime

import (
	"context"
	"crypto/rand"
	"errors"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bymiti/mtserver/internal/bus"
	"github.com/bymiti/mtserver/internal/contract"
	"github.com/bymiti/mtserver/internal/protocol"
	"github.com/bymiti/mtserver/internal/store"
	"github.com/bymiti/mtserver/internal/storeapi"
)

// specFunc returns the spec of the probe game called name, under id.
type specFunc func(id uint64, name string, tick time.Duration) Spec

// bothKinds runs test against the probe game as a game process and as a
// WASM module, so both runtimes keep the same contract.
func bothKinds(t *testing.T, test func(t *testing.T, spec specFunc)) {
	t.Helper()
	t.Run("process", func(t *testing.T) {
		dir := socketDir(t)
		test(t, func(id uint64, name string, tick time.Duration) Spec { return spawnSpec(dir, id, name, tick) })
	})
	t.Run("wasm", func(t *testing.T) {
		module := probeWASM(t)
		test(t, func(id uint64, name string, tick time.Duration) Spec { return wasmSpec(module, id, name, tick) })
	})
}

// wasmSpec returns the spec of the probe's WASM module as the game called
// name.
func wasmSpec(module string, id uint64, name string, tick time.Duration) Spec {
	return Spec{
		ID: id, Name: name, WASM: module,
		Env: []string{envTestGame + "=" + name, envTestTick + "=" + strconv.Itoa(int(tick.Milliseconds()))},
	}
}

// testModule is a test game's WASM module, built once per test binary.
type testModule struct {
	once sync.Once
	path string
	err  error
}

// The test modules, and the directory they are built in.
var (
	probeModule, silentModule testModule
	testModulesDir            struct {
		once sync.Once
		path string
		err  error
	}
)

// probeWASM builds the probe game as a WASM module and returns its path.
func probeWASM(t *testing.T) string {
	t.Helper()
	return buildTestModule(t, &probeModule, "probewasm")
}

// silentWASM builds the module that leaves a request unanswered on
// request and returns its path.
func silentWASM(t *testing.T) string {
	t.Helper()
	return buildTestModule(t, &silentModule, "silentwasm")
}

// buildTestModule builds the WASM module in testdata/<name> once and
// returns its path.
func buildTestModule(t *testing.T, m *testModule, name string) string {
	t.Helper()
	m.once.Do(func() {
		testModulesDir.once.Do(func() { testModulesDir.path, testModulesDir.err = os.MkdirTemp("", "gswasm") })
		if m.err = testModulesDir.err; m.err != nil {
			return
		}
		goTool, err := exec.LookPath("go")
		if err != nil {
			m.err = err
			return
		}
		path := filepath.Join(testModulesDir.path, name+".wasm")
		cmd := exec.CommandContext(context.Background(), goTool, "build", "-buildmode=c-shared", "-o", path, "./testdata/"+name)
		cmd.Env = append(os.Environ(), "GOOS=wasip1", "GOARCH=wasm", "CGO_ENABLED=0")
		if out, err := cmd.CombinedOutput(); err != nil {
			m.err = errors.New(err.Error() + "\n" + string(out))
			return
		}
		if m.err = warmTestWASMCache(path); m.err != nil {
			return
		}
		m.path = path
	})
	if m.err != nil {
		t.Fatalf("building %s as WASM: %v", name, m.err)
	}
	return m.path
}

// warmTestWASMCache compiles the module at path into testWASMCache, on an
// engine configured as a runtime's, so its runtimes find the machine code
// there. Compiling takes seconds, ten times longer under the race detector,
// and is paid here, once per test binary, rather than by whichever test
// first waits for the game to come up.
func warmTestWASMCache(path string) error {
	code, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	ctx := context.Background()
	engine, err := newWASMEngine(ctx, testWASMCache, DefaultWASMMemoryMB)
	if err != nil {
		return err
	}
	defer engine.close()
	compiled, err := engine.r.CompileModule(ctx, code)
	if err != nil {
		return err
	}
	return compiled.Close(ctx)
}

func removeTestModules() {
	if testModulesDir.path != "" {
		_ = os.RemoveAll(testModulesDir.path)
	}
}

// TestWASMFailureLosesOnlyItsRoom makes one WASM room panic, exit, spin
// and sleep past the call timeout in turn: each time that room closes with
// game_lost within the timeout and its instance is gone, while another
// room of the same game plays on and new rooms open.
func TestWASMFailureLosesOnlyItsRoom(t *testing.T) {
	const callTimeout = time.Second
	e := startRuntimeWith(t, func(c *Config) { c.CallTimeout = callTimeout }, wasmSpec(probeWASM(t), 1, "probe", 0))
	ada, bob := e.player(t, "ada"), e.player(t, "bob")
	steady := bus.Room(ada.createRoom(1, nil))
	bob.join(steady)

	for _, f := range []struct {
		failure string
		body    any
	}{
		{"panic", nil},
		{"exit", nil},
		{"spin", nil},
		{"sleep", map[string]any{"ms": uint64(time.Minute.Milliseconds())}},
	} {
		failure := f.failure
		cy, dan := e.player(t, "cy-"+failure), e.player(t, "dan-"+failure)
		id := cy.createRoom(1, nil)
		doomed := bus.Room(id)
		dan.join(doomed)
		if loc, _ := e.reg.Get(id); !strings.HasPrefix(loc.Location, "wasm:") {
			t.Fatalf("the room runs at %q", loc.Location)
		}

		start := time.Now()
		wantError(t, cy.request(doomed, failure, f.body), protocol.CodeInternal)
		if took := time.Since(start); took > callTimeout+2*time.Second {
			t.Fatalf("after %s: the failed request took %v, over the call timeout of %v", failure, took, callTimeout)
		}
		for _, p := range []*player{cy, dan} {
			if closed := p.expect(contract.ClientRoomClosed); !reflect.DeepEqual(closed.Body, map[string]any{"reason": contract.ReasonGameLost}) {
				t.Fatalf("after %s: closed %v", failure, closed.Body)
			}
		}
		eventually(t, "the lost room to leave the registry", func() bool { _, ok := e.reg.Get(id); return !ok })
		if _, err := cy.publish(doomed, protocol.KindRequest, "echo", nil); err == nil {
			t.Fatalf("after %s: the lost room still has an address", failure)
		}

		// The other room of the game plays on, with its timers.
		if got := wantReply(t, ada.request(steady, "echo", failure)); got != failure {
			t.Fatalf("after %s: the other room answered %v", failure, got)
		}
		wantReply(t, ada.request(steady, "timer", map[string]any{"ms": uint64(10)}))
		ada.expect("fired")
		bob.expect("fired")
		// And the game opens new rooms.
		fresh := bus.Room(cy.createRoom(1, nil))
		wantReply(t, cy.request(fresh, contract.ClientLeaveRoom, nil))
	}
	ada.quiet(50 * time.Millisecond)
	bob.quiet(0)
}

// TestWASMUnansweredRequestLosesRoom sends a WASM room a request its
// module leaves unanswered, which breaks the contract: the room closes with
// game_lost and its instance is gone, while the game opens new rooms.
func TestWASMUnansweredRequestLosesRoom(t *testing.T) {
	e := startRuntime(t, wasmSpec(silentWASM(t), 1, "silent", 0))
	ada := e.player(t, "ada")
	// The module sends no welcome, which the createRoom helper waits for.
	open := func() uint64 {
		var id uint64
		eventually(t, "a room to open", func() bool {
			m := ada.request(bus.Game(1), contract.ClientCreateRoom, nil)
			body, _ := m.Body.(map[string]any)
			id, _ = body["room"].(uint64)
			return m.Kind == protocol.KindReply && id != 0
		})
		return id
	}
	id := open()
	in := roomInstance(t, e, id)
	room := bus.Room(id)
	wantReply(t, ada.request(room, "echo", nil))

	wantError(t, ada.request(room, "ignore", nil), protocol.CodeInternal)
	if closed := ada.expect(contract.ClientRoomClosed); !reflect.DeepEqual(closed.Body, map[string]any{"reason": contract.ReasonGameLost}) {
		t.Fatalf("closed %v", closed.Body)
	}
	if !in.mod.IsClosed() {
		t.Fatal("the instance that left a request unanswered is still open")
	}
	fresh := bus.Room(open())
	wantReply(t, ada.request(fresh, "echo", nil))
}

// TestWASMClosedRoomFreesItsInstance closes WASM rooms in each clean way,
// emptied, closed by the game and shut down, and checks that each room's
// instance is freed with it.
func TestWASMClosedRoomFreesItsInstance(t *testing.T) {
	e := startRuntime(t, wasmSpec(probeWASM(t), 1, "probe", 0))
	ada := e.player(t, "ada")

	left := ada.createRoom(1, nil)
	in := roomInstance(t, e, left)
	wantReply(t, ada.request(bus.Room(left), contract.ClientLeaveRoom, nil))
	eventually(t, "the emptied room's instance to close", in.mod.IsClosed)

	closed := ada.createRoom(1, nil)
	in = roomInstance(t, e, closed)
	wantReply(t, ada.request(bus.Room(closed), "close", nil))
	ada.expect(contract.ClientRoomClosed)
	eventually(t, "the instance of the room the game closed to close", in.mod.IsClosed)

	in = roomInstance(t, e, ada.createRoom(1, nil))
	e.stop()
	ada.expect(contract.ClientRoomClosed)
	if !in.mod.IsClosed() {
		t.Fatal("the instance of a room closed at shutdown is still open")
	}
}

// roomInstance returns the WASM instance that runs room id.
func roomInstance(t *testing.T, e *testEnv, id uint64) *instance {
	t.Helper()
	g := e.rt.games[0]
	g.mu.Lock()
	r := g.rooms[id]
	g.mu.Unlock()
	if r == nil {
		t.Fatalf("room %d is not open", id)
	}
	in, ok := r.link.(*instance)
	if !ok {
		t.Fatalf("room %d runs on %T, not a WASM instance", id, r.link)
	}
	return in
}

// TestWASMShutdownClosesRooms stops the runtime: WASM rooms close with
// reason shutdown, the game told first.
func TestWASMShutdownClosesRooms(t *testing.T) {
	e := startRuntime(t, wasmSpec(probeWASM(t), 1, "probe", 0))
	ada := e.player(t, "ada")
	ada.createRoom(1, nil)
	e.stop()
	if closed := ada.expect(contract.ClientRoomClosed); !reflect.DeepEqual(closed.Body, map[string]any{"reason": contract.ReasonShutdown}) {
		t.Fatalf("closed %v", closed.Body)
	}
}

// TestWASMBadModule configures modules that cannot run: the game stays not
// running and the runtime still stops cleanly.
func TestWASMBadModule(t *testing.T) {
	dir := socketDir(t)
	junk := filepath.Join(dir, "junk.wasm")
	if err := os.WriteFile(junk, []byte("not a module"), 0o600); err != nil {
		t.Fatal(err)
	}
	logs := &lockedBuffer{}
	e := startRuntimeWith(t, func(c *Config) { c.Logger = slog.New(slog.NewTextHandler(logs, nil)) },
		Spec{ID: 1, Name: "junk", WASM: junk},
		Spec{ID: 2, Name: "missing", WASM: filepath.Join(dir, "missing.wasm")},
		wasmSpec(probeWASM(t), 3, "probe", 0),
		// The module declares another name than the one configured.
		Spec{ID: 4, Name: "expected", WASM: probeWASM(t), Env: []string{envTestGame + "=impostor"}})
	ada := e.player(t, "ada")
	ada.createRoom(3, nil) // the good module is up
	for _, name := range []string{"junk", "missing", "expected"} {
		eventually(t, name+" to fail to load", func() bool {
			return strings.Contains(logs.String(), `msg="WASM module did not load" game=`+name+" ")
		})
	}
	for _, game := range []uint64{1, 2, 4} {
		wantError(t, ada.request(bus.Game(game), contract.ClientCreateRoom, nil), protocol.CodeInternal)
	}
	e.stop()
}

// TestWASMModuleOfAnotherSDK loads a module that lacks the event export,
// as one built for other names does: the error says what is missing and to
// rebuild it.
func TestWASMModuleOfAnotherSDK(t *testing.T) {
	module := []byte("\x00asm\x01\x00\x00\x00" + // version 1
		"\x01\x04\x01\x60\x00\x00" + // type 0: () -> ()
		"\x03\x02\x01\x00" + // function 0 has type 0
		"\x07\x0f\x01\x0b_initialize\x00\x00" + // export function 0
		"\x0a\x04\x01\x02\x00\x0b") // its empty body
	path := filepath.Join(socketDir(t), "old.wasm")
	if err := os.WriteFile(path, module, 0o600); err != nil {
		t.Fatal(err)
	}
	logs := &lockedBuffer{}
	startRuntimeWith(t, func(c *Config) { c.Logger = slog.New(slog.NewTextHandler(logs, nil)) },
		Spec{ID: 1, Name: "old", WASM: path})
	const want = "the module does not export mtserver_event(i32); rebuild it with the current SDK"
	eventually(t, "the load to fail", func() bool { return strings.Contains(logs.String(), want) })
}

// TestWASMMemoryLimit runs modules under a cap on an instance's memory. One
// that needs more to load, whether it declares the memory or asks for it
// while it starts, does not load, and the error names the setting. A room
// that grows past the cap is lost, and the game's other rooms run on.
func TestWASMMemoryLimit(t *testing.T) {
	// growing asks for 100 pages, 6.25 MiB, in _initialize and traps when it
	// does not get them. Its event export does nothing.
	growing := filepath.Join(socketDir(t), "growing.wasm")
	module := []byte("\x00asm\x01\x00\x00\x00" + // version 1
		"\x01\x08\x02\x60\x00\x00\x60\x01\x7f\x00" + // types: () -> () and (i32) -> ()
		"\x03\x03\x02\x00\x01" + // functions 0 and 1 have those types
		"\x05\x03\x01\x00\x01" + // one memory of one page, with no maximum
		"\x07\x20\x02\x0b_initialize\x00\x00\x0emtserver_event\x00\x01" + // export both
		"\x0a\x13\x02" +
		"\x0e\x00\x41\xe4\x00\x40\x00\x41\x7f\x46\x04\x40\x00\x0b\x0b" + // if memory.grow(100) == -1 { unreachable }
		"\x02\x00\x0b")
	if err := os.WriteFile(growing, module, 0o600); err != nil {
		t.Fatal(err)
	}
	// loadError returns why spec's module does not load with a cap of mb.
	loadError := func(t *testing.T, mb int, spec Spec) string {
		t.Helper()
		logs := &lockedBuffer{}
		e := startRuntimeWith(t, func(c *Config) {
			c.WASMMemoryMB, c.Logger = mb, slog.New(slog.NewTextHandler(logs, nil))
		}, spec)
		const failed = `msg="WASM module did not load"`
		eventually(t, "the load to fail", func() bool { return strings.Contains(logs.String(), failed) })
		e.stop()
		_, line, _ := strings.Cut(logs.String(), failed)
		line, _, _ = strings.Cut(line, "\n")
		return line
	}

	t.Run("declared", func(t *testing.T) {
		got := loadError(t, 1, wasmSpec(probeWASM(t), 1, "probe", 0))
		if !strings.Contains(got, "MTSERVER_WASM_MEMORY_MB") || !strings.Contains(got, "needs more memory than the 1 MiB") {
			t.Fatalf("the load failed with %s", got)
		}
	})
	t.Run("asked for at start", func(t *testing.T) {
		spec := Spec{ID: 1, Name: "growing", WASM: growing}
		if got := loadError(t, 6, spec); !strings.Contains(got, "MTSERVER_WASM_MEMORY_MB") || !strings.Contains(got, "6 MiB") {
			t.Fatalf("the load failed with %s", got)
		}
		// With enough memory it starts, and only then fails to describe a game.
		if got := loadError(t, 7, spec); !strings.Contains(got, "did not answer game.describe") {
			t.Fatalf("the load failed with %s", got)
		}
	})
	t.Run("asked for by a room", func(t *testing.T) {
		e := startRuntimeWith(t, func(c *Config) { c.WASMMemoryMB = 32 }, wasmSpec(probeWASM(t), 1, "probe", 0))
		ada, bob := e.player(t, "ada"), e.player(t, "bob")
		steady, greedy := bus.Room(ada.createRoom(1, nil)), bus.Room(bob.createRoom(1, nil))
		mb := func(n uint64) map[string]any { return map[string]any{"mb": n} }
		wantReply(t, bob.request(greedy, "allocate", mb(8)))
		wantError(t, bob.request(greedy, "allocate", mb(40)), protocol.CodeInternal)
		if closed := bob.expect(contract.ClientRoomClosed); !reflect.DeepEqual(closed.Body, map[string]any{"reason": contract.ReasonGameLost}) {
			t.Fatalf("closed %v", closed.Body)
		}
		wantReply(t, ada.request(steady, "allocate", mb(8)))
	})
	t.Run("out of range", func(t *testing.T) {
		e := startRuntime(t)
		for _, mb := range []int{-1, MaxWASMMemoryMB + 1} {
			if _, err := New(Config{Bus: e.bus, Registry: e.reg, WASMMemoryMB: mb}, nil); err == nil {
				t.Errorf("New accepted a cap of %d MiB", mb)
			}
		}
	})
}

// TestNewRejectsBadWASMSpecs checks the specs of WASM games.
func TestNewRejectsBadWASMSpecs(t *testing.T) {
	e := startRuntime(t)
	cfg := Config{Bus: e.bus, Registry: e.reg}
	for _, specs := range [][]Spec{
		{{ID: 1, Name: "a", WASM: "/x.wasm", Socket: "/x"}},
		{{ID: 1, Name: "a", WASM: "/x.wasm", Command: "/bin/true"}},
		{{ID: 1, Name: "a"}},
	} {
		if _, err := New(cfg, specs); err == nil {
			t.Fatalf("New accepted %+v", specs)
		}
	}
}

// TestWASMStoreNamespace checks that a WASM game's store requests must
// name the game itself.
func TestWASMStoreNamespace(t *testing.T) {
	e := startRuntime(t, wasmSpec(probeWASM(t), 1, "probe", 0))
	g := e.rt.games[0]
	var eb protocol.ErrorBody
	_, err := g.storeCall(t.Context(), storeapi.CallPut, map[string]any{"game": "other", "key": "k", "value": nil})
	if !errors.As(err, &eb) || eb.Code != protocol.CodeForbidden {
		t.Fatalf("a put to another game's namespace: %v, want forbidden", err)
	}
	// With no store configured, its own namespace gets an internal error.
	_, err = g.storeCall(t.Context(), storeapi.CallPut, map[string]any{"game": "probe", "key": "k", "value": nil})
	if !errors.As(err, &eb) || eb.Code != protocol.CodeInternal {
		t.Fatalf("a put with no store: %v, want internal", err)
	}
}

// TestWASMStore saves and reads values through the store from a WASM room,
// which reaches the store through its host.
func TestWASMStore(t *testing.T) {
	url := os.Getenv("MTSERVER_TEST_POSTGRES_URL")
	if url == "" {
		t.Skip("MTSERVER_TEST_POSTGRES_URL is not set")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	pool, err := store.OpenPostgres(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if err := store.Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	name := "test-" + rand.Text()[:12] + "-wasm"
	defer func() { _, _ = pool.Exec(context.Background(), "DELETE FROM game_values WHERE game = $1", name) }()
	api := storeapi.NewServer(store.New(pool), slog.New(slog.NewTextHandler(io.Discard, nil)))

	e := startRuntimeWith(t, func(c *Config) { c.Store = api }, wasmSpec(probeWASM(t), 1, name, 0))
	ada := e.player(t, "ada")
	room := bus.Room(ada.createRoom(1, nil))
	value := map[string]any{"best": uint64(7), "names": []any{"ada"}}
	wantReply(t, ada.request(room, "put", map[string]any{"key": "score", "value": value}))
	if got := wantReply(t, ada.request(room, "get", map[string]any{"key": "score"})); !reflect.DeepEqual(got, value) {
		t.Fatalf("get answered %v, want %v", got, value)
	}
	wantError(t, ada.request(room, "get", map[string]any{"key": "missing"}), protocol.CodeInternal)
	// The value is in Postgres, under the game's name.
	readCtx, cancelRead := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancelRead()
	got, err := store.New(pool).Get(readCtx, name, "score")
	if err != nil || !reflect.DeepEqual(got, value) {
		t.Fatalf("stored %v, %v; want %v", got, err, value)
	}
}

// lockedBuffer is a log destination the test reads while the runtime
// writes to it.
type lockedBuffer struct {
	mu  sync.Mutex
	buf strings.Builder
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}
