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

	"github.com/goforgames/gopherserver/internal/bus"
	"github.com/goforgames/gopherserver/internal/contract"
	"github.com/goforgames/gopherserver/internal/protocol"
	"github.com/goforgames/gopherserver/internal/store"
	"github.com/goforgames/gopherserver/internal/storeapi"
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

// The probe's WASM module, built once per test binary.
var probeModule struct {
	once sync.Once
	dir  string
	path string
	err  error
}

// probeWASM builds the probe game as a WASM module and returns its path.
func probeWASM(t *testing.T) string {
	t.Helper()
	probeModule.once.Do(func() {
		goTool, err := exec.LookPath("go")
		if err != nil {
			probeModule.err = err
			return
		}
		if probeModule.dir, err = os.MkdirTemp("", "gswasm"); err != nil {
			probeModule.err = err
			return
		}
		path := filepath.Join(probeModule.dir, "probe.wasm")
		cmd := exec.CommandContext(context.Background(), goTool, "build", "-buildmode=c-shared", "-o", path, "./testdata/probewasm")
		cmd.Env = append(os.Environ(), "GOOS=wasip1", "GOARCH=wasm", "CGO_ENABLED=0")
		if out, err := cmd.CombinedOutput(); err != nil {
			probeModule.err = errors.New(err.Error() + "\n" + string(out))
			return
		}
		probeModule.path = path
	})
	if probeModule.err != nil {
		t.Fatalf("building the probe as WASM: %v", probeModule.err)
	}
	return probeModule.path
}

func removeProbeWASM() {
	if probeModule.dir != "" {
		_ = os.RemoveAll(probeModule.dir)
	}
}

// TestWASMFailureLosesOnlyItsRoom makes one WASM room panic, exit and spin
// in turn: each time that room closes with game_lost and its instance is
// gone, while another room of the same game plays on and new rooms open.
func TestWASMFailureLosesOnlyItsRoom(t *testing.T) {
	e := startRuntimeWith(t, func(c *Config) { c.CallTimeout = time.Second }, wasmSpec(probeWASM(t), 1, "probe", 0))
	ada, bob := e.player(t, "ada"), e.player(t, "bob")
	steady := bus.Room(ada.createRoom(1, nil))
	bob.join(steady)

	for _, failure := range []string{"panic", "exit", "spin"} {
		cy, dan := e.player(t, "cy-"+failure), e.player(t, "dan-"+failure)
		id := cy.createRoom(1, nil)
		doomed := bus.Room(id)
		dan.join(doomed)
		if loc, _ := e.reg.Get(id); !strings.HasPrefix(loc.Location, "wasm:") {
			t.Fatalf("the room runs at %q", loc.Location)
		}

		wantError(t, cy.request(doomed, failure, nil), protocol.CodeInternal)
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
	url := os.Getenv("GOPHERSERVER_TEST_POSTGRES_URL")
	if url == "" {
		t.Skip("GOPHERSERVER_TEST_POSTGRES_URL is not set")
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
