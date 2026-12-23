package runtime

import (
	"context"
	"errors"
	"net"
	"path/filepath"
	"reflect"
	"syscall"
	"testing"
	"time"

	"github.com/bymiti/mtserver/internal/bus"
	"github.com/bymiti/mtserver/internal/contract"
)

// versionsOf returns the status of game id's versions.
func versionsOf(t *testing.T, e *testEnv, id uint64) []VersionStatus {
	t.Helper()
	for _, g := range e.rt.Games() {
		if g.ID == id {
			return g.Versions
		}
	}
	t.Fatalf("no game %d", id)
	return nil
}

// numbersOf returns the numbers of versions, and the current one.
func numbersOf(vs []VersionStatus) (numbers []uint64, current uint64) {
	for _, v := range vs {
		numbers = append(numbers, v.Number)
		if v.Current {
			current = v.Number
		}
	}
	return numbers, current
}

// TestVersionUpdate loads a second version of a game while a room runs on
// the first: new rooms and quick joins go to the new version, the old room
// plays on until it ends, and then the old version unloads. A third
// version replaces the second, which an unload then closes at once.
func TestVersionUpdate(t *testing.T) {
	bothKinds(t, func(t *testing.T, spec specFunc) {
		dir := socketDir(t)
		e := startRuntimeWith(t, func(c *Config) { c.StoreSocket = filepath.Join(dir, "store.sock") }, spec(1, "probe", 0))
		ada, bob, cy, dan := e.player(t, "ada"), e.player(t, "bob"), e.player(t, "cy"), e.player(t, "dan")
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		old := ada.createRoom(1, nil)
		oldPID := wantReply(t, ada.request(bus.Room(old), "pid", nil))

		next := spec(1, "probe", 0)
		next.Socket = "" // the runtime picks one beside the store socket
		st, err := e.rt.LoadVersion(ctx, 1, next)
		if err != nil {
			t.Fatalf("LoadVersion: %v", err)
		}
		if st.Number != 2 || !st.Current || !st.Running || st.GameVersion != "0.1.0" || st.StateVersion != 3 {
			t.Fatalf("loaded %+v", st)
		}
		if next.Command != "" && st.Location != "process:"+filepath.Join(dir, "game-1-2.sock") {
			t.Fatalf("loaded at %s", st.Location)
		}
		vs := versionsOf(t, e, 1)
		if len(vs) != 2 || !vs[0].Draining || vs[0].Current || !reflect.DeepEqual(vs[0].Rooms, []uint64{old}) {
			t.Fatalf("versions %+v", vs)
		}

		// New rooms start on the new version, and a quick join skips the
		// old room although it has as many players and a lower ID.
		fresh := cy.createRoom(1, nil)
		if fresh <= old {
			t.Fatalf("new room %d, old %d", fresh, old)
		}
		got := wantReply(t, dan.request(bus.Game(1), contract.ClientQuickJoin, nil)).(map[string]any)
		if got["room"] != fresh {
			t.Fatalf("quick join went to %v, want %d", got["room"], fresh)
		}
		dan.expect("welcome")
		if vs := versionsOf(t, e, 1); !reflect.DeepEqual(vs[1].Rooms, []uint64{fresh}) {
			t.Fatalf("versions %+v", vs)
		}
		if next.Command != "" {
			if pid := wantReply(t, cy.request(bus.Room(fresh), "pid", nil)); pid == oldPID {
				t.Fatalf("the new version runs in the old process %v", pid)
			}
		}

		// The old room plays on, takes a joiner, and unloads its version
		// once it ends.
		bob.join(bus.Room(old))
		if got := wantReply(t, ada.request(bus.Room(old), "echo", "still here")); got != "still here" {
			t.Fatalf("echo %v", got)
		}
		wantReply(t, ada.request(bus.Room(old), contract.ClientLeaveRoom, nil))
		bob.expect("left")
		wantReply(t, bob.request(bus.Room(old), contract.ClientLeaveRoom, nil))
		eventually(t, "the old version to unload", func() bool {
			n, current := numbersOf(versionsOf(t, e, 1))
			return reflect.DeepEqual(n, []uint64{2}) && current == 2
		})
		if pid, ok := oldPID.(uint64); ok && next.Command != "" {
			eventually(t, "the old process to exit", func() bool {
				return errors.Is(syscall.Kill(int(pid), 0), syscall.ESRCH)
			})
		}

		// Errors leave the versions as they were.
		if err := e.rt.UnloadVersion(ctx, 1, 2); !errors.Is(err, ErrCurrentVersion) {
			t.Fatalf("unloading the current version: %v", err)
		}
		if err := e.rt.UnloadVersion(ctx, 1, 9); !errors.Is(err, ErrNoVersion) {
			t.Fatalf("unloading no version: %v", err)
		}
		if _, err := e.rt.LoadVersion(ctx, 7, next); !errors.Is(err, ErrNoGame) {
			t.Fatalf("loading for no game: %v", err)
		}
		bad := next
		if bad.WASM != "" {
			bad.WASM = filepath.Join(dir, "missing.wasm")
		} else {
			bad.Command = filepath.Join(dir, "missing")
		}
		if _, err := e.rt.LoadVersion(ctx, 1, bad); err == nil {
			t.Fatal("a version that cannot start loaded")
		}
		if n, current := numbersOf(versionsOf(t, e, 1)); !reflect.DeepEqual(n, []uint64{2}) || current != 2 {
			t.Fatalf("versions %v, current %d after a failed load", n, current)
		}

		// A third version replaces the second; unloading the second closes
		// its room at once.
		if st, err := e.rt.LoadVersion(ctx, 1, next); err != nil || st.Number != 4 {
			t.Fatalf("LoadVersion: %+v, %v", st, err)
		}
		if err := e.rt.UnloadVersion(ctx, 1, 2); err != nil {
			t.Fatalf("UnloadVersion: %v", err)
		}
		for _, p := range []*player{cy, dan} {
			closed := p.expect(contract.ClientRoomClosed)
			if want := map[string]any{"reason": contract.ReasonShutdown}; !reflect.DeepEqual(closed.Body, want) {
				t.Fatalf("room closed %v", closed.Body)
			}
		}
		if _, ok := e.reg.Get(fresh); ok {
			t.Fatalf("room %d is still registered", fresh)
		}
		if n, current := numbersOf(versionsOf(t, e, 1)); !reflect.DeepEqual(n, []uint64{4}) || current != 4 {
			t.Fatalf("versions %v, current %d after the unload", n, current)
		}
		if id := ada.createRoom(1, nil); !reflect.DeepEqual(versionsOf(t, e, 1)[0].Rooms, []uint64{id}) {
			t.Fatalf("versions %+v", versionsOf(t, e, 1))
		}
	})
}

// TestLoadVersionDuringHandover freezes the runtime while a version is
// still loading: the load reports ErrClosing, the handover leaves the
// version out, and its process stops rather than running on unused.
func TestLoadVersionDuringHandover(t *testing.T) {
	dir := socketDir(t)
	spec := spawnSpec(dir, 1, "probe", 0)
	e := startRuntimeWith(t, func(c *Config) { c.StoreSocket = filepath.Join(dir, "store.sock") }, spec)
	ada := e.player(t, "ada")
	room := ada.createRoom(1, nil)
	pid := wantReply(t, ada.request(bus.Room(room), "pid", nil)).(uint64)
	t.Cleanup(func() { _ = syscall.Kill(int(pid), syscall.SIGKILL) }) // detached by the freeze

	// The new version takes a second to start listening.
	slow := spec
	slow.Socket = ""
	slow.Command, slow.Args = "/bin/sh", []string{"-c", `sleep 1; exec "$0"`, spec.Command}
	loaded := make(chan error, 1)
	go func() {
		_, err := e.rt.LoadVersion(context.Background(), 1, slow)
		loaded <- err
	}()
	eventually(t, "the version to start loading", func() bool { return len(versionsOf(t, e, 1)) == 2 })

	h := e.rt.Freeze(context.Background())
	select {
	case err := <-loaded:
		if !errors.Is(err, ErrClosing) {
			t.Fatalf("LoadVersion: %v, want ErrClosing", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("LoadVersion did not return")
	}
	if len(h.games) != 1 || len(h.games[0].versions) != 1 || h.games[0].versions[0].n != 1 || h.games[0].current != 1 {
		t.Fatalf("handed over %+v", h.games)
	}
	time.Sleep(1500 * time.Millisecond) // past when the process would listen
	if _, err := socketOwner(context.Background(), filepath.Join(dir, "game-1-2.sock")); err == nil {
		t.Fatal("the version left out of the handover still runs")
	}
	e.stop()
}

// TestUnloadWhileLoading unloads a version that is still coming up. That is
// refused: the version is about to become the current one, and unloading it
// would leave the game with none.
func TestUnloadWhileLoading(t *testing.T) {
	dir := socketDir(t)
	e := startRuntime(t, spawnSpec(dir, 1, "probe", 0))
	ada := e.player(t, "ada")
	ada.createRoom(1, nil)
	// A game that takes the connection and never describes itself.
	silent := filepath.Join(dir, "silent.sock")
	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "unix", silent)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	loaded := make(chan error, 1)
	go func() {
		_, err := e.rt.LoadVersion(ctx, 1, Spec{Socket: silent})
		loaded <- err
	}()
	eventually(t, "the version to be loading", func() bool { return len(versionsOf(t, e, 1)) == 2 })
	if err := e.rt.UnloadVersion(ctx, 1, 2); !errors.Is(err, ErrVersionLoading) {
		t.Fatalf("unloading a version that is loading: %v", err)
	}
	cancel()
	if err := <-loaded; !errors.Is(err, context.Canceled) {
		t.Fatalf("LoadVersion: %v", err)
	}
	if n, current := numbersOf(versionsOf(t, e, 1)); !reflect.DeepEqual(n, []uint64{1}) || current != 1 {
		t.Fatalf("versions %v, current %d", n, current)
	}
	ada.createRoom(1, nil)
}
