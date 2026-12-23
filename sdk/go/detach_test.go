//go:build !wasip1

package sdk

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/bymiti/mtserver/internal/contract"
	"github.com/bymiti/mtserver/internal/protocol"
	"github.com/bymiti/mtserver/internal/unixsock"
)

// closing is a room closing with its reason.
type closing struct {
	room   uint64
	reason string
}

// keepGame is a game whose rooms report when they close.
type keepGame struct{ closed chan closing }

func (g *keepGame) Info() Info { return Info{Name: "keep", Version: "1"} }

func (g *keepGame) NewRoom(r *Room, _ any) (RoomHandler, error) {
	return &keepRoom{id: r.ID(), closed: g.closed}, nil
}

type keepRoom struct {
	id     uint64
	closed chan closing
}

func (k *keepRoom) Join(string, any) (any, error)              { return k.id, nil }
func (k *keepRoom) Leave(string)                               {}
func (k *keepRoom) Message(_, _ string, body any) (any, error) { return body, nil }
func (k *keepRoom) Closing(reason string)                      { k.closed <- closing{k.id, reason} }

// fakeCore is the core's side of one game connection.
type fakeCore struct {
	t    *testing.T
	mc   *msgConn
	done chan struct{}
	host chan protocol.Message // the first host calls the game made
}

func dialCore(t *testing.T, sock string) *fakeCore {
	t.Helper()
	var d net.Dialer
	c, err := d.DialContext(t.Context(), "unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	fc := &fakeCore{t: t, mc: newMsgConn(c), done: make(chan struct{}), host: make(chan protocol.Message, 64)}
	go func() {
		defer close(fc.done)
		for {
			m, err := fc.mc.read()
			if err != nil {
				return
			}
			select {
			case fc.host <- m:
			default:
			}
		}
	}()
	t.Cleanup(fc.close)
	if _, err := fc.call(0, contract.Describe, map[string]any{"versions": []any{contract.Version}}); err != nil {
		t.Fatalf("describe: %v", err)
	}
	return fc
}

// call sends a request about room id, or about no room when id is 0.
func (fc *fakeCore) call(id uint64, name string, body any) (any, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	target := protocol.Target{}
	if id != 0 {
		target = protocol.Target{Type: protocol.TargetRoom, ID: id}
	}
	return fc.mc.call(ctx, target, name, body)
}

func (fc *fakeCore) must(id uint64, name string, body any) any {
	fc.t.Helper()
	out, err := fc.call(id, name, body)
	if err != nil {
		fc.t.Fatalf("%s: %v", name, err)
	}
	return out
}

func (fc *fakeCore) close() {
	fc.mc.close()
	<-fc.done
}

func expectClosing(t *testing.T, ch chan closing, want closing) {
	t.Helper()
	select {
	case got := <-ch:
		if got != want {
			t.Fatalf("closing %+v, want %+v", got, want)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("no closing, want %+v", want)
	}
}

func expectNoClosing(t *testing.T, ch chan closing) {
	t.Helper()
	select {
	case got := <-ch:
		t.Fatalf("unexpected closing %+v", got)
	case <-time.After(50 * time.Millisecond):
	}
}

// TestDetachKeepsRooms detaches a core from a game process: the rooms
// outlive the connection, the next core attaches to the ones it names and
// the rest are lost. A core that does not attach loses the rooms kept for
// it, and so does waiting past the detach timeout.
func TestDetachKeepsRooms(t *testing.T) {
	dir, err := os.MkdirTemp("", "gs")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	sock := filepath.Join(dir, "g.sock")
	ln, err := unixsock.Listen(t.Context(), sock)
	if err != nil {
		t.Fatal(err)
	}
	game := &keepGame{closed: make(chan closing, 8)}
	ctx, cancel := context.WithCancel(context.Background())
	served := make(chan error, 1)
	go func() {
		served <- (&Server{Game: game, DetachTimeout: 200 * time.Millisecond}).Serve(ctx, ln)
	}()
	defer func() {
		cancel()
		if err := <-served; err != nil {
			t.Errorf("Serve: %v", err)
		}
	}()

	old := dialCore(t, sock)
	for _, id := range []uint64{1, 2} {
		old.must(id, contract.RoomCreated, map[string]any{"options": nil})
	}
	old.must(0, contract.Detach, nil)
	old.close()
	expectNoClosing(t, game.closed)

	// The next core takes room 1 and names room 3, which the game lacks;
	// room 2 is lost.
	next := dialCore(t, sock)
	got := next.must(0, contract.Attach, map[string]any{"rooms": []any{uint64(1), uint64(3)}})
	if want := map[string]any{"rooms": []any{uint64(1)}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("attach answered %v, want %v", got, want)
	}
	expectClosing(t, game.closed, closing{2, contract.ReasonGameLost})
	if got := next.must(1, contract.PlayerJoined, map[string]any{"player": "ada"}); got != uint64(1) {
		t.Fatalf("join answered %v", got)
	}
	if _, err := next.call(2, contract.PlayerJoined, map[string]any{"player": "ada"}); err == nil {
		t.Fatal("a lost room took a join")
	}

	// A core that sends anything but an attach first loses the rooms.
	next.must(0, contract.Detach, nil)
	next.close()
	third := dialCore(t, sock)
	third.must(5, contract.RoomCreated, map[string]any{"options": nil})
	expectClosing(t, game.closed, closing{1, contract.ReasonGameLost})

	// Rooms nobody attaches to in time are lost.
	third.must(0, contract.Detach, nil)
	third.close()
	expectClosing(t, game.closed, closing{5, contract.ReasonGameLost})

	// A plain drop loses the rooms at once, as before.
	fourth := dialCore(t, sock)
	fourth.must(6, contract.RoomCreated, map[string]any{"options": nil})
	fourth.close()
	expectClosing(t, game.closed, closing{6, contract.ReasonGameLost})
	if _, err := dialCore(t, sock).call(6, contract.PlayerJoined, map[string]any{"player": "ada"}); err == nil {
		t.Fatal("a lost room took a join")
	} else if e := (*Error)(nil); !errors.As(err, &e) || e.Code != CodeNotFound {
		t.Fatalf("join in a lost room: %v", err)
	}
}
