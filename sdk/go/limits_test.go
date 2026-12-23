//go:build !wasip1

package sdk

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bymiti/mtserver/internal/contract"
	"github.com/bymiti/mtserver/internal/protocol"
	"github.com/bymiti/mtserver/internal/unixsock"
)

// heldGame is a game whose rooms hold their first player message until
// release closes, counting the messages they handle.
type heldGame struct {
	entered, release chan struct{}
	handled          atomic.Int64
}

func (g *heldGame) Info() Info { return Info{Name: "held", Version: "1"} }

func (g *heldGame) NewRoom(*Room, any) (RoomHandler, error) { return &heldRoom{g: g}, nil }

type heldRoom struct {
	g    *heldGame
	held bool
}

func (h *heldRoom) Join(string, any) (any, error) { return nil, nil }
func (h *heldRoom) Leave(string)                  {}
func (h *heldRoom) Closing(string)                {}
func (h *heldRoom) Message(_, name string, body any) (any, error) {
	if name == "echo" {
		return body, nil
	}
	if !h.held {
		h.held = true
		close(h.g.entered)
		<-h.g.release
	}
	h.g.handled.Add(1)
	return nil, nil
}

// serveGame serves game on a socket of its own until the test ends.
func serveGame(t *testing.T, game Game) (sock string) {
	t.Helper()
	dir, err := os.MkdirTemp("", "gs")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	sock = filepath.Join(dir, "g.sock")
	ln, err := unixsock.Listen(t.Context(), sock)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	served := make(chan error, 1)
	go func() { served <- (&Server{Game: game}).Serve(ctx, ln) }()
	t.Cleanup(func() {
		cancel()
		if err := <-served; err != nil {
			t.Errorf("Serve: %v", err)
		}
	})
	return sock
}

// TestWaitingPlayerMessagesBounded sends a room more one-way player
// messages than it may hold while it is busy: the ones past
// maxWaitingJobs are dropped, and a request sent after them is still
// answered.
func TestWaitingPlayerMessagesBounded(t *testing.T) {
	game := &heldGame{entered: make(chan struct{}), release: make(chan struct{})}
	core := dialCore(t, serveGame(t, game))
	core.must(1, contract.RoomCreated, map[string]any{"options": nil})
	room := protocol.Target{Type: protocol.TargetRoom, ID: 1}
	tell := func() {
		m := protocol.Message{Kind: protocol.KindMessage, Target: room, Name: contract.PlayerMessage,
			Body: map[string]any{"player": "ada", "name": "move", "body": nil}}
		if _, _, err := core.mc.send(m); err != nil {
			t.Fatal(err)
		}
	}
	tell()
	select {
	case <-game.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the room did not take the first message")
	}
	for range maxWaitingJobs + 10 {
		tell()
	}
	echo := map[string]any{"player": "ada", "name": "echo", "body": "after"}
	answered := make(chan any, 1)
	go func() {
		got, _ := core.call(1, contract.PlayerMessage, echo)
		answered <- got
	}()
	time.Sleep(200 * time.Millisecond) // the request is queued behind the messages
	close(game.release)
	select {
	case got := <-answered:
		if got != "after" {
			t.Fatalf("echo answered %v", got)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the request was not answered")
	}
	if got, want := game.handled.Load(), int64(1+maxWaitingJobs); got != want {
		t.Fatalf("the room handled %d messages, want %d", got, want)
	}
}

// TestRequestsBehindAClosingAreAnswered queues a request behind the event
// that closes its room, while the room is busy: the request is answered
// with not_found instead of being left without an answer.
func TestRequestsBehindAClosingAreAnswered(t *testing.T) {
	game := &heldGame{entered: make(chan struct{}), release: make(chan struct{})}
	core := dialCore(t, serveGame(t, game))
	core.must(1, contract.RoomCreated, map[string]any{"options": nil})
	send := func(kind protocol.Kind, name string, body any) {
		m := protocol.Message{Kind: kind, Target: protocol.Target{Type: protocol.TargetRoom, ID: 1}, Name: name, Body: body}
		if _, _, err := core.mc.send(m); err != nil {
			t.Fatal(err)
		}
	}
	send(protocol.KindMessage, contract.PlayerMessage, map[string]any{"player": "ada", "name": "move", "body": nil})
	select {
	case <-game.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the room did not take the first message")
	}
	send(protocol.KindMessage, contract.RoomClosing, map[string]any{"reason": "over"})
	answered := make(chan error, 1)
	go func() {
		_, err := core.call(1, contract.PlayerMessage, map[string]any{"player": "ada", "name": "echo", "body": nil})
		answered <- err
	}()
	time.Sleep(200 * time.Millisecond) // the request is queued behind the closing
	close(game.release)
	var e *Error
	if err := <-answered; !errors.As(err, &e) || e.Code != CodeNotFound {
		t.Fatalf("the request got %v, want not_found", err)
	}
}
